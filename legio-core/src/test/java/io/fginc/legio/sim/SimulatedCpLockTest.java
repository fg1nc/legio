package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.FencedLock;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.cp.CpStructures;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.RaftProbe;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * Interruptions and inspection of a {@link FencedLock} on real Raft groups, 3 CP members and 2 other
 * members, over many seeds: around a leader change, on a member that is cut off, together with the
 * grant, and after the session of the holder expired.
 */
class SimulatedCpLockTest {

    private static final Duration WITHIN = Duration.ofSeconds(60);
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final AtomicInteger GRANTED = new AtomicInteger();
    private static final AtomicInteger INTERRUPTED = new AtomicInteger();

    private static final UnaryOperator<Simulation.Builder> CP =
            b -> b.nodes(n -> n.cpMemberCount(3).cpSessionTtl(TTL).operationTimeout(Duration.ofSeconds(5)));

    private static final UnaryOperator<Simulation.Builder> SHORT_TTL = b -> b.nodes(
            n -> n.cpMemberCount(3).cpSessionTtl(Duration.ofSeconds(2)).operationTimeout(Duration.ofSeconds(5)));

    private static RaftGroup group(SimNode node) {
        return node.raftGroups().group(CpStructures.GROUP, CpStructures::stateMachine);
    }

    private static List<SimNode> fiveNodes(Simulation sim) {
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            nodes.add(sim.start());
        }
        sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
        sim.await("a leader", () -> leader(nodes) != null, WITHIN);
        for (SimNode n : nodes) {
            n.cp().atomicLong("n").incrementAndGet(); // sessions open, leader known
        }
        return nodes;
    }

    private static SimNode leader(List<SimNode> nodes) {
        return nodes.stream()
                .filter(n -> RaftProbe.leading(group(n)))
                .max(java.util.Comparator.comparingLong(n -> RaftProbe.term(group(n))))
                .orElse(null);
    }

    /** A thread of {@code node} in {@code lock.lockInterruptibly()}, which releases what it gets. */
    private static final class Waiter {
        private final CompletableFuture<Long> result = new CompletableFuture<>();
        private volatile Thread thread;

        Waiter(Simulation sim, SimNode node) {
            node.run("waiter", () -> {
                thread = Thread.currentThread();
                FencedLock lock = node.cp().lock("l");
                try {
                    long token = lock.lockInterruptibly();
                    boolean interrupted = thread.isInterrupted();
                    assertEquals(token, lock.getFence());
                    assertEquals(1, lock.getLockCount());
                    lock.unlock();
                    assertTrue(!interrupted || thread.isInterrupted(), "the release keeps the interruption");
                    result.complete(token);
                } catch (InterruptedException e) {
                    if (lock.isLockedByCurrentThread() || lock.getLockCount() != 0) {
                        result.completeExceptionally(new AssertionError("interrupted, yet holds the lock"));
                    }
                    result.completeExceptionally(e);
                } catch (Throwable e) {
                    result.completeExceptionally(e);
                }
            });
            sim.runFor(Duration.ofMillis(300)); // takes its place before the next one asks
        }

        void interrupt(Simulation sim) {
            sim.scheduler().interrupt(thread);
        }

        void assertInterrupted(Simulation sim) {
            sim.await("the interruption", result::isDone, WITHIN);
            assertInstanceOf(
                    InterruptedException.class,
                    assertThrows(ExecutionException.class, result::get).getCause());
        }
    }

    private static void assertStaysFree(Simulation sim, SimNode node) {
        sim.runFor(Duration.ofSeconds(1));
        assertFalse(node.cp().lock("l").isLocked());
    }

    @Test
    void aLeaderChangeKeepsTheHoldsAndAnInterruptedWaiterLeavesTheQueue() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            List<SimNode> rest = nodes.stream().filter(n -> n != leader).toList();
            FencedLock held = rest.get(0).cp().lock("l");
            long first = held.lock();
            assertEquals(first, held.lock());
            Waiter gone = new Waiter(sim, rest.get(1));
            Waiter next = new Waiter(sim, rest.get(2));

            leader.crash();
            // before, during or after the election
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 4_000)));
            gone.interrupt(sim);
            gone.assertInterrupted(sim);

            assertEquals(2, held.getLockCount());
            assertEquals(first, held.getFence());
            assertTrue(held.isLockedByCurrentThread());
            held.unlock();
            assertEquals(1, held.getLockCount());
            assertFalse(next.result.isDone());
            held.unlock();
            assertFalse(held.isLockedByCurrentThread());
            assertTrue(sim.result(next.result, WITHIN) > first);
            assertStaysFree(sim, rest.get(0));
        });
    }

    /** The lock is granted to a waiter that gave up without being able to say so. */
    @Test
    void aWaiterInterruptedWhileCutOffGivesItsGrantBackOnceItIsBack() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            List<String> peers = RaftProbe.peers(group(leader(nodes)));
            List<SimNode> others = nodes.stream()
                    .filter(n -> !peers.contains(RaftProbe.selfId(group(n))))
                    .toList();
            SimNode cut = others.get(0);
            FencedLock held = others.get(1).cp().lock("l");
            long first = held.lock();
            Waiter gone = new Waiter(sim, cut);
            Waiter next = new Waiter(sim, leader(nodes));

            sim.partition(List.of(cut), nodes.stream().filter(n -> n != cut).toList());
            gone.interrupt(sim);
            gone.assertInterrupted(sim);
            held.unlock();
            sim.runFor(Duration.ofSeconds(2));
            assertTrue(held.isLocked(), "granted to the place of the waiter that is gone");
            assertFalse(next.result.isDone());

            sim.heal();
            Duration back = sim.scheduler().elapsed();
            assertTrue(sim.result(next.result, WITHIN) > first);
            assertTrue(
                    sim.scheduler().elapsed().minus(back).compareTo(TTL) < 0,
                    "given back by the member, not by the end of its session");
            assertStaysFree(sim, others.get(1));
        });
    }

    /** The release and the interruption race; whoever wins, the lock has one owner or none. */
    @Test
    void aGrantAndAnInterruptionTogetherLeaveOneOutcome() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            FencedLock held = nodes.get(0).cp().lock("l");
            boolean[] busy = {true};
            nodes.get(1).run("adder", () -> {
                while (busy[0]) { // the member goes on with other commands meanwhile
                    nodes.get(1).cp().atomicLong("n").incrementAndGet();
                }
            });
            long highest = 0;
            for (int round = 0; round < 10; round++) {
                long first = held.lock();
                assertTrue(first > highest);
                Waiter racing = new Waiter(sim, nodes.get(1));
                Waiter next = new Waiter(sim, nodes.get(2));
                held.unlock();
                sim.runFor(Duration.ofNanos(Math.floorMod((sim.seed() * 31 + round) * 7919, 2_000) * 1_000L));
                if (!racing.result.isDone()) { // otherwise it already took and released the lock
                    racing.interrupt(sim);
                }
                sim.await("the race ends", racing.result::isDone, WITHIN);
                long token = sim.result(next.result, WITHIN);
                if (racing.result.isCompletedExceptionally()) {
                    racing.assertInterrupted(sim);
                    INTERRUPTED.incrementAndGet();
                    assertTrue(token > first);
                } else {
                    GRANTED.incrementAndGet();
                    assertTrue(racing.result.join() > first);
                    assertTrue(token > racing.result.join(), "one after the other");
                }
                highest = token;
                assertStaysFree(sim, nodes.get(3));
            }
            busy[0] = false;
        });
        if (Seeds.count() >= 5) {
            assertTrue(
                    GRANTED.get() > 0 && INTERRUPTED.get() > 0, GRANTED + " granted, " + INTERRUPTED + " interrupted");
        }
    }

    @Test
    void aHolderWhoseSessionExpiredLearnsThatItHoldsNothing() {
        Seeds.check(SHORT_TTL, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            List<String> peers = RaftProbe.peers(group(leader(nodes)));
            SimNode holder = nodes.stream()
                    .filter(n -> !peers.contains(RaftProbe.selfId(group(n))))
                    .findFirst()
                    .orElseThrow();
            FencedLock held = holder.cp().lock("l");
            long first = held.lock();
            held.lock();
            List<SimNode> rest = nodes.stream().filter(n -> n != holder).toList();
            sim.partition(List.of(holder), rest);
            assertThrows(LegioException.class, held::isLockedByCurrentThread, "nobody can confirm it");

            FencedLock onNext = rest.get(0).cp().lock("l");
            long second = onNext.lock();
            assertTrue(second > first);
            sim.heal();
            assertFalse(held.isLockedByCurrentThread());
            assertEquals(0, held.getLockCount());
            assertThrows(IllegalMonitorStateException.class, held::getFence);
            assertThrows(IllegalMonitorStateException.class, held::unlock);
            assertEquals(second, onNext.getFence());
            onNext.unlock();
            assertStaysFree(sim, holder);
        });
    }

    /** Every kind of wait of {@code node} for the lock l and the semaphore s, both taken. */
    private static List<CompletableFuture<Object>> waits(SimNode node) {
        Duration hour = Duration.ofHours(1);
        List<Callable<Object>> calls = List.of(
                () -> node.cp().lock("l").lock(),
                () -> node.cp().lock("l").lockInterruptibly(),
                () -> node.cp().lock("l").tryLock(hour),
                () -> {
                    node.cp().semaphore("s").acquire();
                    return true;
                },
                () -> node.cp().semaphore("s").tryAcquire(hour));
        List<CompletableFuture<Object>> waits = new ArrayList<>();
        for (Callable<Object> call : calls) {
            CompletableFuture<Object> wait = new CompletableFuture<>();
            waits.add(wait);
            node.run("waiter", () -> {
                try {
                    wait.complete(call.call());
                } catch (Throwable e) {
                    wait.completeExceptionally(e);
                }
            });
        }
        return waits;
    }

    /** On the leader or not, with a majority or not, queued in the group or on their way. */
    @Test
    void aMemberThatStopsEndsItsWaits() {
        Seeds.check(CP, sim -> {
            boolean majority = sim.seed() % 2 == 0;
            boolean leaderLeaves = sim.seed() / 2 % 2 == 0;
            long pick = Math.floorMod(sim.seed() * 7919, 1_000);
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            List<SimNode> rest = nodes.stream().filter(n -> n != leader).toList();
            SimNode leaving = leaderLeaves ? leader : rest.get(0);
            SimNode holder = rest.get(1);
            assertTrue(holder.cp().lock("l").lock() > 0);
            assertTrue(holder.cp().semaphore("s").init(1));
            holder.cp().semaphore("s").acquire();

            List<CompletableFuture<Object>> waits = waits(leaving);
            sim.runFor(Duration.ofMillis(pick % 5 * 200));
            if (!majority) {
                nodes.stream().filter(n -> n != leaving).forEach(SimNode::crash);
                sim.runFor(Duration.ofMillis(pick)); // less than the operation timeout, which would end them
            }
            Duration start = sim.scheduler().elapsed();
            leaving.run("stop", leaving::shutdown);
            sim.await("the waits end", () -> waits.stream().allMatch(CompletableFuture::isDone), WITHIN);
            assertTrue(sim.scheduler().elapsed().minus(start).compareTo(Duration.ofSeconds(2)) <= 0, "at once");
            waits.forEach(w -> assertInstanceOf(LegioException.class, w.exceptionNow()));

            if (majority) {
                sim.runFor(Duration.ofSeconds(5));
                assertTrue(holder.cp().lock("l").isLocked());
                assertEquals(0, holder.cp().semaphore("s").availablePermits());
                holder.cp().lock("l").unlock(); // no caller that is gone gets them
                holder.cp().semaphore("s").release();
                SimNode next = rest.get(2);
                assertTrue(next.cp().lock("l").tryLock(TTL.plus(WITHIN)) > 0);
                assertTrue(next.cp().semaphore("s").tryAcquire(TTL.plus(WITHIN)));
            }
        });
    }
}
