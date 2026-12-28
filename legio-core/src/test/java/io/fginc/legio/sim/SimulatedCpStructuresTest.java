package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.CpAtomicLong;
import io.fginc.legio.FencedLock;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.cp.CpStructures;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.RaftProbe;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * The CP structures on real Raft groups: 3 CP members and 2 other members, over many seeds. A dead
 * or cut-off lock holder loses the lock after its session TTL to an owner with a higher token, which
 * fences its late writes; a counter stays exact while the leader of its group crashes.
 */
class SimulatedCpStructuresTest {

    private static final Duration TTL = Duration.ofSeconds(2);
    private static final Duration WITHIN = Duration.ofSeconds(60);
    private static final AtomicInteger CRASHED_MID_RUN = new AtomicInteger();

    private static final UnaryOperator<Simulation.Builder> CP =
            b -> b.nodes(n -> n.cpMemberCount(3).cpSessionTtl(TTL).operationTimeout(Duration.ofSeconds(10)));

    /** A resource guarded by a fenced lock: refuses a write whose token is below the highest seen. */
    private static final class FencedResource {
        private long highest;
        private final List<String> writes = new ArrayList<>();

        synchronized boolean write(String value, long token) {
            if (token < highest) {
                return false;
            }
            highest = token;
            writes.add(value);
            return true;
        }

        synchronized List<String> writes() {
            return List.copyOf(writes);
        }
    }

    private static RaftGroup group(SimNode node) {
        return node.raftGroups().group(CpStructures.GROUP, CpStructures::stateMachine);
    }

    /** Starts 5 nodes and waits until the group of the structures has a leader. */
    private static List<SimNode> fiveNodes(Simulation sim) {
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            nodes.add(sim.start());
        }
        sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
        sim.await("a leader", () -> leader(nodes) != null, WITHIN);
        return nodes;
    }

    private static SimNode leader(List<SimNode> nodes) {
        SimNode best = null;
        for (SimNode n : nodes) {
            RaftGroup g = group(n);
            if (RaftProbe.leading(g) && (best == null || RaftProbe.term(g) > RaftProbe.term(group(best)))) {
                best = n;
            }
        }
        return best;
    }

    /** The nodes that hold no copy of the group, by the leader's configuration. */
    private static List<SimNode> others(List<SimNode> nodes) {
        List<String> peers = RaftProbe.peers(group(leader(nodes)));
        return nodes.stream()
                .filter(n -> !peers.contains(RaftProbe.selfId(group(n))))
                .toList();
    }

    @Test
    void aCrashedHolderLosesTheLockAfterItsTtlToAHigherToken() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            List<SimNode> others = others(nodes);
            SimNode holder = others.get(0);
            SimNode waiter = others.get(1);

            long first = holder.cp().lock("l").lock();
            assertTrue(first > 0);
            assertEquals(FencedLock.INVALID_FENCE, waiter.cp().lock("l").tryLock(Duration.ZERO));

            CompletableFuture<Long> second = new CompletableFuture<>();
            AtomicLong acquiredAt = new AtomicLong();
            holder.crash();
            long crashedAt = sim.scheduler().elapsed().toMillis();
            waiter.run("waiter", () -> {
                try {
                    long token = waiter.cp().lock("l").lock();
                    acquiredAt.set(sim.scheduler().elapsed().toMillis());
                    second.complete(token);
                } catch (RuntimeException e) {
                    second.completeExceptionally(e);
                }
            });
            long token = sim.result(second, WITHIN);
            assertTrue(token > first, token + " > " + first);
            long waited = acquiredAt.get() - crashedAt;
            assertTrue(waited >= TTL.toMillis() / 2, "freed by the TTL, not before: " + waited + " ms");
            assertTrue(waiter.cp().lock("l").isLocked());
        });
    }

    @Test
    void aPartitionedHolderIsFencedByTheNextOwnersToken() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            List<SimNode> others = others(nodes);
            SimNode holder = others.get(0);
            SimNode waiter = others.get(1);
            FencedResource resource = new FencedResource();

            FencedLock onHolder = holder.cp().lock("l");
            long first = onHolder.lock();
            assertTrue(resource.write("holder 1", first));

            List<SimNode> rest = nodes.stream().filter(n -> n != holder).toList();
            sim.partition(List.of(holder), rest);
            CompletableFuture<Long> second = new CompletableFuture<>();
            waiter.run("waiter", () -> {
                try {
                    second.complete(waiter.cp().lock("l").lock());
                } catch (RuntimeException e) {
                    second.completeExceptionally(e);
                }
            });
            long token = sim.result(second, WITHIN);
            assertTrue(token > first, token + " > " + first);
            assertTrue(resource.write("waiter", token));
            assertFalse(resource.write("holder 2, late", first), "the old token is fenced");
            assertEquals(List.of("holder 1", "waiter"), resource.writes());

            sim.heal();
            assertThrows(IllegalMonitorStateException.class, onHolder::unlock);
            assertTrue(holder.cp().lock("l").isLocked(), "still the waiter's");
        });
    }

    @Test
    void aCounterStaysExactThroughConcurrentAddsAndALeaderCrash() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            List<SimNode> adders = nodes.stream().filter(n -> n != leader).toList();
            int adds = 30;
            List<CompletableFuture<Long>> done = new ArrayList<>();
            for (SimNode n : adders) {
                for (int t = 0; t < 2; t++) {
                    CompletableFuture<Long> acknowledged = new CompletableFuture<>();
                    done.add(acknowledged);
                    n.run("adder", () -> {
                        CpAtomicLong counter = n.cp().atomicLong("n");
                        long sum = 0;
                        try {
                            for (int i = 1; i <= adds; i++) {
                                counter.addAndGet(i);
                                sum += i;
                            }
                            acknowledged.complete(sum);
                        } catch (LegioException e) {
                            acknowledged.completeExceptionally(e);
                        }
                    });
                }
            }
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 200_000) * 1000L));
            if (done.stream().anyMatch(d -> !d.isDone())) {
                CRASHED_MID_RUN.incrementAndGet();
            }
            leader.crash();
            List<SimNode> alive = adders;

            sim.await("the adders end", () -> done.stream().allMatch(CompletableFuture::isDone), WITHIN);
            long expected = 0;
            for (CompletableFuture<Long> d : done) {
                expected += d.join();
            }
            assertEquals((long) done.size() * adds * (adds + 1) / 2, expected);
            assertEquals(expected, alive.getFirst().cp().atomicLong("n").get(), "every add applied once");

            sim.await(
                    "the CP members converge",
                    () -> {
                        SimNode now = leader(alive);
                        if (now == null) {
                            return false;
                        }
                        long commit = RaftProbe.commitIndex(group(now));
                        List<String> peers = RaftProbe.peers(group(now));
                        for (SimNode n : alive) {
                            RaftGroup g = group(n);
                            if (peers.contains(RaftProbe.selfId(g))
                                    && (RaftProbe.lastApplied(g) != commit
                                            || !Arrays.equals(RaftProbe.state(g), RaftProbe.state(group(now))))) {
                                return false;
                            }
                        }
                        return true;
                    },
                    WITHIN);
        });
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || CRASHED_MID_RUN.get() >= seeds / 2,
                "the crash fell during the adds for " + CRASHED_MID_RUN.get() + " of " + seeds + " seeds");
    }

    @Test
    void theStructuresNeedCpMembers() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            assertFalse(a.cp().enabled());
            assertThrows(IllegalStateException.class, () -> a.cp().lock("l"));
            assertThrows(IllegalStateException.class, () -> a.cp().atomicLong("n"));
            assertThrows(IllegalStateException.class, () -> a.cp().semaphore("s"));
        });
    }

    /** The default session TTL (30 s): longer than the time a lock() waits for its answer. */
    private static final UnaryOperator<Simulation.Builder> CP_DEFAULT_TTL =
            b -> b.nodes(n -> n.cpMemberCount(3).operationTimeout(Duration.ofSeconds(5)));

    /**
     * A member is cut from the others for a little more than the operation timeout, just after the
     * leader committed its lock command: lock() throws, the network heals, the member goes on using
     * the CP structures. The lock it never got must be free again.
     */
    @Test
    void aLockWhoseAnswerIsCutOffIsGivenBackThoughLockThrew() {
        Seeds.check(CP_DEFAULT_TTL, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            List<SimNode> others = others(nodes);
            SimNode holder = others.get(0);
            SimNode waiter = others.get(1);
            holder.cp().atomicLong("n").incrementAndGet(); // its session is open, it knows the leader
            waiter.cp().atomicLong("n").incrementAndGet();
            sim.runFor(Duration.ofMillis(100));

            RaftGroup onLeader = group(leader(nodes));
            long before = RaftProbe.lastApplied(onLeader);
            CompletableFuture<Long> locked = new CompletableFuture<>();
            holder.run("locker", () -> {
                try {
                    locked.complete(holder.cp().lock("l").lock());
                } catch (LegioException e) {
                    locked.completeExceptionally(e);
                }
            });
            // Both sessions are open. The next command in this group is the lock request.
            // Stop the scheduler after the leader applies it, before the forwarding task replies.
            sim.await("leader applies lock", () -> RaftProbe.lastApplied(onLeader) > before, WITHIN);
            assertFalse(locked.isDone(), "the caller already received the reply");
            sim.network().isolate(holder.host());
            sim.await("lock() ends", locked::isDone, WITHIN);
            assertTrue(locked.isCompletedExceptionally(), "lock() returned despite the cut");
            FencedLock onWaiter = waiter.cp().lock("l");
            assertTrue(onWaiter.isLocked(), "the majority did not grant the lock");
            sim.heal();
            sim.runFor(Duration.ofSeconds(1));
            // lock() threw on the holder; it goes on working for more than two TTLs
            for (int i = 0; i < 14; i++) {
                holder.cp().atomicLong("n").incrementAndGet();
                sim.runFor(Duration.ofSeconds(5));
            }
            assertFalse(onWaiter.isLocked(), "the unacknowledged lock is still held after 70 s (TTL 30 s)");
        });
    }

    @Test
    void waitersOnSeveralMembersGetTheLockInTurnAndWriteNothingWhileTheyWait() {
        Seeds.check(CP_DEFAULT_TTL, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode holder = others(nodes).get(0);
            List<SimNode> waiters =
                    nodes.stream().filter(n -> n != holder).limit(3).toList();
            for (SimNode n : nodes) {
                n.cp().atomicLong("n").incrementAndGet(); // sessions open, leader known
            }
            assertTrue(holder.cp().lock("l").lock() > 0);

            List<Integer> order = java.util.Collections.synchronizedList(new ArrayList<>());
            List<CompletableFuture<Long>> tokens = new ArrayList<>();
            for (int i = 0; i < waiters.size(); i++) {
                int waiter = i;
                SimNode node = waiters.get(i);
                CompletableFuture<Long> token = new CompletableFuture<>();
                tokens.add(token);
                node.run("waiter " + i, () -> {
                    try {
                        FencedLock lock = node.cp().lock("l");
                        long t = lock.lock();
                        order.add(waiter);
                        lock.unlock();
                        token.complete(t);
                    } catch (RuntimeException e) {
                        token.completeExceptionally(e);
                    }
                });
                sim.runFor(Duration.ofMillis(300)); // each asks after the one before
            }
            long before = RaftProbe.commitIndex(group(leader(nodes)));
            sim.runFor(Duration.ofSeconds(10));
            long during = RaftProbe.commitIndex(group(leader(nodes))) - before;
            // nothing but the session heartbeats, every TTL / 3 (10 s) per member
            assertTrue(during <= 2L * nodes.size(), during + " entries while 3 members waited 10 s");
            assertTrue(order.isEmpty());

            holder.cp().lock("l").unlock();
            long last = 0;
            for (CompletableFuture<Long> token : tokens) {
                long t = sim.result(token, WITHIN);
                assertTrue(t > last, "tokens increase in turn: " + t + " after " + last);
                last = t;
            }
            assertEquals(List.of(0, 1, 2), order);
        });
    }
}
