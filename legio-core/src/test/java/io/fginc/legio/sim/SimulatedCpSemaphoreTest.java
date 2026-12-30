package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.CpSemaphore;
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
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * A CP semaphore whose number of permits changes, on real Raft groups: 3 CP members and 2 other
 * members, over many seeds, through the crash of the leader, the end of a holder and a cut.
 */
class SimulatedCpSemaphoreTest {

    private static final Duration TTL = Duration.ofSeconds(2);
    private static final Duration WITHIN = Duration.ofSeconds(60);
    private static final AtomicInteger CRASHED_MID_RUN = new AtomicInteger();

    private static final UnaryOperator<Simulation.Builder> CP =
            b -> b.nodes(n -> n.cpMemberCount(3).cpSessionTtl(TTL).operationTimeout(Duration.ofSeconds(10)));

    private static RaftGroup group(SimNode node) {
        return node.raftGroups().group(CpStructures.GROUP, CpStructures::stateMachine);
    }

    private static CpSemaphore semaphore(SimNode node) {
        return node.cp().semaphore("s");
    }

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

    private interface Work {
        void run() throws InterruptedException;
    }

    private static CompletableFuture<Void> start(SimNode node, String name, Work work) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        node.run(name, () -> {
            try {
                work.run();
                done.complete(null);
            } catch (Throwable e) {
                done.completeExceptionally(e);
            }
        });
        return done;
    }

    /** Whether every live CP member applied the same entries and holds the same state. */
    private static boolean converged(List<SimNode> alive) {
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
    }

    /**
     * Members acquire, drain and release while two others add and remove permits, and the leader
     * crashes meanwhile. Each change that returned counts once, and nothing is left taken.
     */
    @Test
    void theNumberOfPermitsStaysExactThroughALeaderCrash() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            List<SimNode> alive = nodes.stream().filter(n -> n != leader).toList();
            assertTrue(semaphore(alive.getFirst()).init(3));

            AtomicInteger inUse = new AtomicInteger();
            AtomicInteger most = new AtomicInteger();
            List<CompletableFuture<Void>> done = new ArrayList<>();
            for (int t = 0; t < 6; t++) {
                SimNode node = alive.get(t % alive.size());
                boolean drains = t == 0;
                done.add(start(node, "worker " + t, () -> {
                    CpSemaphore mine = semaphore(node);
                    for (int i = 0; i < 15; i++) {
                        int permits = 1 + i % 2;
                        if (drains) {
                            permits = mine.drainPermits();
                        } else {
                            mine.acquire(permits);
                        }
                        most.accumulateAndGet(inUse.addAndGet(permits), Math::max);
                        node.sleep(Duration.ofMillis(1));
                        inUse.addAndGet(-permits);
                        if (permits > 0) {
                            mine.release(permits);
                        }
                    }
                }));
            }
            for (int t = 0; t < 2; t++) {
                SimNode node = alive.get(t);
                done.add(start(node, "admin " + t, () -> {
                    CpSemaphore mine = semaphore(node);
                    for (int i = 0; i < 10; i++) {
                        mine.increasePermits(3);
                        mine.reducePermits(1);
                        mine.reducePermits(2);
                    }
                    mine.increasePermits(1);
                }));
            }
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 150_000) * 1000L));
            if (done.stream().anyMatch(d -> !d.isDone())) {
                CRASHED_MID_RUN.incrementAndGet();
            }
            leader.crash();

            sim.await("everybody ends", () -> done.stream().allMatch(CompletableFuture::isDone), WITHIN);
            done.forEach(CompletableFuture::join);
            assertTrue(most.get() <= 11, most + " permits in use at once, for 3 + 2 * 4 at most");
            assertEquals(5, semaphore(alive.getFirst()).availablePermits(), "3, plus one from each admin");
            sim.await("the CP members converge", () -> converged(alive), WITHIN);
        });
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || CRASHED_MID_RUN.get() >= seeds / 2,
                "the crash fell during the work for " + CRASHED_MID_RUN.get() + " of " + seeds + " seeds");
    }

    @Test
    void theDrainedPermitsOfACrashedMemberComeBackIntoTheReducedTotal() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode holder = others(nodes).get(0);
            SimNode waiter = others(nodes).get(1);
            assertTrue(semaphore(holder).init(3));
            assertEquals(3, semaphore(holder).drainPermits());
            semaphore(waiter).reducePermits(1);
            assertEquals(-1, semaphore(waiter).availablePermits());

            holder.crash();
            CompletableFuture<Void> served =
                    start(waiter, "waiter", () -> semaphore(waiter).acquire(2));
            sim.result(served, WITHIN);
            assertEquals(0, semaphore(waiter).availablePermits());
            semaphore(waiter).release(2);
            assertEquals(2, semaphore(waiter).availablePermits());
        });
    }

    /**
     * A member is cut from the others just after the leader applied its drain, before the answer. The
     * drain throws; once the network is back, the member gives back what it never learnt it held,
     * though its session lives on.
     */
    @Test
    void aDrainWhoseAnswerIsCutOffIsGivenBack() {
        UnaryOperator<Simulation.Builder> longSession =
                b -> b.nodes(n -> n.cpMemberCount(3).operationTimeout(Duration.ofSeconds(5)));
        Seeds.check(longSession, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode holder = others(nodes).get(0);
            SimNode witness = others(nodes).get(1);
            assertTrue(semaphore(witness).init(4));
            assertEquals(4, semaphore(holder).availablePermits());
            semaphore(holder).acquire(); // its session is open, it knows the leader
            sim.runFor(Duration.ofMillis(100));

            RaftGroup onLeader = group(leader(nodes));
            long before = RaftProbe.lastApplied(onLeader);
            CompletableFuture<Void> drained =
                    start(holder, "drainer", () -> semaphore(holder).drainPermits());
            sim.await("the leader applies the drain", () -> RaftProbe.lastApplied(onLeader) > before, WITHIN);
            assertFalse(drained.isDone(), "the caller already received the answer");
            sim.network().isolate(holder.host());
            sim.await("drainPermits() ends", drained::isDone, WITHIN);
            assertTrue(drained.isCompletedExceptionally(), "drainPermits() returned despite the cut");
            assertEquals(0, semaphore(witness).availablePermits(), "the drain was applied");

            sim.heal();
            sim.await("the drained permits come back", () -> semaphore(witness).availablePermits() == 3, WITHIN);
            semaphore(holder).release();
            assertEquals(4, semaphore(witness).availablePermits());
            assertThrows(IllegalStateException.class, () -> semaphore(holder).release());
        });
    }

    /** An increase or a reduction either counts once or fails, whatever the network drops. */
    @Test
    void aChangeCutOffFromTheMajorityIsAppliedOnceAtMost() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode admin = others(nodes).get(0);
            SimNode witness = others(nodes).get(1);
            assertTrue(semaphore(admin).init(10));
            RaftGroup onLeader = group(leader(nodes));
            long before = RaftProbe.lastApplied(onLeader);
            CompletableFuture<Void> change =
                    start(admin, "admin", () -> semaphore(admin).reducePermits(3));
            sim.await("the leader applies the change", () -> RaftProbe.lastApplied(onLeader) > before, WITHIN);
            sim.network().isolate(admin.host());
            // shorter than the operation timeout: the member sends the same command again once back
            sim.runFor(Duration.ofSeconds(1 + Math.floorMod(sim.seed(), 5)));
            sim.heal();
            sim.await("reducePermits() ends", change::isDone, WITHIN);
            boolean failed = change.isCompletedExceptionally();
            assertTrue(!failed || change.exceptionNow() instanceof LegioException, String.valueOf(change));
            int now = semaphore(witness).availablePermits();
            assertTrue(now == 7 || failed && now == 10, now + " permits after " + (failed ? "a failure" : "a success"));
        });
    }
}
