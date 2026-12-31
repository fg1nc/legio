package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioCountDownLatch;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.cp.CpStructures;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.RaftProbe;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * {@link LegioCountDownLatch} on real Raft groups, 3 CP members and 2 other members, over many seeds: a
 * leader that dies after it applied a change and before it answers, under concurrent counts or while
 * members wait, a majority that goes away, a party that dies, and a restart of the whole cluster.
 */
class SimulatedCpCountDownLatchTest {

    private static final Duration WITHIN = Duration.ofSeconds(60);
    private static final Duration LONG = Duration.ofMinutes(5);

    private static final UnaryOperator<Simulation.Builder> CP =
            b -> b.nodes(n -> n.cpMemberCount(3).operationTimeout(Duration.ofSeconds(10)));

    private static final UnaryOperator<Simulation.Builder> PERSISTENT_CP = b -> b.nodes(n -> n.cpMemberCount(3)
            .operationTimeout(Duration.ofSeconds(10))
            .persistentMaps("kept")
            .persistenceDir(Path.of(Simulation.MAPS_DIR).toAbsolutePath()));

    private static RaftGroup group(SimNode node) {
        return node.raftGroups().group(CpStructures.GROUP, CpStructures::stateMachine);
    }

    private static List<SimNode> fiveNodes(Simulation sim) {
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            nodes.add(sim.start());
        }
        awaitLeader(sim, nodes);
        return nodes;
    }

    private static void awaitLeader(Simulation sim, List<SimNode> nodes) {
        sim.awaitMembers(nodes.size(), nodes.toArray(SimNode[]::new));
        sim.await("a leader", () -> leader(nodes) != null, WITHIN);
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

    private static boolean copy(SimNode node, SimNode leader) {
        return RaftProbe.peers(group(leader)).contains(RaftProbe.selfId(group(node)));
    }

    /** A member that holds no copy of the group. */
    private static SimNode client(List<SimNode> nodes, SimNode leader) {
        return nodes.stream().filter(n -> !copy(n, leader)).findFirst().orElseThrow();
    }

    private static LegioCountDownLatch latch(SimNode node) {
        return node.cp().countDownLatch("l");
    }

    /** Runs {@code call} on {@code node}; a future of what it gives or throws. */
    private static <T> CompletableFuture<T> start(SimNode node, Callable<T> call) {
        CompletableFuture<T> result = new CompletableFuture<>();
        node.run("caller", () -> {
            try {
                result.complete(call.call());
            } catch (Exception | AssertionError e) {
                result.completeExceptionally(e);
            }
        });
        return result;
    }

    private static CompletableFuture<Boolean> waiter(SimNode node, Duration limit) {
        return start(node, () -> latch(node).await(limit));
    }

    private static List<CompletableFuture<Boolean>> waiters(List<SimNode> nodes, int each) {
        List<CompletableFuture<Boolean>> waiters = new ArrayList<>();
        for (int i = 0; i < nodes.size() * each; i++) {
            waiters.add(waiter(nodes.get(i % nodes.size()), LONG));
        }
        return waiters;
    }

    private static CompletableFuture<Integer> count(SimNode node) {
        return start(node, () -> {
            latch(node).countDown();
            return 0;
        });
    }

    /** The entry is committed and applied, and the leader dies with the answer. */
    @Test
    void aChangeAppliedByALeaderThatDiesBeforeAnsweringIsNotAppliedAgain() {
        for (boolean opening : List.of(true, false)) {
            Seeds.check(CP, sim -> {
                List<SimNode> nodes = fiveNodes(sim);
                SimNode leader = leader(nodes);
                SimNode caller = client(nodes, leader);
                assertTrue(latch(caller).trySetCount(opening ? 1 : 3)); // its session is open, it knows the leader
                if (opening) {
                    latch(caller).countDown();
                }
                sim.runFor(Duration.ofMillis(100));

                RaftGroup onLeader = group(leader);
                long before = RaftProbe.lastApplied(onLeader);
                CompletableFuture<Boolean> answer = start(caller, () -> {
                    if (opening) {
                        return latch(caller).trySetCount(2);
                    }
                    latch(caller).countDown();
                    return true;
                });
                sim.await("the leader applies the change", () -> RaftProbe.lastApplied(onLeader) > before, WITHIN);
                assertFalse(answer.isDone(), "the caller already has its answer");
                leader.crash();

                assertTrue(sim.result(answer, WITHIN), "the answer of the only application");
                assertEquals(2, latch(caller).getCount());
            });
        }
    }

    @Test
    void theCountIsExactWhileTheLeaderDies() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            List<SimNode> alive = nodes.stream().filter(n -> n != leader).toList();
            int parties = 24;
            latch(alive.getFirst()).trySetCount(parties + 1);
            List<CompletableFuture<Integer>> counts = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                SimNode node = alive.get(i % alive.size());
                counts.add(start(node, () -> {
                    for (int n = 0; n < parties / 8; n++) {
                        latch(node).countDown();
                    }
                    return 0;
                }));
            }
            List<CompletableFuture<Boolean>> waiters = waiters(alive, 5);
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 30_000) * 1000L));
            leader.crash();

            counts.forEach(c -> sim.result(c, WITHIN));
            assertEquals(1, latch(alive.getLast()).getCount(), "each party counted once");
            assertTrue(waiters.stream().noneMatch(CompletableFuture::isDone), "nobody goes on before zero");
            latch(alive.getLast()).countDown();
            waiters.forEach(w -> assertTrue(sim.result(w, WITHIN)));
        });
    }

    /**
     * The members wait on a leader that dies; the round ends under the next one, which opens another
     * round at once. Nobody waits for that one, though its count is not zero either.
     */
    @Test
    void everyWaiterGoesOnUnderTheNextLeaderEvenIfAnotherRoundIsOpen() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            List<SimNode> alive = nodes.stream().filter(n -> n != leader).toList();
            latch(alive.getFirst()).trySetCount(2);
            List<CompletableFuture<Boolean>> waiters = waiters(alive, 25);
            latch(leader).countDown();
            sim.runFor(Duration.ofSeconds(1)); // every waiter has read the round and watches its end
            assertTrue(waiters.stream().noneMatch(CompletableFuture::isDone), "nobody goes on before zero");
            leader.crash();

            assertEquals(0, sim.result(count(alive.getLast()), WITHIN));
            assertTrue(latch(alive.getLast()).trySetCount(4), "the count was zero");
            waiters.forEach(w -> assertTrue(sim.result(w, WITHIN)));
            assertEquals(4, latch(alive.getFirst()).getCount(), "the counts of one round stay in it");
            assertFalse(sim.result(waiter(alive.getFirst(), Duration.ofSeconds(3)), WITHIN), "the new round is open");
        });
    }

    @Test
    void withoutAMajorityAChangeIsUncertainThenAppliedAtMostOnce() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            SimNode caller = client(nodes, leader);
            latch(caller).trySetCount(3);
            RaftGroup onLeader = group(leader);
            long before = RaftProbe.lastIndex(onLeader);
            CompletableFuture<Integer> counted = count(caller);
            sim.await("the count is on the leader", () -> RaftProbe.lastIndex(onLeader) > before, WITHIN);
            // the leader keeps the caller but loses both of its followers
            nodes.stream()
                    .filter(n -> n != leader && copy(n, leader))
                    .forEach(n -> sim.network().isolate(n.host()));

            CompletableFuture<Boolean> set = start(caller, () -> latch(caller).trySetCount(9));
            CompletableFuture<Integer> read = start(caller, () -> latch(caller).getCount());
            CompletableFuture<Boolean> wait = waiter(caller, LONG);
            CompletableFuture<Integer> notSent = count(caller);
            sim.await(
                    "the calls end",
                    () -> counted.isDone() && set.isDone() && read.isDone() && wait.isDone() && notSent.isDone(),
                    WITHIN);
            assertInstanceOf(UnknownOutcomeException.class, set.exceptionNow());
            if (counted.isCompletedExceptionally()) {
                assertInstanceOf(UnknownOutcomeException.class, counted.exceptionNow());
            }
            for (CompletableFuture<?> unchanged : List.of(read, wait, notSent)) {
                assertInstanceOf(LegioException.class, unchanged.exceptionNow());
                assertFalse(unchanged.exceptionNow() instanceof UnknownOutcomeException, "nothing was sent");
            }

            sim.heal();
            sim.await(
                    "the majority is back",
                    () -> {
                        CompletableFuture<Integer> again =
                                start(caller, () -> latch(caller).getCount());
                        sim.runFor(Duration.ofSeconds(2));
                        return again.isDone() && !again.isCompletedExceptionally();
                    },
                    WITHIN);
            sim.runFor(Duration.ofSeconds(20)); // what was still on its way has arrived
            int after = latch(caller).getCount();
            assertTrue(after == 2 || after == 3 && counted.isCompletedExceptionally(), "count " + after);
            latch(caller).countDown();
            sim.runFor(Duration.ofSeconds(20));
            assertEquals(after - 1, latch(caller).getCount(), "nothing comes back later");
        });
    }

    @Test
    void aMemberCutForAMomentFindsTheRoundThatEndedMeanwhile() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            SimNode cut = client(nodes, leader);
            latch(leader).trySetCount(1);
            CompletableFuture<Boolean> waiter = waiter(cut, LONG);
            sim.runFor(Duration.ofSeconds(1));
            sim.network().isolate(cut.host());
            sim.result(count(leader), WITHIN);
            sim.runFor(Duration.ofSeconds(2));
            assertFalse(waiter.isDone());
            sim.heal();
            assertTrue(sim.result(waiter, WITHIN));
        });
    }

    /** The leader runs rounds of one party itself, is cut from the others until they elect another one, then comes back. */
    @Test
    void aLeaderThatIsCutForAMomentGoesOnWithItsRounds() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode cut = leader(nodes);
            List<SimNode> others = nodes.stream().filter(n -> n != cut).toList();
            assertTrue(cut.cp().countDownLatch("held").trySetCount(1));
            CompletableFuture<Boolean> held =
                    start(cut, () -> cut.cp().countDownLatch("held").await(LONG));
            AtomicInteger rounds = new AtomicInteger();
            AtomicBoolean stop = new AtomicBoolean();
            CompletableFuture<Boolean> running = start(cut, () -> {
                while (!stop.get()) {
                    assertTrue(latch(cut).trySetCount(1), "only this caller opens rounds");
                    assertEquals(1, latch(cut).getCount());
                    latch(cut).countDown();
                    assertTrue(latch(cut).await(LONG), "the round is over");
                    rounds.incrementAndGet();
                }
                return true;
            });
            sim.await("some rounds", () -> rounds.get() > 3 || running.isDone(), WITHIN);
            sim.network().isolate(cut.host());
            sim.await("another leader", () -> leader(others) != null || running.isDone(), WITHIN);
            sim.heal();
            int resumed = rounds.get();
            sim.await("more rounds", () -> rounds.get() > resumed + 3 || running.isDone(), WITHIN);
            stop.set(true);
            assertTrue(sim.result(running, WITHIN));
            assertFalse(held.isDone(), "the change of leader does not end a wait");
            others.getFirst().cp().countDownLatch("held").countDown();
            assertTrue(sim.result(held, WITHIN));
        });
    }

    @Test
    void nobodyCountsForAPartyThatDies() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            SimNode party = client(nodes, leader);
            List<SimNode> alive = nodes.stream().filter(n -> n != party).toList();
            latch(leader).trySetCount(2);
            latch(party).countDown();
            CompletableFuture<Boolean> itsOwnWait = waiter(party, LONG);
            CompletableFuture<Boolean> waiter = waiter(alive.getLast(), Duration.ofMinutes(4));
            sim.runFor(Duration.ofSeconds(1));
            party.crash();
            assertFalse(sim.result(waiter, Duration.ofMinutes(5)), "the limit ends the wait");
            assertFalse(itsOwnWait.isDone());
            assertEquals(1, latch(leader).getCount(), "what it counted stays, nobody counts in its place");
            latch(alive.getLast()).countDown();
            assertTrue(sim.result(waiter(leader, LONG), WITHIN));
        });
    }

    @Test
    void aMemberThatLeavesEndsItsOwnWaitsOnly() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            SimNode leaving = client(nodes, leader);
            latch(leader).trySetCount(1);
            CompletableFuture<Boolean> ended = waiter(leaving, LONG);
            CompletableFuture<Boolean> other = waiter(leader, LONG);
            sim.runFor(Duration.ofSeconds(1));
            CompletableFuture<Integer> left = start(leader, () -> {
                leaving.shutdown();
                return 0;
            });
            sim.await("the member leaves", () -> left.isDone() && ended.isDone(), WITHIN);
            assertInstanceOf(LegioException.class, ended.exceptionNow());
            assertFalse(other.isDone());
            latch(leader).countDown();
            assertTrue(sim.result(other, WITHIN));
        });
    }

    @Test
    void anOpenRoundOutlivesARestartOfTheWholeCluster() {
        Seeds.check(PERSISTENT_CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode caller = client(nodes, leader(nodes));
            latch(caller).trySetCount(3);
            latch(caller).countDown();
            nodes.forEach(SimNode::crash);

            List<SimNode> back = new ArrayList<>();
            nodes.forEach(n -> back.add(sim.start(n.host())));
            awaitLeader(sim, back);
            SimNode any = back.getFirst();
            assertEquals(2, sim.result(start(any, () -> latch(any).getCount()), WITHIN));
            assertFalse(latch(any).trySetCount(7), "the round is still open");
            CompletableFuture<Boolean> waiter = waiter(back.getLast(), LONG);
            latch(any).countDown();
            latch(back.getLast()).countDown();
            assertTrue(sim.result(waiter, WITHIN));
            assertTrue(latch(any).trySetCount(1), "the next round");
        });
    }
}
