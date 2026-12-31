package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.CpAtomicLong;
import io.fginc.legio.CpMap;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.cp.CpStructures;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.RaftProbe;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * {@link CpAtomicLong} on real Raft groups, 3 CP members and 2 other members, over many seeds: a
 * leader that dies after it applied a change and before it answers, one that dies under concurrent
 * changes of every kind, and a majority that goes away.
 */
class SimulatedCpAtomicLongTest {

    private static final Duration WITHIN = Duration.ofSeconds(60);

    private static final UnaryOperator<Simulation.Builder> CP =
            b -> b.nodes(n -> n.cpMemberCount(3).operationTimeout(Duration.ofSeconds(10)));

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

    private static boolean copy(SimNode node, SimNode leader) {
        return RaftProbe.peers(group(leader)).contains(RaftProbe.selfId(group(node)));
    }

    /** Runs {@code call} on {@code node}; a future of what it gives or throws. */
    private static <T> CompletableFuture<T> start(SimNode node, Function<CpAtomicLong, T> call) {
        CompletableFuture<T> result = new CompletableFuture<>();
        node.run("caller", () -> {
            try {
                result.complete(call.apply(node.cp().atomicLong("n")));
            } catch (RuntimeException e) {
                result.completeExceptionally(e);
            }
        });
        return result;
    }

    /**
     * The entry is committed and applied, and the leader dies with the answer. Applied twice, each of
     * these changes would answer something else the second time.
     */
    @Test
    void aChangeAppliedByALeaderThatDiesBeforeAnsweringIsNotAppliedAgain() {
        Map<Function<CpAtomicLong, CompletableFuture<Long>>, long[]> changes = new LinkedHashMap<>();
        changes.put(n -> CompletableFuture.completedFuture(n.getAndSet(7)), new long[] {5, 7});
        changes.put(n -> CompletableFuture.completedFuture(n.getAndIncrement()), new long[] {5, 6});
        changes.put(n -> CompletableFuture.completedFuture(n.compareAndSet(5, 9) ? 1L : 0L), new long[] {1, 9});
        changes.put(n -> CompletableFuture.completedFuture(n.alterAndGet(v -> v * 2)), new long[] {10, 10});
        changes.put(CpAtomicLong::decrementAndGetAsync, new long[] {4, 4});
        changes.put(n -> n.getAndSetAsync(7), new long[] {5, 7});
        changes.forEach((change, expected) -> Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            SimNode caller =
                    nodes.stream().filter(n -> !copy(n, leader)).findFirst().orElseThrow();
            caller.cp().atomicLong("n").set(5); // its session is open, it knows the leader
            sim.runFor(Duration.ofMillis(100));

            RaftGroup onLeader = group(leader);
            long before = RaftProbe.lastApplied(onLeader);
            CompletableFuture<Long> answer = new CompletableFuture<>();
            start(
                    caller,
                    n -> change.apply(n).whenComplete((v, e) -> {
                        if (e == null) {
                            answer.complete(v);
                        } else {
                            answer.completeExceptionally(e);
                        }
                    }));
            sim.await("the leader applies the change", () -> RaftProbe.lastApplied(onLeader) > before, WITHIN);
            assertFalse(answer.isDone(), "the caller already has its answer");
            leader.crash();

            assertEquals(expected[0], sim.result(answer, WITHIN), "the answer of the only application");
            assertEquals(expected[1], caller.cp().atomicLong("n").get());
        }));
    }

    @Test
    void confirmedChangesOfEveryKindApplyOnceWhileTheLeaderDies() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            List<SimNode> alive = nodes.stream().filter(n -> n != leader).toList();
            int each = 15;
            List<CompletableFuture<List<Long>>> clients = new ArrayList<>();
            for (SimNode node : alive) {
                for (int kind = 0; kind < 3; kind++) {
                    int k = kind;
                    clients.add(start(node, n -> {
                        List<Long> replaced = new ArrayList<>();
                        List<CompletableFuture<Long>> sent = new ArrayList<>();
                        for (int i = 0; i < each; i++) {
                            switch (k) {
                                case 0 -> replaced.add(n.getAndIncrement());
                                case 1 -> replaced.add(n.getAndAlter(v -> v + 1));
                                default -> sent.add(n.getAndIncrementAsync());
                            }
                        }
                        CompletableFuture<Void> all = CompletableFuture.allOf(sent.toArray(CompletableFuture[]::new));
                        while (!all.isDone()) {
                            node.sleep(Duration.ofMillis(5));
                        }
                        sent.forEach(f -> replaced.add(f.join()));
                        return replaced;
                    }));
                }
            }
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 60_000) * 1000L));
            leader.crash();

            Set<Long> replaced = new HashSet<>();
            for (CompletableFuture<List<Long>> client : clients) {
                replaced.addAll(sim.result(client, WITHIN));
            }
            long changes = (long) clients.size() * each;
            assertEquals(changes, alive.getFirst().cp().atomicLong("n").get(), "every change applied once");
            assertEquals(changes, replaced.size(), "each replaced a value that no other one replaced");
        });
    }

    @Test
    void withoutAMajorityAChangeIsUncertainThenAppliedAtMostOnce() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            SimNode caller =
                    nodes.stream().filter(n -> !copy(n, leader)).findFirst().orElseThrow();
            caller.cp().atomicLong("n").set(5);
            // the leader keeps the caller but loses both of its followers
            nodes.stream()
                    .filter(n -> n != leader && copy(n, leader))
                    .forEach(n -> sim.network().isolate(n.host()));

            CompletableFuture<Long> change = start(caller, CpAtomicLong::incrementAndGet);
            CompletableFuture<Long> async = start(caller, n -> {
                CompletableFuture<Long> f = n.incrementAndGetAsync();
                while (!f.isDone()) {
                    caller.sleep(Duration.ofMillis(5));
                }
                return f.join();
            });
            CompletableFuture<Long> read = start(caller, CpAtomicLong::get);
            sim.await("the calls end", () -> change.isDone() && async.isDone() && read.isDone(), WITHIN);
            assertInstanceOf(UnknownOutcomeException.class, change.exceptionNow());
            assertInstanceOf(UnknownOutcomeException.class, async.exceptionNow());
            assertInstanceOf(LegioException.class, read.exceptionNow());
            assertFalse(read.exceptionNow() instanceof UnknownOutcomeException, "a read changes nothing");

            sim.heal();
            sim.await(
                    "the majority is back",
                    () -> {
                        CompletableFuture<Long> again = start(caller, CpAtomicLong::get);
                        sim.runFor(Duration.ofSeconds(2));
                        return again.isDone() && !again.isCompletedExceptionally();
                    },
                    WITHIN);
            sim.runFor(Duration.ofSeconds(20)); // what was still on its way has arrived
            long after = caller.cp().atomicLong("n").get();
            assertTrue(after >= 5 && after <= 7, "each of the two applied at most once: " + after);
            assertEquals(after + 1, caller.cp().atomicLong("n").incrementAndGet(), "a confirmed change counts once");
            sim.runFor(Duration.ofSeconds(20));
            assertEquals(after + 1, caller.cp().atomicLong("n").get());
        });
    }

    /**
     * A member, the leader or not, stops in the middle of its changes and those of the others: a confirmed
     * change is applied, one said to have changed nothing is not, and nothing is applied twice.
     */
    @Test
    void aStopAmongChangesLeavesNoFalseAnswer() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            Set<Long> confirmed = new HashSet<>();
            Set<Long> refused = new HashSet<>();
            long[] sent = {0};
            for (SimNode node : List.copyOf(nodes)) {
                for (int i = 0; i < 4; i++) {
                    node.run("writer", () -> {
                        CpAtomicLong counter = node.cp().atomicLong("n");
                        CpMap<Long, Boolean> map = node.cp().map("m");
                        while (true) {
                            long id = sent[0]++;
                            try {
                                if (id % 2 == 0) {
                                    counter.incrementAndGet();
                                } else {
                                    map.set(id, true);
                                }
                                confirmed.add(id);
                            } catch (UnknownOutcomeException e) {
                                return;
                            } catch (LegioException e) {
                                refused.add(id);
                                return;
                            }
                        }
                    });
                }
            }
            SimNode leader = leader(nodes);
            List<SimNode> rest = nodes.stream().filter(n -> n != leader).toList();
            SimNode leaving = sim.seed() % 2 == 0 ? leader : rest.getLast();
            SimNode reader = rest.getFirst();
            sim.runFor(Duration.ofMillis(50 + Math.floorMod(sim.seed() * 7919, 400)));
            CompletableFuture<Void> left = new CompletableFuture<>();
            reader.run("stop", () -> {
                leaving.shutdown();
                left.complete(null);
            });
            sim.result(left, WITHIN);
            CompletableFuture<Void> checked = new CompletableFuture<>();
            assertTrue(confirmed.size() > 20, "changes were confirmed: " + confirmed.size());
            Set<Long> before = Set.copyOf(confirmed);
            Set<Long> failed = Set.copyOf(refused);
            reader.run("reader", () -> {
                try {
                    CpMap<Long, Boolean> map = reader.cp().map("m");
                    for (long id : before) {
                        if (id % 2 == 1) assertTrue(map.containsKey(id), "confirmed, yet lost: " + id);
                    }
                    for (long id : failed) {
                        if (id % 2 == 1) assertFalse(map.containsKey(id), "said not applied, yet it is: " + id);
                    }
                    long value = reader.cp().atomicLong("n").get();
                    long sure = before.stream().filter(id -> id % 2 == 0).count();
                    assertTrue(value >= sure, value + " >= " + sure);
                    long most = (sent[0] + 1) / 2
                            - failed.stream().filter(id -> id % 2 == 0).count();
                    assertTrue(value <= most, value + " <= " + most);
                    checked.complete(null);
                } catch (Throwable e) {
                    checked.completeExceptionally(e);
                }
            });
            sim.result(checked, WITHIN);
        });
    }
}
