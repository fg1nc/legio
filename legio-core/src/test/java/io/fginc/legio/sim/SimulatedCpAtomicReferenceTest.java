package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.Codec;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.cp.CpStructures;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.RaftProbe;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * {@link LegioReference} on real Raft groups, 3 CP members and 2 other members, over many seeds: a
 * leader that dies after it applied a change and before it answers, one that dies under concurrent
 * replacements of the same value, and a majority that goes away.
 */
class SimulatedCpAtomicReferenceTest {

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

    private static LegioReference<String> reference(SimNode node) {
        return node.cp().atomicReference("r", Codec.TEXT);
    }

    /** Runs {@code call} on {@code node}; a future of what it gives or throws. */
    private static <T> CompletableFuture<T> start(SimNode node, Function<LegioReference<String>, T> call) {
        CompletableFuture<T> result = new CompletableFuture<>();
        node.run("caller", () -> {
            try {
                result.complete(call.apply(reference(node)));
            } catch (RuntimeException e) {
                result.completeExceptionally(e);
            }
        });
        return result;
    }

    /**
     * The entry is committed and applied, and the leader dies with the answer. Applied twice, the
     * replacement would answer false though it was made, and the exchange would answer its own value.
     */
    @Test
    void aChangeAppliedByALeaderThatDiesBeforeAnsweringIsNotAppliedAgain() {
        Map<Function<LegioReference<String>, String>, String> changes = new LinkedHashMap<>();
        changes.put(r -> r.getAndSet("new"), "old");
        changes.put(r -> r.compareAndSet("old", "new") ? "replaced" : "refused", "replaced");
        changes.forEach((change, expected) -> Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            SimNode caller =
                    nodes.stream().filter(n -> !copy(n, leader)).findFirst().orElseThrow();
            reference(caller).set("old"); // its session is open, it knows the leader
            sim.runFor(Duration.ofMillis(100));

            RaftGroup onLeader = group(leader);
            long before = RaftProbe.lastApplied(onLeader);
            CompletableFuture<String> answer = start(caller, change);
            sim.await("the leader applies the change", () -> RaftProbe.lastApplied(onLeader) > before, WITHIN);
            assertFalse(answer.isDone(), "the caller already has its answer");
            leader.crash();

            assertEquals(expected, sim.result(answer, WITHIN), "the answer of the only application");
            assertEquals("new", reference(caller).get());
        }));
    }

    /**
     * Two callers on every member left replace the value they read by their own, while the leader dies.
     * The confirmed replacements must form one chain: each value replaced by a single other one.
     */
    @Test
    void aValueIsReplacedByOneCallerOnlyWhileTheLeaderDies() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            List<SimNode> alive = nodes.stream().filter(n -> n != leader).toList();
            int each = 6;
            reference(alive.getFirst()).set("start");
            List<CompletableFuture<Map<String, String>>> clients = new ArrayList<>();
            for (int c = 0; c < alive.size() * 2; c++) {
                int client = c;
                clients.add(start(alive.get(c % alive.size()), r -> {
                    Map<String, String> replaced = new LinkedHashMap<>();
                    for (int i = 0; i < each; i++) {
                        String mine = client + "-" + i;
                        String current = r.get();
                        while (!r.compareAndSet(current, mine)) {
                            current = r.get();
                        }
                        replaced.put(current, mine);
                    }
                    return replaced;
                }));
            }
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 60_000) * 1000L));
            leader.crash();

            Map<String, String> next = new LinkedHashMap<>();
            for (CompletableFuture<Map<String, String>> client : clients) {
                sim.result(client, WITHIN).forEach((from, to) -> {
                    String other = next.put(from, to);
                    assertTrue(other == null, from + " replaced by " + other + " and by " + to);
                });
            }
            String last = "start";
            int changes = 0;
            while (next.containsKey(last)) {
                last = next.get(last);
                changes++;
            }
            assertEquals(clients.size() * each, changes, "every confirmed replacement is in the chain");
            assertEquals(last, reference(alive.getFirst()).get());
        });
    }

    @Test
    void withoutAMajorityAReplacementIsUncertainThenAppliedAtMostOnce() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            SimNode caller =
                    nodes.stream().filter(n -> !copy(n, leader)).findFirst().orElseThrow();
            reference(caller).set("old");
            // the leader keeps the caller but loses both of its followers
            nodes.stream()
                    .filter(n -> n != leader && copy(n, leader))
                    .forEach(n -> sim.network().isolate(n.host()));

            CompletableFuture<Boolean> first = start(caller, r -> r.compareAndSet("old", "one"));
            CompletableFuture<Boolean> second = start(caller, r -> r.compareAndSet("old", "two"));
            CompletableFuture<String> read = start(caller, LegioReference::get);
            sim.await("the calls end", () -> first.isDone() && second.isDone() && read.isDone(), WITHIN);
            assertInstanceOf(UnknownOutcomeException.class, first.exceptionNow());
            assertInstanceOf(UnknownOutcomeException.class, second.exceptionNow());
            assertInstanceOf(LegioException.class, read.exceptionNow());
            assertFalse(read.exceptionNow() instanceof UnknownOutcomeException, "a read changes nothing");

            sim.heal();
            sim.await(
                    "the majority is back",
                    () -> {
                        CompletableFuture<String> again = start(caller, LegioReference::get);
                        sim.runFor(Duration.ofSeconds(2));
                        return again.isDone() && !again.isCompletedExceptionally();
                    },
                    WITHIN);
            sim.runFor(Duration.ofSeconds(20)); // what was still on its way has arrived
            String after = reference(caller).get();
            assertTrue(List.of("old", "one", "two").contains(after), after);
            assertTrue(reference(caller).compareAndSet(after, "confirmed"));
            sim.runFor(Duration.ofSeconds(20));
            assertEquals("confirmed", reference(caller).get(), "nothing comes back later");
        });
    }
}
