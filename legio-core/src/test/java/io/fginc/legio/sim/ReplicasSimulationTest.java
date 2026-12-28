package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Counters and sets replicated on every member: a member restarted under the same identity keeps
 * what its earlier processes wrote, and every member converges on the same contents.
 */
class ReplicasSimulationTest {

    private static final Duration CONVERGE = Duration.ofSeconds(30);

    @Test
    void aRestartedMemberKeepsTheTotalOfItsEarlierProcesses() {
        Seeds.check(b -> b.clockSkew(Duration.ofSeconds(2)), sim -> {
            Random random = new Random(sim.seed());
            List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start()));
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            long expected = 0;
            for (int round = 0; round < 4; round++) {
                for (int i = 0; i < 5; i++) {
                    long delta = random.nextLong(-100, 1001);
                    nodes.get(random.nextInt(nodes.size())).counter("sales").addAndGet(delta);
                    expected += delta;
                }
                awaitTotal(sim, nodes, expected);
                int restarted = random.nextInt(nodes.size());
                SimNode before = nodes.get(restarted);
                before.crash();
                SimNode after = sim.start(before.host());
                assertEquals(before.member().uuid(), after.member().uuid());
                nodes.set(restarted, after);
                // Before any exchange with the others: the new process starts its own total.
                after.counter("sales").incrementAndGet();
                expected += 1;
                sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
                awaitTotal(sim, nodes, expected);
            }
        });
    }

    @Test
    void aRestartedMemberCanAddAgainWhatItsEarlierProcessRemoved() {
        Seeds.check(b -> b.clockSkew(Duration.ofSeconds(2)), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            b.crdtSet("tags").add("x");
            b.crdtSet("tags").add("y");
            sim.await("both see x and y", () -> a.crdtSet("tags").containsAll(Set.of("x", "y")), CONVERGE);
            b.crdtSet("tags").remove("x");
            sim.await("a sees x removed", () -> !a.crdtSet("tags").contains("x"), CONVERGE);
            b.crash();
            SimNode again = sim.start(b.host());
            sim.awaitMembers(2, a, again);
            again.crdtSet("tags").add("x");
            again.crdtSet("tags").add("z");
            sim.runFor(Duration.ofSeconds(12));
            assertEquals(Set.of("x", "y", "z"), Set.copyOf(a.crdtSet("tags")));
            assertEquals(Set.of("x", "y", "z"), Set.copyOf(again.crdtSet("tags")));
        });
    }

    @Test
    void membersConvergeAfterLostChangesWithoutResendingWhatMatches() {
        Seeds.check(b -> b.lossRate(0.2), sim -> {
            Random random = new Random(sim.seed());
            List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start());
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            long expected = 0;
            for (int i = 0; i < 40; i++) {
                SimNode node = nodes.get(random.nextInt(nodes.size()));
                node.replicatedMap("m").put("k" + random.nextInt(10), i);
                node.crdtSet("s").add(random.nextInt(10));
                if (random.nextBoolean()) node.crdtSet("s").remove(random.nextInt(10));
                long delta = random.nextLong(-5, 6);
                node.counter("c").addAndGet(delta);
                expected += delta;
            }
            long total = expected;
            sim.await(
                    "the same contents everywhere",
                    () -> nodes.stream().allMatch(n -> n.counter("c").get() == total)
                            && nodes.stream()
                                            .map(n -> Set.copyOf(n.crdtSet("s")))
                                            .distinct()
                                            .count()
                                    == 1
                            && nodes.stream()
                                            .map(n -> java.util.Map.copyOf(n.replicatedMap("m")))
                                            .distinct()
                                            .count()
                                    == 1,
                    CONVERGE);
            assertTrue(nodes.getFirst().replicatedMap("m").size() > 0);
        });
    }

    @Test
    void aMissedChangeComesBackWhenOnlyTheMemberThatMissedItAsks() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            a.counter("c").addAndGet(1);
            a.crdtSet("s").add("x");
            a.replicatedMap("m").put("k", 1);
            sim.await(
                    "b holds the first changes",
                    () -> b.counter("c").get() == 1
                            && b.crdtSet("s").contains("x")
                            && Integer.valueOf(1).equals(b.replicatedMap("m").get("k")),
                    CONVERGE);
            // a never reaches b with its digests again; b's digests and every answer still go through.
            sim.network()
                    .dropRequests((from, bytes) ->
                            from.equals(a.host()) && ByteBuffer.wrap(bytes).getShort() == 179);
            sim.network().partition(List.of(a.host()), List.of(b.host()));
            a.counter("c").addAndGet(4);
            a.crdtSet("s").add("y");
            a.crdtSet("s").remove("x");
            a.replicatedMap("m").put("k", 2);
            // Parts and a structure b holds nothing of: only a's answers can tell b about them.
            for (int i = 0; i < 20; i++) a.replicatedMap("m").put("n" + i, i);
            a.counter("d").addAndGet(3);
            sim.runFor(Duration.ofMillis(50));
            sim.network().heal();
            sim.await(
                    "b repaired by its own digests",
                    () -> b.counter("c").get() == 5
                            && Set.copyOf(b.crdtSet("s")).equals(Set.of("y"))
                            && Integer.valueOf(2).equals(b.replicatedMap("m").get("k"))
                            && b.replicatedMap("m").size() == 21
                            && b.counter("d").get() == 3,
                    CONVERGE);
        });
    }

    @Test
    void anIdleClusterDoesNotResendItsContents() {
        Seeds.seeds(10, 10)
                .forEach(seed -> Seeds.runOne(seed, b -> b, sim -> {
                    List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start());
                    sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
                    var map = nodes.getFirst().<Integer, String>replicatedMap("big");
                    for (int k = 0; k < 500; k++) map.put(k, "value-" + k);
                    nodes.get(1).counter("c").addAndGet(5);
                    sim.await(
                            "every member holds the map",
                            () -> nodes.stream()
                                    .allMatch(n -> n.replicatedMap("big").size() == 500),
                            CONVERGE);
                    sim.runFor(Duration.ofSeconds(6));
                    long[] resent = {0};
                    sim.network().observeRequests(bytes -> {
                        if (ByteBuffer.wrap(bytes).getShort() == 58) resent[0] += bytes.length;
                    });
                    sim.runFor(Duration.ofSeconds(30));
                    assertEquals(0, resent[0], "bytes of contents resent in 30 s without any change");
                }));
    }

    private static void awaitTotal(Simulation sim, List<SimNode> nodes, long expected) {
        try {
            sim.await(
                    "every member sees " + expected,
                    () -> nodes.stream().allMatch(n -> n.counter("sales").get() == expected),
                    CONVERGE);
        } catch (AssertionError e) {
            throw new AssertionError(
                    e.getMessage() + ", seen: "
                            + nodes.stream().map(n -> n.counter("sales").get()).toList(),
                    e);
        }
    }
}
