package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapInfo;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.UnknownOutcomeException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * The 0.1 cluster scenarios on simulated nodes, over many seeds ({@link Seeds}). Each seed draws
 * its own latencies, task orders and member ids; a failure names the seed that replays it.
 */
class SimulatedClusterTest {

    @Test
    void aSeedReplaysTheSameRun() {
        for (Seeds.Scenario scenario :
                List.<Seeds.Scenario>of(SimulatedClusterTest::crash, SimulatedClusterTest::split)) {
            long first = Seeds.runOne(42, UnaryOperator.identity(), scenario);
            long again = Seeds.runOne(42, UnaryOperator.identity(), scenario);
            long other = Seeds.runOne(43, UnaryOperator.identity(), scenario);
            assertEquals(first, again, "same seed, same steps");
            assertNotEquals(first, other, "another seed, other steps");
        }
    }

    @Test
    void secondNodeKeepsTheDataWhenTheFirstCrashes() {
        Seeds.check(SimulatedClusterTest::crash);
    }

    private static void crash(Simulation sim) {
        SimNode a = sim.start();
        SimNode b = sim.start();
        sim.awaitMembers(2, a, b);
        Map<String, Integer> onA = a.map("orders");
        for (int i = 0; i < 100; i++) {
            onA.put("k" + i, i);
        }
        Map<String, Integer> onB = b.map("orders");
        assertAll(onB, 100);

        a.crash();
        // Asked before the crash is detected: waits for the dead member's removal, then answers.
        assertEquals(100, onB.size());
        sim.awaitMembers(1, b);
        assertAll(onB, 100);
    }

    @Test
    void threeNodesSurviveACrashAJoinAndTwoGracefulLeaves() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            Map<String, Integer> onC = c.map("data");
            for (int i = 0; i < 200; i++) {
                onC.put("k" + i, i);
            }

            b.crash();
            sim.awaitMembers(2, a, c);
            assertAll(a.map("data"), 200);

            SimNode d = sim.start();
            sim.awaitMembers(3, a, c, d);
            assertAll(d.map("data"), 200);

            a.shutdown();
            sim.awaitMembers(2, c, d);
            assertAll(c.map("data"), 200);

            c.shutdown();
            sim.awaitMembers(1, d);
            assertAll(d.map("data"), 200);
            assertEquals(200, d.map("data").size());
        });
    }

    @Test
    void clusterInfoSeesACrashPutTheDataAtRiskUntilTheCopiesAreRebuilt() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            Map<Integer, Integer> onA = a.map("data");
            for (int i = 0; i < 300; i++) {
                onA.put(i, i);
            }
            awaitRedundancy(sim, a, Redundancy.SAFE);

            c.crash();
            ClusterInfo atRisk = sim.result(a.clusterInfo(), Duration.ofSeconds(10));
            assertEquals(Redundancy.AT_RISK, atRisk.redundancy(), atRisk::toString);
            assertFalse(atRisk.complete());

            sim.awaitMembers(2, a, b);
            awaitRedundancy(sim, a, Redundancy.SAFE);
            ClusterInfo healed = sim.result(b.clusterInfo(), Duration.ofSeconds(10));
            assertEquals(
                    List.of(new MapInfo("data", 300, healed.maps().getFirst().bytes())),
                    healed.maps(),
                    healed::toString);
            assertEquals(
                    271, healed.members().stream().mapToInt(MemberInfo::backups).sum());
        });
    }

    /** Asks {@code node} for the cluster info every 200 ms of virtual time until it reports {@code expected}. */
    static ClusterInfo awaitRedundancy(Simulation sim, SimNode node, Redundancy expected) {
        ClusterInfo info = null;
        for (int attempt = 0; attempt < 150; attempt++) {
            info = sim.result(node.clusterInfo(), Duration.ofSeconds(10));
            if (info.redundancy() == expected) {
                return info;
            }
            sim.runFor(Duration.ofMillis(200));
        }
        throw new AssertionError("Redundancy still not " + expected + " after 30 s of virtual time:\n" + info);
    }

    @Test
    void memberAttributesReachEveryMemberAndLaterJoiners() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            a.membership().setAttribute("http.url", "http://" + a.host() + ":8080/");
            awaitAttributes(sim, b, a, Map.of("http.url", "http://" + a.host() + ":8080/"));

            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            awaitAttributes(sim, c, a, Map.of("http.url", "http://" + a.host() + ":8080/"));

            a.membership().setAttribute("http.url", null);
            awaitAttributes(sim, b, a, Map.of());
            awaitAttributes(sim, c, a, Map.of());
        });
    }

    /** Runs the simulation until {@code observer} reports {@code expected} as the attributes of {@code member}. */
    private static void awaitAttributes(
            Simulation sim, SimNode observer, SimNode member, Map<String, String> expected) {
        for (int attempt = 0; attempt < 150; attempt++) {
            if (observer.info().members().stream()
                    .anyMatch(i ->
                            i.member().equals(member.member()) && i.attributes().equals(expected))) {
                return;
            }
            sim.runFor(Duration.ofMillis(200));
        }
        throw new AssertionError(observer + " does not see " + expected + " on " + member + ":\n" + observer.info());
    }

    @Test
    void nodesStartedTogetherFormOneCluster() {
        Seeds.check(sim -> {
            List<SimNode> nodes = sim.startTogether(3);
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
        });
    }

    @Test
    void aSplitClusterMergesBackAndKeepsTheLastWrites() {
        Seeds.check(SimulatedClusterTest::split);
    }

    private static void split(Simulation sim) {
        SimNode a = sim.start();
        SimNode b = sim.start();
        sim.awaitMembers(2, a, b);
        Map<String, String> onA = a.map("m");
        Map<String, String> onB = b.map("m");
        onA.put("shared", "before");
        onA.put("removed-later", "x");

        sim.partition(List.of(a), List.of(b));
        sim.awaitMembers(1, a);
        sim.awaitMembers(1, b);
        onA.put("only-a", "1");
        onB.put("only-b", "2");
        onA.put("shared", "from-a");
        sim.runFor(Duration.ofMillis(20));
        onB.put("shared", "from-b");
        onB.remove("removed-later");

        sim.heal();
        sim.awaitMembers(2, a, b);
        sim.await(
                "data converged",
                () -> "from-b".equals(onA.get("shared"))
                        && "1".equals(onB.get("only-a"))
                        && "2".equals(onA.get("only-b"))
                        && onA.get("removed-later") == null,
                Duration.ofMinutes(1));
        assertEquals(Map.of("shared", "from-b", "only-a", "1", "only-b", "2"), new HashMap<>(onB));
    }

    @Test
    void aWriteMadeAfterAnotherWinsWhateverTheMachineClocks() {
        Seeds.check(setup -> setup.clockSkew(Duration.ofSeconds(30)), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            Map<String, String> onA = a.map("m");
            Map<String, String> onB = b.map("m");
            List<String> keys = IntStream.range(0, 60).mapToObj(i -> "k" + i).toList();
            keys.forEach(k -> onA.put(k, "from-a"));
            keys.forEach(k -> assertEquals("from-a", onB.get(k)));

            sim.partition(List.of(b), List.of(a, c));
            sim.awaitMembers(2, a, c);
            sim.awaitMembers(1, b);
            keys.forEach(k -> onB.put(k, "from-b"));

            sim.heal();
            sim.awaitMembers(3, a, b, c);
            sim.await(
                    "b's later writes kept",
                    () -> keys.stream().allMatch(k -> "from-b".equals(onA.get(k))),
                    Duration.ofMinutes(1));
        });
    }

    @Test
    void aRestartedNodeJoinsAgainOnTheSameAddressWithItsIdentity() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            Map<String, Integer> onA = a.map("m");
            for (int i = 0; i < 50; i++) {
                onA.put("k" + i, i);
            }

            b.crash();
            SimNode again = sim.start(b.host());
            sim.awaitMembers(2, a, again);
            assertEquals(b.member().uuid(), again.member().uuid());
            assertAll(again.map("m"), 50);
        });
    }

    @Test
    void aRestartedNodeWithANewIdentityReplacesTheOldMember() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            Map<String, Integer> onA = a.map("m");
            for (int i = 0; i < 50; i++) {
                onA.put("k" + i, i);
            }

            b.crash();
            SimNode again = sim.startAnew(b.host());
            sim.awaitMembers(2, a, again);
            assertNotEquals(b.member().uuid(), again.member().uuid());
            assertAll(again.map("m"), 50);
        });
    }

    @Test
    void aPausedNodeIsRemovedThenComesBack() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            Map<String, Integer> onA = a.map("m");
            for (int i = 0; i < 50; i++) {
                onA.put("k" + i, i);
            }

            c.pause();
            sim.awaitMembers(2, a, b);
            c.resume();
            sim.awaitMembers(3, a, b, c);
            assertAll(c.map("m"), 50);
        });
    }

    /**
     * Loss from the very first message, joins included: a lost join or probe is made up by the next
     * push-pull or probe period, and a member wrongly suspected refutes. Reads and {@code set}
     * are sent again after a lost message, so they get through, given time: a write whose backup
     * ack is lost waits half a call timeout. A {@code put} whose answer is lost reports an unknown
     * outcome instead, never a wrong previous value.
     */
    @Test
    void operationsGoThroughALossyNetwork() {
        Seeds.check(
                setup -> setup.latency(Duration.ofMillis(1), Duration.ofMillis(20))
                        .lossRate(0.02)
                        .nodes(node -> node.operationTimeout(Duration.ofMinutes(1))),
                sim -> {
                    List<SimNode> nodes = sim.startTogether(3);
                    sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
                    LegioMap<String, Integer> first = nodes.getFirst().map("m");
                    for (int i = 0; i < 50; i++) {
                        first.set("k" + i, i);
                    }
                    assertAll(nodes.getLast().map("m"), 50);
                    for (int i = 0; i < 50; i++) {
                        try {
                            assertEquals(i, first.put("k" + i, i + 1), "previous value of k" + i);
                        } catch (UnknownOutcomeException lost) {
                            // the put may or may not have been applied: either value is right
                        }
                        Integer now = first.get("k" + i);
                        assertTrue(now != null && (now == i || now == i + 1), "k" + i + " = " + now);
                    }
                });
    }

    private static void assertAll(Map<String, Integer> map, int count) {
        for (int i = 0; i < count; i++) {
            assertEquals(i, map.get("k" + i), "key k" + i);
        }
    }
}
