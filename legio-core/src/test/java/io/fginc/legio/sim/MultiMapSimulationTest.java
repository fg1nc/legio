package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.MapInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioMultiMap;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.data.DataMessages.MapResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** A multimap keeps what its writers were told while members write together, join, leave and crash. */
class MultiMapSimulationTest {
    private static final int VALUES = 40;

    private static Simulation.Builder few(Simulation.Builder b) {
        return b.nodes(n -> n.partitionCount(7).backupCount(1).callTimeout(Duration.ofMillis(200)));
    }

    private static LegioMultiMap<String, String> orders(SimNode node) {
        return node.memberApi().multiMap("orders");
    }

    /** Runs a writer inside a member, as an application would. */
    private static CompletableFuture<Void> write(SimNode node, Runnable work) {
        var done = new CompletableFuture<Void>();
        node.run("writer", () -> {
            try {
                work.run();
                done.complete(null);
            } catch (Throwable e) {
                done.completeExceptionally(e);
            }
        });
        return done;
    }

    private static List<String> written(String writer) {
        return IntStream.range(0, VALUES).mapToObj(i -> writer + i).toList();
    }

    private static List<String> of(List<String> values, String writer) {
        return values.stream().filter(v -> v.startsWith(writer)).toList();
    }

    @Test
    void twoWritersOnOneKeyLoseNothing() {
        Seeds.check(b -> few(b).node("node-3", n -> n.liteMember(true)), sim -> {
            var a = sim.start();
            var b = sim.start();
            var lite = sim.start();
            sim.awaitMembers(3, a, b, lite);
            var first = new java.util.ArrayList<Boolean>();
            var writers = List.of(a, lite).stream()
                    .map(node -> write(node, () -> {
                        String name = node == a ? "a" : "l";
                        for (String value : written(name))
                            assertTrue(orders(node).add("k", value));
                        first.add(orders(node).add("k", "shared"));
                    }))
                    .toList();
            for (var writer : writers) sim.result(writer, Duration.ofMinutes(1));
            var values = orders(b).values("k");
            assertEquals(written("a"), of(values, "a"));
            assertEquals(written("l"), of(values, "l"));
            assertEquals(2 * VALUES + 1, values.size());
            assertEquals(2 * VALUES + 1, orders(b).count("k"));
            assertEquals(List.of(false, true), first.stream().sorted().toList(), "one writer added it, the other not");
        });
    }

    @Test
    void theLastValueRemovedLeavesNothing() {
        Seeds.check(MultiMapSimulationTest::few, sim -> {
            var a = sim.start();
            var b = sim.start();
            var c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            for (int i = 0; i < 14; i++) {
                assertTrue(orders(a).add("k" + i, "x"));
                assertTrue(orders(a).add("k" + i, "y"));
                assertTrue(orders(b).remove("k" + i, "x"));
                assertTrue(orders(c).remove("k" + i, "y"));
                assertFalse(orders(a).remove("k" + i, "y"));
            }
            var info = sim.result(a.clusterInfo(), Duration.ofSeconds(10));
            assertEquals(
                    0,
                    info.maps().stream().mapToLong(MapInfo::entries).sum(),
                    () -> "an empty key keeps an entry: " + info.maps());
            b.crash();
            sim.awaitMembers(2, a, c);
            for (int i = 0; i < 14; i++) {
                assertEquals(List.of(), orders(c).values("k" + i), "a backup brought a value back");
                assertEquals(0, orders(c).count("k" + i));
            }
        });
    }

    @Test
    void membersThatJoinAndLeaveKeepEveryValue() {
        Seeds.check(MultiMapSimulationTest::few, sim -> {
            var a = sim.start();
            var b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var writer = write(b, () -> addAll(b));
            var c = sim.start();
            var d = sim.start();
            sim.awaitMembers(4, a, b, c, d);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            a.shutdown();
            sim.result(writer, Duration.ofMinutes(2));
            sim.awaitMembers(3, b, c, d);
            assertEverythingOnce(c);
            assertEverythingOnce(d);
        });
    }

    @Test
    void aCrashedPrimaryLosesNoAcknowledgedValueAndRepeatsNone() {
        Seeds.check(MultiMapSimulationTest::few, sim -> {
            var a = sim.start();
            var b = sim.start();
            var c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var writer = write(b, () -> addAll(b));
            sim.await("a value of each key", () -> writer.isDone() || started(b), Duration.ofMinutes(1));
            a.crash();
            sim.result(writer, Duration.ofMinutes(2));
            sim.awaitMembers(2, b, c);
            assertEverythingOnce(b);
            assertEverythingOnce(c);
        });
    }

    private static boolean started(SimNode node) {
        return IntStream.range(0, 14).allMatch(k -> orders(node).count("k" + k) > 0);
    }

    /** Adds the values in order to each of 14 keys, so that every partition has some. Repeats a lost add. */
    private static void addAll(SimNode node) {
        for (String value : written("v")) {
            for (int k = 0; k < 14; k++) {
                try {
                    assertTrue(orders(node).add("k" + k, value));
                } catch (UnknownOutcomeException lost) {
                    orders(node).add("k" + k, value);
                }
            }
            node.sleep(Duration.ofMillis(20));
        }
    }

    private static void assertEverythingOnce(SimNode node) {
        for (int k = 0; k < 14; k++) assertEquals(written("v"), orders(node).values("k" + k));
    }

    @Test
    void aLostAnswerIsReportedAndTheCallCanBeRepeated() {
        Seeds.check(b -> few(b).node("node-3", n -> n.liteMember(true)), sim -> {
            var a = sim.start();
            var b = sim.start();
            var client = sim.start();
            sim.awaitMembers(3, a, b, client);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var orders = orders(client);
            var lost = new AtomicBoolean(true);
            sim.network()
                    .dropAnswers(bytes -> ByteBuffer.wrap(bytes).getShort() == MapResponse.TYPE.id()
                            && lost.compareAndSet(false, true));

            lost.set(false);
            assertThrows(UnknownOutcomeException.class, () -> orders.add("k", "x"));
            assertTrue(lost.get());
            assertFalse(orders.add("k", "x"), "the lost call had added it");
            assertTrue(orders.add("k", "y"));
            assertEquals(List.of("x", "y"), orders.values("k"));

            lost.set(false);
            assertEquals(List.of("x", "y"), orders.values("k"), "a read is asked again");
            assertTrue(lost.get());

            lost.set(false);
            assertThrows(UnknownOutcomeException.class, () -> orders.remove("k", "x"));
            assertFalse(orders.remove("k", "x"), "the lost call had removed it");
            assertEquals(List.of("y"), orders.values("k"));

            lost.set(false);
            assertThrows(UnknownOutcomeException.class, () -> orders.removeAll("k"));
            assertEquals(List.of(), orders.removeAll("k"));
            assertEquals(0, orders.count("k"));
        });
    }
}
