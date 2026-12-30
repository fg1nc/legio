package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ReplicatedMap;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Times to live of a map replicated on every member, on the simulated clock: the deadline is one
 * instant for all, and nothing brings an expired value back.
 */
class ReplicatedMapExpirySimulationTest {
    private static final Duration CONVERGE = Duration.ofSeconds(30);
    /** Longer than any marker without a permanent value below it is kept. */
    private static final Duration LONG_CUT = Duration.ofMinutes(15);

    private static Duration seconds(int n) {
        return Duration.ofSeconds(n);
    }

    @Test
    void everyMemberHidesTheEntryAtTheSameInstantFromItsOwnCopy() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            ReplicatedMap<String, Integer> onA = a.replicatedMap("m");
            ReplicatedMap<String, Integer> onB = b.replicatedMap("m");
            assertNull(onA.put("k", 1, seconds(10)));
            onA.put("other", 2);
            sim.await("b holds both", () -> onB.size() == 2, seconds(5));
            sim.partition(List.of(a), List.of(b)); // from here on, nothing can tell b
            sim.runFor(seconds(4));
            assertEquals(1, onA.get("k"));
            assertEquals(1, onB.get("k"));
            sim.runFor(seconds(6));
            for (var map : List.of(onA, onB)) {
                assertNull(map.get("k"));
                assertFalse(map.containsKey("k"));
                assertEquals(1, map.size());
                assertEquals(java.util.Map.of("other", 2), java.util.Map.copyOf(map));
            }
            assertNull(onA.put("k", 3), "an expired value is not a previous value");
        });
    }

    @Test
    void theDurationFollowsTheRulesOfThePartitionedMap() {
        Seeds.check(sim -> {
            ReplicatedMap<String, String> map = sim.start().replicatedMap("m");
            assertThrows(IllegalArgumentException.class, () -> map.put("k", "v", Duration.ofMillis(-1)));
            assertThrows(NullPointerException.class, () -> map.put("k", "v", null));
            assertTrue(map.isEmpty());

            map.put("zero", "v", seconds(1));
            map.put("zero", "v", Duration.ZERO);
            map.put("plain", "v", seconds(1));
            assertEquals("v", map.put("plain", "w"));
            map.put("entry", "v", seconds(1));
            map.entrySet().stream().filter(e -> e.getKey().equals("entry")).forEach(e -> e.setValue("w"));
            map.put("longest", "v", Duration.ofSeconds(Long.MAX_VALUE));
            map.put("again", "v", seconds(1));
            map.put("again", "v", Duration.ofMinutes(5));
            map.put("shortest", "v", Duration.ofNanos(1));
            map.putChecked("checked", "v", String.class, seconds(1));
            assertEquals("v", map.putChecked("checked", "w", String.class, seconds(2)));
            sim.runFor(Duration.ofMillis(1));
            assertFalse(map.containsKey("shortest"));
            sim.runFor(Duration.ofMillis(1500));
            assertEquals("w", map.get("checked"));
            sim.runFor(Duration.ofMillis(500));
            assertEquals(java.util.Set.of("zero", "plain", "entry", "longest", "again"), map.keySet());
            assertNull(map.removeChecked("checked", String.class));
        });
    }

    @Test
    void aMemberThatJoinsGetsWhatIsLeftOfTheLifetime() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            ReplicatedMap<String, Integer> onA = a.replicatedMap("m");
            onA.put("gone", 1, seconds(1));
            onA.put("short", 2, seconds(40));
            onA.put("kept", 3);
            sim.runFor(seconds(5));
            SimNode b = sim.start();
            ReplicatedMap<String, Integer> onB = b.replicatedMap("m");
            sim.await("b catches up", () -> onB.containsKey("kept") && onB.containsKey("short"), CONVERGE);
            assertNull(onB.get("gone"));
            sim.runFor(seconds(40));
            assertNull(onB.get("short"));
            assertEquals(java.util.Set.of("kept"), onB.keySet());
        });
    }

    @Test
    void nothingAnIsolatedMemberBringsBackIsVisibleAgain() {
        Seeds.check(b -> b.clockSkew(Duration.ofMillis(500)), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            var maps = List.of(
                    a.<String, String>replicatedMap("m"),
                    b.<String, String>replicatedMap("m"),
                    c.<String, String>replicatedMap("m"));
            maps.get(0).put("permanent", "old");
            maps.get(0).put("temporary", "old", Duration.ofMinutes(12));
            maps.get(0).put("same", "v", Duration.ofMinutes(1));
            sim.await("everyone holds them", () -> maps.stream().allMatch(m -> m.size() == 3), CONVERGE);

            sim.partition(List.of(c), List.of(a, b));
            sim.awaitMembers(2, a, b);
            maps.get(0).put("permanent", "new", seconds(5));
            maps.get(1).put("temporary", "new", seconds(5));
            sim.runFor(seconds(30));
            assertEquals("old", maps.get(2).get("permanent"), "c still holds the value replaced elsewhere");
            assertEquals("old", maps.get(2).get("temporary"));
            sim.runFor(LONG_CUT);

            sim.heal();
            sim.awaitMembers(3, a, b, c);
            sim.await("c drops its old values", () -> maps.get(2).isEmpty(), CONVERGE);
            for (int i = 0; i < 20; i++) {
                sim.runFor(seconds(1));
                assertTrue(maps.get(0).isEmpty() && maps.get(1).isEmpty(), "an old value came back");
            }
        });
    }

    @Test
    void aRewriteMadeAfterTheExpiryWinsOnBothSidesOfACut() {
        Seeds.check(b -> b.clockSkew(seconds(2)), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            ReplicatedMap<String, String> onA = a.replicatedMap("m");
            ReplicatedMap<String, String> onB = b.replicatedMap("m");
            onA.put("k", "v", seconds(20));
            onA.put("unseen", "warm-up");
            sim.await("b holds k", () -> onB.containsKey("k") && onB.containsKey("unseen"), CONVERGE);
            sim.partition(List.of(a), List.of(b));
            onA.put("unseen", "v", seconds(20));
            sim.runFor(seconds(25));
            assertNull(onA.get("k"));
            onB.put("k", "again");
            onB.put("unseen", "again");
            sim.runFor(seconds(10));
            sim.heal();
            sim.awaitMembers(2, a, b);
            sim.await(
                    "the rewrites everywhere",
                    () -> "again".equals(onA.get("k")) && "again".equals(onA.get("unseen")),
                    CONVERGE);
            sim.runFor(LONG_CUT);
            assertEquals(java.util.Map.of("k", "again", "unseen", "again"), java.util.Map.copyOf(onA));
            assertEquals(java.util.Map.copyOf(onA), java.util.Map.copyOf(onB));
        });
    }

    @Test
    void entriesExpireAndAreForgottenWithoutAnyExchange() {
        Seeds.check(b -> b.clockSkew(seconds(2)), sim -> {
            List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start());
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            var map = nodes.getFirst().<Integer, String>replicatedMap("m");
            for (int k = 0; k < 200; k++) map.put(k, "value-" + k, Duration.ofMillis(30_000 + 100 * k));
            sim.await(
                    "every member holds the map",
                    () -> nodes.stream().allMatch(n -> n.replicatedMap("m").size() == 200),
                    seconds(20));
            sim.runFor(seconds(6));
            long[] sent = {0};
            sim.network().observeRequests(bytes -> {
                if (ByteBuffer.wrap(bytes).getShort() == 58) sent[0] += bytes.length;
            });
            sim.runFor(LONG_CUT);
            assertTrue(nodes.stream().allMatch(n -> n.replicatedMap("m").isEmpty()));
            assertEquals(0, sent[0], "bytes of contents sent while entries only expired");
        });
    }
}
