package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.Redundancy;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Time to live and max idle across a primary crash, over many seeds, with machine clocks up to
 * 500 ms apart: virtual time replaces the waits.
 */
class SimulatedExpiryTest {

    private static final int KEYS = 40;

    @Test
    void aSurvivorTrimsItsNewAndOldPartitionsEvenWithoutAnotherWrite() {
        try (var sim = Simulation.builder(4)
                .nodes(c -> c.partitionCount(16)
                        .backupCount(1)
                        .map("cache-*", MapConfig.builder().maxSize(320).build()))
                .build()) {
            SimNode a = sim.start(), b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<Integer, Integer> cache = a.map("cache-1");
            LegioMap<Integer, Integer> plain = a.map("plain");
            Map<Integer, Integer> entries = new HashMap<>();
            int[] filled = new int[16];
            // 21 entries per partition fit while the two members share the primaries.
            // After the crash the sole owner has room for 20 per partition.
            for (int k = 0; entries.size() < 16 * 21; k++) {
                int partition = cache.partitionOf(k);
                if (filled[partition] < 21) {
                    filled[partition]++;
                    entries.put(k, k);
                }
            }
            cache.putAll(entries);
            plain.putAll(entries);
            sim.runFor(Duration.ofSeconds(2));
            assertEquals(336, cache.size());
            assertEquals(0, cache.stats().evictions());
            b.crash();
            sim.awaitMembers(1, a);
            sim.runFor(Duration.ofSeconds(5));

            assertEquals(320, cache.size());
            assertEquals(16, cache.localStats().evictions());
            int[] left = new int[16];
            cache.forEach((key, value) -> {
                assertEquals(entries.get(key), value);
                left[cache.partitionOf(key)]++;
            });
            for (int n : left) assertEquals(20, n);
            assertEquals(entries, new HashMap<>(plain));
        }
    }

    @Test
    void theOtherOwnerDiscardsTheEntriesEvictedDuringTheSweep() {
        try (var sim = Simulation.builder(3)
                .nodes(c -> c.partitionCount(16)
                        .backupCount(1)
                        .antiEntropyInterval(Duration.ZERO)
                        .map("cache", MapConfig.builder().maxSize(320).build()))
                .build()) {
            SimNode a = sim.start(), b = sim.start(), c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<Integer, Integer> cache = a.map("cache");
            for (int k = 0; k < 2_000; k++) cache.set(k, k);
            assertTrue(cache.size() > 640);
            c.crash();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            sim.runFor(Duration.ofSeconds(5));

            var first = cache.localStats();
            var second = b.map("cache").localStats();
            assertTrue(first.entries() <= 320);
            assertTrue(second.entries() <= 320);
            assertEquals(first.entries(), second.backupEntries());
            assertEquals(second.entries(), first.backupEntries());
        }
    }

    /** The limits of each entry, changed or not after the write, are on the disk with it. */
    @Test
    void theLimitsOfEachEntrySurviveTheRestartOfTheWholeCluster() {
        Seeds.check(
                b -> b.nodes(c -> c.persistentMaps("sessions").persistenceSync(LegioConfig.PersistenceSync.ALWAYS)),
                sim -> {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    sim.awaitMembers(2, a, b);
                    SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                    LegioMap<Integer, Integer> map = a.map("sessions");
                    Duration hour = Duration.ofHours(1);
                    for (int i = 0; i < KEYS; i++) {
                        map.set(i, i, hour, Duration.ofSeconds(60));
                        map.set(100 + i, i, Duration.ofSeconds(120), hour);
                        map.set(200 + i, i, hour, Duration.ZERO);
                        map.set(300 + i, i, Duration.ofSeconds(5), Duration.ZERO);
                        assertTrue(map.setTtl(200 + i, Duration.ofSeconds(5)));
                        assertTrue(map.setTtl(300 + i, Duration.ZERO));
                    }
                    sim.runFor(Duration.ofSeconds(2));
                    for (SimNode node : List.of(a, b)) {
                        node.crash();
                        sim.powerLoss(node.host());
                    }
                    sim.runFor(Duration.ofSeconds(10));
                    SimNode a2 = sim.start(a.host());
                    SimNode b2 = sim.start(b.host());
                    sim.awaitMembers(2, a2, b2);
                    SimulatedClusterTest.awaitRedundancy(sim, a2, Redundancy.SAFE);
                    LegioMap<Integer, Integer> back = b2.map("sessions");
                    for (int i = 0; i < KEYS; i++) {
                        assertEquals(i, back.get(i), "idleness counted from the restart");
                        assertEquals(i, back.get(100 + i), "time to live not over");
                        assertNull(back.get(200 + i), "shortened, and over during the stop");
                        assertEquals(i, back.get(300 + i), "its lifetime was removed");
                    }
                    sim.runFor(Duration.ofSeconds(61));
                    for (int i = 0; i < KEYS; i++) assertNull(back.get(i), "idle for 61 s");
                    sim.runFor(Duration.ofSeconds(60));
                    for (int i = 0; i < KEYS; i++) assertNull(back.get(100 + i), "older than 120 s");
                    assertEquals(KEYS, back.size());
                });
    }

    @Test
    void expiryHoldsWhenABackupTakesOverFromACrashedPrimary() {
        Seeds.check(
                b -> b.clockSkew(Duration.ofMillis(500))
                        .nodes(c -> c.map(
                                        "ttl",
                                        MapConfig.builder()
                                                .timeToLive(Duration.ofSeconds(60))
                                                .build())
                                .map(
                                        "idle",
                                        MapConfig.builder()
                                                .maxIdle(Duration.ofSeconds(30))
                                                .build())),
                sim -> {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    sim.awaitMembers(2, a, b);
                    LegioMap<Integer, Integer> ttl = a.map("ttl");
                    LegioMap<Integer, Integer> idle = a.map("idle");
                    LegioMap<Integer, Integer> plain = a.map("plain");
                    long written = sim.scheduler().clock().millis();
                    for (int i = 0; i < KEYS; i++) {
                        ttl.put(i, i);
                        ttl.put(1000 + i, i, Duration.ofSeconds(5));
                        idle.put(i, i);
                        plain.set(i, i, Duration.ofHours(1), Duration.ofSeconds(30));
                        plain.set(1000 + i, i, Duration.ofHours(1), Duration.ZERO);
                        plain.set(2000 + i, i, Duration.ofSeconds(5), Duration.ZERO);
                        assertTrue(plain.setTtl(1000 + i, Duration.ofSeconds(5)));
                        assertTrue(plain.setTtl(2000 + i, Duration.ofSeconds(60)));
                    }
                    sim.runFor(Duration.ofSeconds(20));
                    for (int i = 0; i < KEYS; i++) {
                        assertEquals(i, idle.get(i)); // touched on its primary, a or b
                        assertEquals(i, plain.get(i));
                    }
                    a.crash();
                    sim.awaitMembers(1, b);
                    LegioMap<Integer, Integer> ttlOnB = b.map("ttl");
                    LegioMap<Integer, Integer> idleOnB = b.map("idle");
                    LegioMap<Integer, Integer> plainOnB = b.map("plain");
                    // 35 s after the writes: more than max idle (30 s) for the entries a served, whose reads
                    // b never saw, but b counts their idleness from its takeover, at least 20 s in.
                    sim.runFor(Duration.ofMillis(
                            written + 35_000 - sim.scheduler().clock().millis()));
                    for (int i = 0; i < KEYS; i++) {
                        assertNull(ttlOnB.get(1000 + i), "expired before the crash");
                        assertEquals(i, ttlOnB.get(i), "time to live not over");
                        assertEquals(i, idleOnB.get(i), "idleness counted from the takeover at the earliest");
                        assertEquals(i, plainOnB.get(i), "its own max idle");
                        assertNull(plainOnB.get(1000 + i), "shortened, expired before the crash");
                        assertEquals(i, plainOnB.get(2000 + i), "lengthened");
                    }
                    sim.runFor(Duration.ofSeconds(45));
                    assertEquals(0, ttlOnB.size());
                    assertEquals(0, idleOnB.size());
                    assertEquals(0, plainOnB.size());
                    sim.runFor(Duration.ofSeconds(3));
                    assertEquals(
                            0,
                            ttlOnB.localStats().entries() + ttlOnB.localStats().backupEntries());
                });
    }
}
