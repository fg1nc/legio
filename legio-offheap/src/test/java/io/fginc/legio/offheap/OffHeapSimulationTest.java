package io.fginc.legio.offheap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.sim.Seeds;
import io.fginc.legio.sim.SimNode;
import io.fginc.legio.sim.Simulation;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;

/**
 * A simulated cluster whose members keep their entries off-heap, over many seeds: writes, a crash,
 * time to live, eviction by maximum size, a member joining and one leaving, so that partitions move
 * in and out of the stores. The data must come out exactly as written, and the native memory of
 * every store must be given back once its member stops.
 */
class OffHeapSimulationTest {

    private static final int PARTITIONS = 16;
    private static final int MAX_SIZE = 160;

    @Test
    void entriesSurviveCrashesMigrationsExpiryAndEviction() {
        List<OffHeapPartitionStore> stores = new ArrayList<>();
        Seeds.check(
                b -> configure(b, n -> {
                    OffHeapPartitionStore store = new OffHeapPartitionStore(n, 64L << 20);
                    stores.add(store);
                    return store;
                }),
                sim -> {
                    stores.clear();
                    scenario(sim);
                    for (OffHeapPartitionStore store : stores) {
                        assertEquals(0, store.reservedBytes(), "memory given back: " + store);
                    }
                });
    }

    @Test
    void aRetryAfterEvictionReplaysTheEvictionBeforeTheAcceptedWrite() {
        Seeds.runOne(
                1,
                b -> b.nodes(c -> c.partitionCount(1)
                        .partitionStore(n -> new OffHeapPartitionStore(n, 1L << 20))
                        .map("capped", MapConfig.builder().maxSize(100).build())
                        .persistentMaps("capped")
                        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)),
                sim -> {
                    var node = sim.start();
                    var map = node.<Integer, byte[]>map("capped");
                    // Three dedicated chunks fit. The fourth put can only succeed after eviction.
                    for (int i = 0; i < 4; i++) {
                        map.put(i, new byte[290_000]);
                    }
                    var kept = Set.copyOf(map.keySet());
                    assertEquals(3, kept.size());
                    assertTrue(kept.contains(3));
                    node.crash();
                    sim.powerLoss(node.host());
                    var back = sim.start(node.host()).<Integer, byte[]>map("capped");
                    assertEquals(kept, back.keySet());
                    assertArrayEquals(new byte[290_000], back.get(3));
                });
    }

    @Test
    void aBackupCopyRefusedForLackOfRoomIsNotReplayedAtRestart() {
        int large = 2 << 20;
        Seeds.runOne(
                1,
                b -> b.nodes(c -> c.partitionCount(PARTITIONS)
                                .partitionStore(n -> new OffHeapPartitionStore(n, 8L << 20))
                                .persistentMaps("orders")
                                .persistenceSync(LegioConfig.PersistenceSync.ALWAYS))
                        .node("node-2", c -> c.partitionStore(n -> new OffHeapPartitionStore(n, 1L << 20))),
                sim -> {
                    var big = sim.start();
                    var small = sim.start();
                    assertEquals("node-2", small.host());
                    sim.awaitMembers(2, big, small);
                    awaitSafe(sim, big);
                    LegioMap<String, byte[]> orders = big.map("orders");
                    // A key the roomy member owns: its backup on the small member cannot hold it.
                    String key = null;
                    for (int i = 0; key == null; i++) {
                        if (orders.ownerOf("k" + i).orElseThrow().equals(big.member())) {
                            key = "k" + i;
                        }
                    }
                    orders.put(key, new byte[large]);
                    sim.runFor(Duration.ofSeconds(2));
                    small.crash();
                    // The refused copy must not be in the backup's journal: it would not fit at restart.
                    var back = sim.start("node-2");
                    sim.awaitMembers(2, big, back);
                    assertArrayEquals(
                            new byte[large], back.<String, byte[]>map("orders").get(key));
                    big.crash();
                    back.crash();
                });
    }

    /** Counter-proof: a store that drops removal markers brings removed entries back, and the scenario sees it. */
    @Test
    void theScenarioCatchesAStoreThatLosesRemovals() {
        AssertionError caught = assertThrows(
                AssertionError.class,
                () -> Seeds.runOne(
                        1,
                        b -> configure(b, n -> new DropsMarkers(new OffHeapPartitionStore(n))),
                        OffHeapSimulationTest::scenario));
        assertTrue(caught.getMessage().contains("removed"), caught.getMessage());
    }

    private static Simulation.Builder configure(Simulation.Builder builder, IntFunction<PartitionStore> stores) {
        return builder.nodes(c -> c.partitionCount(PARTITIONS)
                .partitionStore(stores)
                .map(
                        "ttl",
                        MapConfig.builder().timeToLive(Duration.ofSeconds(60)).build())
                .map("capped", MapConfig.builder().maxSize(MAX_SIZE).build()));
    }

    /** Ignores the removal markers written to it: a broken store. */
    private record DropsMarkers(OffHeapPartitionStore store) implements PartitionStore, AutoCloseable {
        @Override
        public Versioned get(int partition, String map, byte[] key) {
            return store.get(partition, map, key);
        }

        @Override
        public void put(int partition, String map, byte[] key, Versioned value) {
            if (!value.removed()) {
                store.put(partition, map, key, value);
            }
        }

        @Override
        public void forEach(int partition, Consumer<StoredEntry> action) {
            store.forEach(partition, action);
        }

        @Override
        public void forEach(int partition, String map, Consumer<StoredEntry> action) {
            store.forEach(partition, map, action);
        }

        @Override
        public void removeIf(int partition, Predicate<StoredEntry> filter) {
            store.removeIf(partition, filter);
        }

        @Override
        public void removeMap(int partition, String map) {
            store.removeMap(partition, map);
        }

        @Override
        public void clear(int partition) {
            store.clear(partition);
        }

        @Override
        public boolean isEmpty(int partition) {
            return store.isEmpty(partition);
        }

        @Override
        public void close() {
            store.close();
        }
    }

    private static void scenario(Simulation sim) {
        SplittableRandom random = new SplittableRandom(sim.seed());
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        awaitSafe(sim, a);

        Map<Integer, byte[]> model = new HashMap<>();
        LegioMap<Integer, byte[]> data = a.map("data");
        for (int i = 0; i < 300; i++) {
            byte[] value = new byte[random.nextInt(0, 3000)];
            random.nextBytes(value);
            data.put(i, value);
            model.put(i, value);
        }
        LegioMap<Integer, Integer> ttl = b.map("ttl");
        for (int i = 0; i < 50; i++) {
            ttl.put(i, i);
            ttl.put(1000 + i, i, Duration.ofSeconds(5));
        }
        LegioMap<Integer, Integer> capped = c.map("capped");
        for (int i = 0; i < 1000; i++) {
            capped.put(i, i);
        }

        for (SimNode member : List.of(a, b, c)) {
            long primaries = member.map("capped").localStats().entries();
            assertTrue(primaries <= MAX_SIZE, member + " holds " + primaries + " entries of capped as primary");
        }

        c.crash();
        sim.awaitMembers(2, a, b);
        awaitSafe(sim, a);
        sim.runFor(Duration.ofSeconds(10));

        SimNode d = sim.start();
        sim.awaitMembers(3, a, b, d);
        awaitSafe(sim, a);
        LegioMap<Integer, byte[]> onD = d.map("data");
        for (int i = 0; i < 300; i += 2) {
            if (random.nextInt(3) == 0) {
                onD.remove(i);
                model.remove(i);
            } else {
                byte[] value = new byte[random.nextInt(0, 20_000)];
                random.nextBytes(value);
                onD.put(i, value);
                model.put(i, value);
            }
        }

        a.shutdown();
        sim.awaitMembers(2, b, d);
        awaitSafe(sim, b);

        LegioMap<Integer, byte[]> onB = b.map("data");
        for (int i = 0; i < 300; i++) {
            byte[] expected = model.get(i);
            if (expected == null) {
                assertNull(onB.get(i), "removed " + i);
            } else {
                assertArrayEquals(expected, onB.get(i), "data " + i);
            }
        }
        LegioMap<Integer, Integer> ttlOnD = d.map("ttl");
        for (int i = 0; i < 50; i++) {
            assertEquals(i, ttlOnD.get(i));
            assertNull(ttlOnD.get(1000 + i), "expired");
        }
        // Eviction works on writes: members that took partitions over keep what they received.
        assertTrue(d.map("capped").size() <= 3L * MAX_SIZE);
        assertEquals(model.size(), onB.size());
        b.crash();
        d.crash();
    }

    private static void awaitSafe(Simulation sim, SimNode node) {
        ClusterInfo info = null;
        for (int attempt = 0; attempt < 150; attempt++) {
            info = sim.result(node.clusterInfo(), Duration.ofSeconds(10));
            if (info.redundancy() == Redundancy.SAFE) {
                return;
            }
            sim.runFor(Duration.ofMillis(200));
        }
        throw new AssertionError("Redundancy still not SAFE after 30 s of virtual time:\n" + info);
    }
}
