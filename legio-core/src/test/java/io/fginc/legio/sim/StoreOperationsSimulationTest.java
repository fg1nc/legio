package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.NearCacheConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.sim.SimulatedMapStoreTest.RecordingStore;
import io.fginc.legio.sim.WriteBehindSimulationTest.SlowStore;
import io.fginc.legio.spi.ConflictResolver;
import io.fginc.legio.spi.KeyProvider;
import io.fginc.legio.spi.MapStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * {@code evict}, {@code evictAll}, {@code putTransient}, {@code flush} and {@code loadAll(keys)} on simulated
 * nodes: what the external store receives and keeps, with writes still queued, a store that fails or takes its
 * time, and a primary that changes meanwhile.
 */
class StoreOperationsSimulationTest {

    private static final String QUEUE = "__legio.mapstore/m";

    private static MapConfig through(MapStore<?, ?> store) {
        return MapConfig.builder().store(MapStoreConfig.builder(store).build()).build();
    }

    private static MapConfig behind(MapStore<?, ?> store, Duration delay) {
        return MapConfig.builder()
                .store(MapStoreConfig.builder(store)
                        .writeDelay(delay)
                        .writeBatchSize(10)
                        .build())
                .build();
    }

    private static Simulation simulation(long seed, MapConfig map) {
        return Simulation.builder(seed).nodes(c -> c.map("m", map)).build();
    }

    private static SimNode[] cluster(Simulation sim, int count) {
        SimNode[] nodes = new SimNode[count];
        for (int i = 0; i < count; i++) nodes[i] = sim.start();
        sim.awaitMembers(count, nodes);
        SimulatedClusterTest.awaitRedundancy(sim, nodes[0], Redundancy.SAFE);
        return nodes;
    }

    private static Set<String> keys(String prefix, int count) {
        Set<String> keys = new HashSet<>();
        for (int i = 0; i < count; i++) keys.add(prefix + i);
        return keys;
    }

    // --- evict --------------------------------------------------------------------------------

    @Test
    void evictForgetsTheEntryEverywhereAndLeavesTheStoreAlone() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        try (var sim = simulation(1, through(store))) {
            SimNode[] nodes = cluster(sim, 3);
            LegioMap<String, Integer> map = nodes[0].map("m");
            List<EntryEvent<String, Integer>> events = new CopyOnWriteArrayList<>();
            nodes[1].<String, Integer>map("m").addEntryListener(events::add, true);
            for (int i = 0; i < 20; i++) map.put("k" + i, i);
            int loads = store.loads.get();
            for (int i = 0; i < 20; i++) assertTrue(map.evict("k" + i));
            assertFalse(map.evict("k1"), "already gone");
            assertFalse(map.evict("absent"));
            assertEquals(loads, store.loads.get(), "nothing is loaded to be evicted");
            for (SimNode node : nodes) {
                var stats = node.<String, Integer>map("m").localStats();
                assertEquals(0, stats.entries() + stats.backupEntries(), "no copy left on " + node);
            }
            assertEquals(20, map.stats().evictions());
            assertEquals(0, map.stats().removals());
            sim.runFor(Duration.ofSeconds(1));
            List<EntryEvent<String, Integer>> evicted = events.stream()
                    .filter(e -> e.type() == EntryEvent.Type.EVICTED)
                    .toList();
            assertEquals(20, evicted.size());
            assertTrue(evicted.stream().allMatch(e -> e.key().equals("k" + e.oldValue()) && e.newValue() == null));
            for (int i = 0; i < 20; i++) {
                assertEquals(List.of(i), store.history("k" + i), "stored once, never deleted");
                assertEquals(i, map.get("k" + i), "loaded again");
            }
        }
    }

    @Test
    void evictWithoutAStoreLosesTheValueForGood() {
        try (var sim = simulation(2, MapConfig.builder().build())) {
            SimNode[] nodes = cluster(sim, 2);
            LegioMap<String, Integer> map = nodes[0].map("m");
            map.put("k", 1);
            assertTrue(map.evict("k"));
            assertNull(map.get("k"));
            sim.runFor(Duration.ofMinutes(2)); // the repairs between copies bring nothing back
            assertNull(nodes[1].map("m").get("k"));
            assertNull(map.put("k", 2), "any later write wins");
            assertEquals(2, nodes[1].map("m").get("k"));
        }
    }

    @Test
    void evictNeverLosesAQueuedWrite() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        store.put("deleted", 7);
        try (var sim = simulation(3, behind(store, Duration.ofSeconds(5)))) {
            SimNode[] nodes = cluster(sim, 2);
            LegioMap<String, Integer> map = nodes[0].map("m");
            map.put("k", 1);
            map.remove("deleted");
            assertTrue(map.evict("k"));
            assertFalse(map.evict("deleted"));
            assertNull(store.row("k"));
            assertEquals(2, map.stats().pendingStoreWrites());
            assertEquals(1, map.get("k"), "the queued value, newer than the store");
            assertNull(map.get("deleted"), "removed, though the store still has it");
            assertTrue(map.evict("k"));
            sim.runFor(Duration.ofSeconds(10));
            assertEquals(List.of(1), store.history("k"), "stored on time, and not deleted");
            assertNull(store.row("deleted"));
        }
    }

    @Test
    void evictAllGivesOneEventPerEntryAndKeepsTheQueuedWrites() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        try (var sim = simulation(4, behind(store, Duration.ofSeconds(30)))) {
            SimNode[] nodes = cluster(sim, 3);
            LegioMap<String, Integer> map = nodes[0].map("m");
            List<EntryEvent<String, Integer>> events = new CopyOnWriteArrayList<>();
            map.addEntryListener(events::add, false);
            for (int i = 0; i < 500; i++) map.set("k" + i, i);
            nodes[2].map("m").evictAll();
            for (SimNode node : nodes) {
                var stats = node.<String, Integer>map("m").localStats();
                assertEquals(0, stats.entries() + stats.backupEntries());
            }
            assertEquals(500, map.stats().evictions());
            sim.runFor(Duration.ofSeconds(1));
            assertEquals(
                    500,
                    events.stream()
                            .filter(e -> e.type() == EntryEvent.Type.EVICTED)
                            .map(EntryEvent::key)
                            .distinct()
                            .count());
            assertEquals(1_000, events.size(), "one addition and one eviction each");
            sim.runFor(Duration.ofSeconds(60));
            for (int i = 0; i < 500; i++) assertEquals(List.of(i), store.history("k" + i));
            nodes[1].map("m").evictAll(); // nothing in memory
            assertEquals(500, map.stats().evictions());
        }
    }

    /** The entry evicted from a persistent map is not in the journal either. */
    @Test
    void anEvictedEntryOfAPersistentMapStaysOutAfterARestart() {
        try (var sim = Simulation.builder(5)
                .nodes(c -> c.persistentMaps("m").persistenceSync(LegioConfig.PersistenceSync.ALWAYS))
                .build()) {
            SimNode[] nodes = cluster(sim, 2);
            LegioMap<String, Integer> map = nodes[0].map("m");
            for (int i = 0; i < 20; i++) map.put("k" + i, i);
            for (int i = 0; i < 10; i++) assertTrue(map.evict("k" + i));
            map.putTransient("kept", 5);
            for (SimNode node : nodes) {
                node.crash();
                sim.powerLoss(node.host());
            }
            SimNode[] back = {sim.start(nodes[0].host()), sim.start(nodes[1].host())};
            sim.awaitMembers(2, back);
            LegioMap<String, Integer> again = back[1].map("m");
            for (int i = 0; i < 20; i++) assertEquals(i < 10 ? null : (Integer) i, again.get("k" + i), "k" + i);
            assertEquals(5, again.get("kept"));
        }
    }

    // --- putTransient --------------------------------------------------------------------------

    @Test
    void aTransientValueStaysInMemoryInWriteThrough() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        store.put("k", 1);
        try (var sim = simulation(6, through(store))) {
            SimNode[] nodes = cluster(sim, 3);
            transientStaysInMemory(sim, store, nodes);
            LegioMap<String, Integer> map = nodes[0].map("m");
            store.failing = 1;
            map.putTransient("down", 3);
            assertEquals(3, map.get("down"), "written while the store is down");
        }
    }

    @Test
    void aTransientValueStaysInMemoryInWriteBehind() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        store.put("k", 1);
        try (var sim = simulation(7, behind(store, Duration.ofMillis(200)))) {
            transientStaysInMemory(sim, store, cluster(sim, 3));
        }
    }

    private static void transientStaysInMemory(
            Simulation sim, RecordingStore<String, Integer> store, SimNode... nodes) {
        LegioMap<String, Integer> map = nodes[0].map("m");
        List<EntryEvent<String, Integer>> events = new CopyOnWriteArrayList<>();
        map.addEntryListener(events::add, true);
        map.putTransient("k", 2);
        assertEquals(0, store.loads.get(), "the previous value is not looked for");
        assertEquals(2, nodes[1].map("m").get("k"));
        map.putTransient("new", 9, Duration.ofSeconds(5));
        assertTrue(map.setTtl("k", Duration.ofMinutes(5)));
        SimNode primary = List.of(nodes).stream()
                .filter(n -> n.member().equals(map.ownerOf("k").orElseThrow()))
                .findFirst()
                .orElseThrow();
        SimNode other = primary == nodes[2] ? nodes[1] : nodes[2];
        LegioMap<String, Integer> survivor = other.map("m");
        primary.crash();
        sim.runFor(Duration.ofSeconds(20));
        assertEquals(2, survivor.get("k"), "on the backup too");
        assertNull(survivor.get("new"), "expired, and not in the store");
        assertEquals(List.of(), store.history("k"));
        assertEquals(List.of(), store.history("new"));
        if (primary != nodes[0]) {
            assertEquals("ADDED k null 2", text(events.getFirst()));
        }
        assertTrue(survivor.evict("k"));
        assertEquals(1, survivor.get("k"), "the store's value again");

        survivor.putTransient("k", 5);
        survivor.executeOnKey("k", e -> {
            e.setValue(e.value() + 1);
            return null;
        });
        sim.runFor(Duration.ofSeconds(2));
        assertEquals(List.of(6), store.history("k"), "an ordinary write computed from it is stored");
        survivor.putTransient("k", 7);
        survivor.remove("k");
        sim.runFor(Duration.ofSeconds(2));
        assertNull(store.row("k"), "a removal is stored");
    }

    private static String text(EntryEvent<String, Integer> e) {
        return e.type() + " " + e.key() + " " + e.oldValue() + " " + e.newValue();
    }

    @Test
    void aTransientValueDoesNotCancelTheQueuedWriteBeforeIt() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        try (var sim = simulation(8, behind(store, Duration.ofSeconds(3)))) {
            LegioMap<String, Integer> map = cluster(sim, 2)[0].map("m");
            map.put("k", 1);
            map.putTransient("k", 2);
            assertEquals(2, map.get("k"));
            assertTrue(map.evict("k"));
            assertEquals(1, map.get("k"), "the queued value");
            map.putTransient("k", 3);
            sim.runFor(Duration.ofSeconds(10));
            assertEquals(List.of(1), store.history("k"));
            assertEquals(3, map.get("k"));
        }
    }

    /**
     * A batch of a former primary lands long after the partition moved, over entries that the new primary then
     * evicted, let expire, replaced in memory only, or removed. Only the removal reaches the store.
     */
    @Test
    void aLateBatchOfAFormerPrimaryStoresNeitherATransientValueNorAnEviction() {
        for (long seed = 9; seed <= 12; seed++) lateBatch(seed);
    }

    private static void lateBatch(long seed) {
        SlowStore store = new SlowStore();
        MapConfig config = MapConfig.builder()
                .store(MapStoreConfig.builder(store)
                        .writeDelay(Duration.ofMillis(200))
                        .writeBatchSize(1_000)
                        .build())
                .build();
        try (var sim = simulation(seed, config)) {
            store.waits = sim.scheduler().group("store");
            SimNode a = sim.start();
            LegioMap<String, Integer> first = a.map("m");
            store.latency = Duration.ofSeconds(40);
            store.slowOnly.set(1);
            int count = 120;
            for (int i = 0; i < count; i++) first.set("k" + i, 1);
            sim.await("a batch inside the store", () -> store.inFlight.get() > 0, Duration.ofSeconds(5));
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, Integer> map = b.map("m");
            List<String> moved = new ArrayList<>();
            sim.await(
                    "b is primary of some keys",
                    () -> {
                        moved.clear();
                        for (int i = 0; i < count; i++) {
                            if (first.ownerOf("k" + i)
                                    .filter(b.member()::equals)
                                    .isPresent()) moved.add("k" + i);
                        }
                        return moved.size() > 20;
                    },
                    Duration.ofSeconds(30));
            sim.runFor(Duration.ofSeconds(2)); // b stored what it inherited
            assertEquals(1, store.inFlight.get(), "the batch of a is still in flight");
            for (int i = 0; i < moved.size(); i++) {
                switch (i % 4) {
                    case 0 -> map.putTransient(moved.get(i), 2);
                    case 1 -> assertTrue(map.evict(moved.get(i)));
                    case 2 -> map.setTtl(moved.get(i), Duration.ofSeconds(1));
                    default -> map.remove(moved.get(i));
                }
            }
            sim.runFor(Duration.ofSeconds(90));
            assertEquals(0, store.inFlight.get());
            for (int i = 0; i < moved.size(); i++) {
                assertEquals(
                        i % 4 == 3 ? null : (Integer) 1,
                        store.rows.get(moved.get(i)),
                        "seed " + seed + ", case " + i % 4 + ", " + moved.get(i));
            }
        }
    }

    /** Two sides of a cut keep a value in memory only: so is the merge of the two. */
    @Test
    void aMergeOfTransientValuesStaysOutOfTheStore() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        Set<String> writers = java.util.concurrent.ConcurrentHashMap.newKeySet();
        MapConfig config = MapConfig.builder()
                .conflictResolver(
                        (Object key,
                                ConflictResolver.Version<Integer> older,
                                ConflictResolver.Version<Integer> newer) -> {
                            writers.add(older.writer());
                            writers.add(newer.writer());
                            return older.value() | newer.value();
                        })
                .store(MapStoreConfig.builder(store)
                        .writeDelay(Duration.ofSeconds(1))
                        .build())
                .build();
        try (var sim = simulation(33, config)) {
            SimNode[] nodes = cluster(sim, 2);
            sim.partition(List.of(nodes[0]), List.of(nodes[1]));
            sim.awaitMembers(1, nodes[0]);
            sim.awaitMembers(1, nodes[1]);
            nodes[0].<String, Integer>map("m").putTransient("k", 1);
            nodes[1].<String, Integer>map("m").putTransient("k", 2);
            nodes[0].<String, Integer>map("m").set("stored", 1);
            nodes[1].<String, Integer>map("m").set("stored", 2);
            sim.heal();
            sim.awaitMembers(2, nodes);
            for (SimNode node : nodes) {
                LegioMap<String, Integer> map = node.map("m");
                sim.await("merged", () -> map.get("k") == 3 && map.get("stored") == 3, Duration.ofMinutes(1));
            }
            sim.runFor(Duration.ofSeconds(30));
            assertEquals(List.of(), store.history("k"));
            assertEquals(3, store.row("stored"));
            assertEquals(Set.of(nodes[0].member().uuid(), nodes[1].member().uuid()), writers);
        }
    }

    // --- flush ---------------------------------------------------------------------------------

    @Test
    void flushStoresEveryAcknowledgedWriteWhateverTheDelay() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        store.put("old", 1);
        try (var sim = simulation(13, behind(store, Duration.ofHours(1)))) {
            SimNode[] nodes = cluster(sim, 3);
            for (int i = 0; i < 300; i++) nodes[i % 3].map("m").set("k" + i, i);
            nodes[1].map("m").remove("old");
            nodes[2].map("m").set("twice", 1);
            nodes[2].map("m").set("twice", 2);
            assertEquals(0, store.batchSizes.size());
            nodes[0].map("m").flush();
            for (int i = 0; i < 300; i++) assertEquals(i, store.row("k" + i));
            assertNull(store.row("old"));
            assertEquals(List.of(2), store.history("twice"));
            assertEquals(0, nodes[0].map("m").stats().pendingStoreWrites());
            assertTrue(store.batchSizes.stream().allMatch(n -> n <= 10), "in batches of the size configured");
            int batches = store.batchSizes.size();
            nodes[1].map("m").flush();
            assertEquals(batches, store.batchSizes.size(), "nothing left to store");
        }
    }

    @Test
    void flushHasNothingToDoWithoutAQueue() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        try (var sim =
                Simulation.builder(14).nodes(c -> c.map("m", through(store))).build()) {
            SimNode[] nodes = cluster(sim, 2);
            nodes[0].map("m").put("k", 1);
            nodes[0].map("m").flush();
            nodes[0].map("without a store").put("k", 1);
            nodes[0].map("without a store").flush();
            assertEquals(List.of(1), store.history("k"));
        }
    }

    @Test
    void aFlushThatTheStoreRefusesSaysSoAndKeepsTheWrites() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        try (var sim = simulation(15, behind(store, Duration.ofHours(1)))) {
            SimNode[] nodes = cluster(sim, 2);
            LegioMap<String, Integer> map = nodes[0].map("m");
            for (int i = 0; i < 40; i++) map.set("k" + i, i);
            store.failing = 1;
            LegioException refused = assertThrows(LegioException.class, map::flush);
            assertTrue(refused.getMessage().contains("database down"), refused.getMessage());
            assertTrue(refused.getMessage().contains("write(s) still queued"), refused.getMessage());
            assertEquals(40, map.stats().pendingStoreWrites(), "nothing lost");
            store.failing = 0;
            nodes[1].map("m").flush();
            for (int i = 0; i < 40; i++) assertEquals(i, store.row("k" + i));
        }
    }

    /** Longer than callTimeout, for one batch and for all of them: the caller waits as long as it goes on. */
    @Test
    void flushWaitsForAStoreThatTakesItsTime() {
        SlowStore store = new SlowStore();
        try (var sim = simulation(16, behind(store, Duration.ofHours(1)))) {
            store.waits = sim.scheduler().group("store");
            SimNode[] nodes = cluster(sim, 2);
            for (int i = 0; i < 200; i++) nodes[0].map("m").set("k" + i, i);
            store.latency = Duration.ofSeconds(8);
            nodes[1].map("m").flush();
            assertEquals(200, store.rows.size());
        }
    }

    /** The store accepts nothing and does not answer: the caller is told, and the writes stay queued. */
    @Test
    void flushGivesUpOnAStoreThatDoesNotAnswer() {
        SlowStore store = new SlowStore();
        try (var sim = Simulation.builder(17)
                .nodes(c -> c.map("m", behind(store, Duration.ofHours(1))))
                .node("node-3", c -> c.liteMember(true))
                .build()) {
            store.waits = sim.scheduler().group("store");
            SimNode[] nodes = {sim.start(), sim.start(), sim.start()};
            sim.awaitMembers(3, nodes);
            SimulatedClusterTest.awaitRedundancy(sim, nodes[0], Redundancy.SAFE);
            for (int i = 0; i < 50; i++) nodes[0].map("m").set("k" + i, i);
            store.latency = Duration.ofMinutes(50);
            Duration start = sim.scheduler().elapsed();
            LegioException stuck = assertThrows(LegioException.class, nodes[2].map("m")::flush);
            assertTrue(stuck.getMessage().contains("not confirmed"), stuck.getMessage());
            assertTrue(
                    sim.scheduler().elapsed().minus(start).compareTo(Duration.ofMinutes(5)) < 0,
                    "not as long as the store");
            assertEquals(50, nodes[0].map("m").stats().pendingStoreWrites());
        }
    }

    /** A key written again and again does not keep the flush from ending. */
    @Test
    void flushEndsWhileWritesGoOn() {
        SlowStore store = new SlowStore();
        try (var sim = simulation(18, behind(store, Duration.ofHours(1)))) {
            store.waits = sim.scheduler().group("store");
            SimNode[] nodes = cluster(sim, 2);
            LegioMap<String, Integer> map = nodes[0].map("m");
            for (int i = 0; i < 100; i++) map.set("k" + i, i);
            map.set("hot", 0);
            store.latency = Duration.ofMillis(200);
            AtomicBoolean stop = new AtomicBoolean();
            AtomicInteger written = new AtomicInteger();
            nodes[0].run("writer", () -> {
                while (!stop.get()) {
                    map.set("hot", written.incrementAndGet());
                    map.set("other" + written.get(), 1);
                    nodes[0].sleep(Duration.ofMillis(5));
                }
            });
            nodes[1].map("m").flush();
            stop.set(true);
            assertTrue(written.get() > 10, "writes went on during the flush");
            for (int i = 0; i < 100; i++) assertEquals(i, store.rows.get("k" + i));
            assertTrue(store.rows.containsKey("hot"));
        }
    }

    /**
     * Random writes, a store that fails three calls in ten, and a member that crashes. Each time {@code flush}
     * returns, the store has the last acknowledged value of every key, or a later one.
     */
    @Test
    void whatFlushConfirmsIsInTheStoreThroughFailuresAndACrash() {
        AtomicReference<RecordingStore<String, Integer>> seeded = new AtomicReference<>();
        AtomicInteger confirmed = new AtomicInteger();
        Seeds.check(
                b -> {
                    RecordingStore<String, Integer> store = new RecordingStore<>();
                    store.failing = 0.3;
                    seeded.set(store);
                    return b.nodes(c -> c.map("m", behind(store, Duration.ofSeconds(20))));
                },
                sim -> flushThroughACrash(sim, seeded.get(), confirmed));
        assertTrue(confirmed.get() > 0, "some flushes were confirmed");
    }

    private static void flushThroughACrash(
            Simulation sim, RecordingStore<String, Integer> store, AtomicInteger confirmed) {
        SimNode[] nodes = cluster(sim, 4);
        LegioMap<String, Integer> map = nodes[0].map("m");
        Map<String, Integer> acknowledged = new HashMap<>();
        AtomicBoolean done = new AtomicBoolean();
        List<String> wrong = new CopyOnWriteArrayList<>();
        nodes[0].run("client", () -> {
            try {
                for (int i = 1; i <= 120; i++) {
                    String key = "k" + i % 30;
                    try {
                        map.set(key, i);
                        acknowledged.put(key, i);
                        if (i % 7 == 0) map.evict(key);
                    } catch (LegioException unknown) {
                        // the value may be there: a later one than the last acknowledged
                    }
                    if (i % 15 != 0) continue;
                    try {
                        map.flush();
                    } catch (LegioException refused) {
                        continue;
                    }
                    confirmed.incrementAndGet();
                    acknowledged.forEach((k, value) -> {
                        Integer row = store.row(k);
                        if (row == null || row < value) wrong.add(k + " is " + row + ", acknowledged " + value);
                    });
                }
            } finally {
                done.set(true);
            }
        });
        sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 400)));
        nodes[3].crash();
        sim.await("client done", done::get, Duration.ofMinutes(20));
        assertEquals(List.of(), wrong);
        LegioMap<String, Integer> queue = nodes[0].map(QUEUE);
        sim.await("queues drained", queue::isEmpty, Duration.ofMinutes(20));
        acknowledged.forEach((k, value) -> assertTrue(store.row(k) >= value, k));
    }

    /** The primary stops in the middle of the flush, inside the store: the next one holds the same queue. */
    @Test
    void flushGoesOnWithTheNextPrimary() {
        for (long seed = 19; seed <= 23; seed++) {
            SlowStore store = new SlowStore();
            try (var sim = simulation(seed, behind(store, Duration.ofHours(1)))) {
                store.waits = sim.scheduler().group("store");
                SimNode[] nodes = cluster(sim, 3);
                LegioMap<String, Integer> map = nodes[0].map("m");
                for (int i = 0; i < 300; i++) map.set("k" + i, i);
                store.latency = Duration.ofMillis(500);
                AtomicReference<Object> outcome = new AtomicReference<>();
                nodes[0].run("flush", () -> {
                    try {
                        map.flush();
                        Map<String, Integer> rows;
                        synchronized (store.rows) {
                            rows = new HashMap<>(store.rows);
                        }
                        outcome.set(rows.size());
                    } catch (LegioException e) {
                        outcome.set(e);
                    }
                });
                sim.await("inside the store", () -> store.inFlight.get() > 0, Duration.ofSeconds(5));
                sim.runFor(Duration.ofMillis(700));
                nodes[2].crash();
                sim.await("flush done", () -> outcome.get() != null, Duration.ofMinutes(5));
                assertEquals(300, outcome.get(), "seed " + seed);
            }
        }
    }

    /** The smaller side of a cut cannot tell what the other side acknowledged. */
    @Test
    void flushIsNotConfirmedWithoutTheMembersTheMapNeeds() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        MapConfig config = MapConfig.builder()
                .store(MapStoreConfig.builder(store)
                        .writeDelay(Duration.ofHours(1))
                        .build())
                .minClusterSize(2)
                .build();
        try (var sim = simulation(24, config)) {
            SimNode[] nodes = cluster(sim, 3);
            for (int i = 0; i < 30; i++) nodes[0].map("m").set("k" + i, i);
            sim.partition(List.of(nodes[2]), List.of(nodes[0], nodes[1]));
            sim.await("cut away", () -> nodes[2].members().size() == 1, Duration.ofMinutes(2));
            LegioException alone = assertThrows(LegioException.class, nodes[2].map("m")::flush);
            assertTrue(alone.getMessage().contains("not confirmed"), alone.getMessage());
            assertEquals(0, store.batchSizes.size());
            nodes[0].map("m").flush();
            for (int i = 0; i < 30; i++) assertEquals(i, store.row("k" + i));
        }
    }

    // --- loadAll(keys) --------------------------------------------------------------------------

    @Test
    void loadAllLoadsTheKeysAskedAndReplacesOnlyWhenTold() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        try (var sim = simulation(25, through(store))) {
            SimNode[] nodes = cluster(sim, 3);
            LegioMap<String, Integer> map = nodes[0].map("m");
            for (int i = 0; i < 50; i++) store.put("k" + i, i);
            for (int i = 0; i < 25; i++) assertEquals(i, map.get("k" + i));
            map.putTransient("only here", 5);
            for (int i = 0; i < 50; i += 2) store.put("k" + i, 100 + i); // changed behind the map's back
            List<String> events = new CopyOnWriteArrayList<>();
            map.addEntryListener(e -> events.add(text(e)), true);
            Set<String> asked = keys("k", 50);
            asked.add("nowhere");
            asked.add("only here");

            assertEquals(51, nodes[1].<String, Integer>map("m").loadAll(asked, false));
            for (int i = 0; i < 50; i++) {
                assertEquals(i < 25 || i % 2 == 1 ? i : 100 + i, map.get("k" + i), "k" + i + ", absent keys only");
            }
            sim.runFor(Duration.ofSeconds(1));
            assertEquals(List.of(), events, "a load is no change");

            assertEquals(51, map.loadAll(asked, true));
            for (int i = 0; i < 50; i++) assertEquals(i % 2 == 1 ? i : 100 + i, map.get("k" + i));
            assertEquals(5, map.get("only here"), "absent from the store: left as it is");
            assertNull(map.get("nowhere"));
            sim.runFor(Duration.ofSeconds(1));
            Set<String> expected = new HashSet<>();
            for (int i = 0; i < 25; i += 2) expected.add("UPDATED k" + i + " " + i + " " + (100 + i));
            assertEquals(expected, Set.copyOf(events), "only the values that differ");
            assertTrue(store.history.isEmpty(), "nothing is written back");
            assertEquals(0, map.loadAll(Set.of(), true));
        }
    }

    @Test
    void loadAllNeverReplacesAValueNewerThanTheStore() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        try (var sim = simulation(26, behind(store, Duration.ofSeconds(30)))) {
            SimNode[] nodes = cluster(sim, 2);
            LegioMap<String, Integer> map = nodes[0].map("m");
            for (String key : List.of("queued", "removed", "transient", "over queued")) store.put(key, 1);
            map.set("queued", 2);
            map.remove("removed");
            map.putTransient("transient", 3);
            map.set("over queued", 4);
            map.putTransient("over queued", 5);
            assertEquals(3, map.loadAll(Set.of("queued", "removed", "transient", "over queued"), true));
            assertEquals(2, map.get("queued"));
            assertNull(map.get("removed"));
            assertEquals(1, map.get("transient"), "read again from the store");
            assertEquals(4, map.get("over queued"), "the queued write is what the store will hold");
            sim.runFor(Duration.ofMinutes(2));
            assertEquals(2, store.row("queued"));
            assertNull(store.row("removed"));
            assertEquals(List.of(), store.history("transient"));
            assertEquals(List.of(4), store.history("over queued"));
        }
    }

    /** A write that comes while the store is read, even one stored and off its queue since, is newer. */
    @Test
    void aWriteDuringTheLoadIsKept() {
        for (boolean writeBehind : List.of(true, false)) {
            RecordingStore<String, Integer> rows = new RecordingStore<>();
            AtomicReference<SimScheduler.Group> waits = new AtomicReference<>();
            AtomicInteger slow = new AtomicInteger(1);
            AtomicInteger reading = new AtomicInteger();
            MapStore<String, Integer> store = new MapStore<>() {
                @Override
                public Integer load(String key) throws Exception {
                    return rows.load(key);
                }

                @Override
                public Map<String, Integer> loadAll(java.util.Collection<String> keys) throws Exception {
                    Map<String, Integer> found = new LinkedHashMap<>(rows.loadAll(keys));
                    if (slow.getAndDecrement() > 0) {
                        reading.incrementAndGet();
                        waits.get().sleep(Duration.ofSeconds(1)); // read, not answered yet
                    }
                    return found;
                }

                @Override
                public void store(String key, Integer value) throws Exception {
                    rows.store(key, value);
                }

                @Override
                public void delete(String key) throws Exception {
                    rows.delete(key);
                }
            };
            try (var sim = simulation(27, writeBehind ? behind(store, Duration.ofMillis(100)) : through(store))) {
                waits.set(sim.scheduler().group("store"));
                SimNode[] nodes = cluster(sim, 2);
                LegioMap<String, Integer> map = nodes[0].map("m");
                rows.put("k", 1);
                assertEquals(1, map.get("k"));
                AtomicBoolean loaded = new AtomicBoolean();
                nodes[1].run("load", () -> {
                    nodes[1].<String, Integer>map("m").loadAll(Set.of("k"), true);
                    loaded.set(true);
                });
                sim.await("reading the store", () -> reading.get() > 0, Duration.ofSeconds(5));
                map.set("k", 2);
                sim.runFor(Duration.ofMillis(500));
                assertEquals(2, rows.row("k"), "stored while the old value travels");
                assertFalse(loaded.get());
                sim.await("loaded", loaded::get, Duration.ofSeconds(10));
                assertEquals(2, map.get("k"), writeBehind ? "write-behind" : "write-through");
            }
        }
    }

    @Test
    void loadAllSaysWhenItCannotLoad() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        try (var sim = simulation(28, through(store))) {
            LegioMap<String, Integer> map = cluster(sim, 2)[0].map("m");
            store.failing = 1;
            assertThrows(LegioException.class, () -> map.loadAll(Set.of("a", "b"), true));
        }
        try (var sim = simulation(29, MapConfig.builder().build())) {
            LegioMap<String, Integer> map = cluster(sim, 2)[0].map("m");
            map.put("a", 1);
            LegioException none = assertThrows(LegioException.class, () -> map.loadAll(Set.of("a"), false));
            assertTrue(none.getMessage().contains("no MapLoader"), none.getMessage());
            assertEquals(1, map.get("a"));
        }
    }

    // --- near caches, encryption ----------------------------------------------------------------

    @Test
    void nearCachesForgetWhatTheseOperationsChange() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        MapConfig config = MapConfig.builder()
                .store(MapStoreConfig.builder(store).build())
                .nearCache(NearCacheConfig.builder().timeToLive(Duration.ZERO).build())
                .build();
        try (var sim = simulation(30, config)) {
            SimNode[] nodes = cluster(sim, 3);
            LegioMap<String, Integer> reader = nodes[0].map("m");
            LegioMap<String, Integer> other = nodes[1].map("m");
            store.put("k", 1);
            assertEquals(1, reader.get("k"));
            assertEquals(1, reader.get("k"));
            assertTrue(reader.nearCacheStats().hits() > 0);

            other.putTransient("k", 2);
            sim.await("transient", () -> reader.get("k") == 2, Duration.ofSeconds(5));
            assertTrue(other.evict("k"));
            sim.await("evict", () -> reader.get("k") == 1, Duration.ofSeconds(5));
            store.put("k", 3);
            assertEquals(1, reader.get("k"));
            assertEquals(1, other.loadAll(Set.of("k"), true));
            sim.await("loadAll", () -> reader.get("k") == 3, Duration.ofSeconds(5));
            store.put("k", 4);
            other.evictAll();
            sim.await("evictAll", () -> reader.get("k") == 4, Duration.ofSeconds(5));

            store.put("k", 5);
            assertTrue(reader.evict("k"));
            assertEquals(5, reader.get("k"), "its own copy goes at once");
            store.put("k", 6);
            assertEquals(1, reader.loadAll(Set.of("k"), true));
            assertEquals(6, reader.get("k"));
        }
    }

    @Test
    void anEncryptedMapKeepsTheStoredFormOfItsKeys() {
        RecordingStore<byte[], byte[]> store = new RecordingStore<>();
        KeyProvider keys = KeyProvider.builder()
                .key("k1", new byte[KeyProvider.KEY_BYTES])
                .current("k1")
                .hmacKey(new byte[KeyProvider.KEY_BYTES])
                .build();
        MapConfig config = MapConfig.builder()
                .encrypted(true)
                .store(MapStoreConfig.builder(store)
                        .writeDelay(Duration.ofHours(1))
                        .build())
                .build();
        try (var sim = Simulation.builder(31)
                .nodes(c -> c.keyProvider(keys).map("m", config))
                .build()) {
            SimNode[] nodes = cluster(sim, 2);
            LegioMap<String, Integer> map = nodes[0].map("m");
            map.put("k", 1);
            map.putTransient("k", 2);
            map.putTransientChecked("k", 3, Integer.class);
            assertEquals(3, map.get("k"));
            assertTrue(map.evict("k"));
            assertEquals(1, map.get("k"));
            map.flush();
            assertEquals(1, store.rows.size());
            map.evictAll();
            assertEquals(1, map.loadAll(Set.of("k", "absent"), false));
            assertEquals(1, map.loadAll(Set.of("k"), true));
            assertEquals(1, map.get("k"));
        }
    }

    @Test
    void aCheckedTransientWriteRefusesAnotherType() {
        RecordingStore<String, Object> store = new RecordingStore<>();
        store.put("k", 7L);
        try (var sim = simulation(32, through(store))) {
            LegioMap<String, Object> map = cluster(sim, 2)[0].map("m");
            assertEquals(7L, map.get("k"));
            @SuppressWarnings({"unchecked", "rawtypes"})
            LegioMap<String, String> texts = (LegioMap) map;
            assertThrows(ClassCastException.class, () -> texts.putTransientChecked("k", "text", String.class));
            assertEquals(7L, map.get("k"));
            map.evict("k");
            int loads = store.loads.get();
            texts.putTransientChecked("k", "text", String.class);
            assertEquals(loads, store.loads.get(), "only the value in memory is checked");
            texts.putTransientChecked("k", "again", String.class, Duration.ofMinutes(1));
            assertEquals("again", map.get("k"));
            assertEquals(7L, store.row("k"));
        }
    }
}
