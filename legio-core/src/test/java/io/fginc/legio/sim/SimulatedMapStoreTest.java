package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.AffinityKey;
import io.fginc.legio.EntryEvent;
import io.fginc.legio.EntryListener;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.KeyProvider;
import io.fginc.legio.spi.MapStore;
import io.fginc.legio.spi.TransportFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Maps backed by an external store, on simulated nodes: read-through, write-through refusals,
 * write-behind coalescing and batches, expiry and eviction that leave the store alone, encrypted
 * maps, keys with an affinity, and write-behind queues surviving a crash of the primary while the
 * store fails now and then, over many seeds ({@link Seeds}).
 */
class SimulatedMapStoreTest {

    /** Seeds where the crashed member held queued writes at the time of the crash. */
    private static final AtomicInteger QUEUED_AT_CRASH = new AtomicInteger();
    /** Seeds where the store saw a value twice: the at-least-once case. */
    private static final AtomicInteger STORED_TWICE = new AtomicInteger();

    private static final AtomicReference<RecordingStore<String, Integer>> SEEDED = new AtomicReference<>();

    /** A store in memory that records each call, and fails the calls {@link #failing} picks. */
    static final class RecordingStore<K, V> implements MapStore<K, V> {
        final Map<Object, V> rows = new HashMap<>();
        /** Per key, every value stored, {@code null} for a deletion, in call order. */
        final Map<Object, List<V>> history = new HashMap<>();

        final List<Integer> batchSizes = new CopyOnWriteArrayList<>();
        final AtomicInteger loads = new AtomicInteger();
        final AtomicInteger batchLoads = new AtomicInteger();
        volatile double failing;
        private final Random random = new Random(17);

        /** Rows keyed by content for byte[] keys too. */
        private static Object id(Object key) {
            return key instanceof byte[] b ? java.nio.ByteBuffer.wrap(b.clone()) : key;
        }

        private synchronized void maybeFail(String call) throws java.io.IOException {
            if (failing > 0 && random.nextDouble() < failing) {
                throw new java.io.IOException("database down during " + call);
            }
        }

        synchronized V row(Object key) {
            return rows.get(id(key));
        }

        synchronized void put(Object key, V value) {
            rows.put(id(key), value);
        }

        synchronized List<V> history(Object key) {
            return new ArrayList<>(history.getOrDefault(id(key), List.of()));
        }

        @Override
        public synchronized V load(K key) throws Exception {
            loads.incrementAndGet();
            maybeFail("load");
            return rows.get(id(key));
        }

        @Override
        public synchronized Map<K, V> loadAll(Collection<K> keys) throws Exception {
            batchLoads.incrementAndGet();
            maybeFail("loadAll");
            Map<K, V> found = new LinkedHashMap<>();
            for (K key : keys) {
                V value = rows.get(id(key));
                if (value != null) found.put(key, value);
            }
            return found;
        }

        @SuppressWarnings("unchecked")
        @Override
        public synchronized Iterable<K> loadAllKeys() {
            List<K> keys = new ArrayList<>();
            rows.keySet().forEach(k -> keys.add((K) (k instanceof java.nio.ByteBuffer b ? b.array() : k)));
            return keys;
        }

        @Override
        public synchronized void store(K key, V value) throws Exception {
            maybeFail("store");
            rows.put(id(key), value);
            history.computeIfAbsent(id(key), k -> new ArrayList<>()).add(value);
        }

        @Override
        public synchronized void delete(K key) throws Exception {
            maybeFail("delete");
            rows.remove(id(key));
            history.computeIfAbsent(id(key), k -> new ArrayList<>()).add(null);
        }

        @Override
        public synchronized void storeAll(Map<K, V> entries) throws Exception {
            // half the failures happen after the rows were written: the batch comes again
            boolean late = failing > 0 && failing < 1 && random.nextBoolean();
            if (!late) maybeFail("storeAll");
            batchSizes.add(entries.size());
            entries.forEach((k, v) -> {
                rows.put(id(k), v);
                history.computeIfAbsent(id(k), x -> new ArrayList<>()).add(v);
            });
            if (late) maybeFail("storeAll, after writing");
        }

        @Override
        public synchronized void deleteAll(Collection<K> keys) throws Exception {
            maybeFail("deleteAll");
            batchSizes.add(keys.size());
            for (K k : keys) {
                rows.remove(id(k));
                history.computeIfAbsent(id(k), x -> new ArrayList<>()).add(null);
            }
        }
    }

    private static MapConfig through(MapStore<?, ?> store) {
        return MapConfig.builder().store(MapStoreConfig.builder(store).build()).build();
    }

    private static MapConfig behind(MapStore<?, ?> store, Duration delay, int batch) {
        return MapConfig.builder()
                .store(MapStoreConfig.builder(store)
                        .writeDelay(delay)
                        .writeBatchSize(batch)
                        .build())
                .build();
    }

    @Test
    void aMissLoadsTheKeyOnItsPrimaryOnceAndTheBackupGetsIt() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        store.put("apples", 10);
        store.put("pears", 4);
        try (var sim = Simulation.builder(31)
                .nodes(c -> c.map("stock", through(store)))
                .build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, Integer> map = a.map("stock");
            List<EntryEvent<String, Integer>> events = new CopyOnWriteArrayList<>();
            map.addEntryListener(listener(events), true);

            assertEquals(10, map.get("apples"));
            assertEquals(10, b.<String, Integer>map("stock").get("apples"));
            assertEquals(1, store.loads.get(), "loaded once, then served from memory");
            assertEquals(
                    10, map.withConsistency(Consistency.ALL).get("apples"), "the loaded entry is on the backup too");
            assertTrue(map.containsKey("pears"));
            assertNull(map.get("plums"));
            assertNull(map.get("plums"));
            assertEquals(4, store.loads.get(), "a miss of the store is not remembered");
            map.set("cherries", 3);
            assertEquals(4, store.loads.get(), "set needs no current value: no load");
            assertEquals(4, map.put("pears", 5), "put returns the loaded previous value");
            sim.runFor(Duration.ofSeconds(1));
            assertEquals(
                    List.of("ADDED cherries", "UPDATED pears"),
                    events.stream().map(e -> e.type() + " " + e.key()).toList(),
                    "a load publishes no event");
        }
    }

    @Test
    void writeThroughStoresBeforeTheMapAndAFailedStoreLeavesTheMapUnchanged() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        try (var sim = Simulation.builder(32)
                .nodes(c -> c.map("stock", through(store)))
                .build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<String, Integer> map = b.map("stock");
            map.put("apples", 10);
            assertEquals(10, store.row("apples"));
            Integer left = map.executeOnKey("apples", e -> {
                e.setValue(e.value() - 9);
                return e.value();
            });
            assertEquals(1, left);
            assertEquals(1, store.row("apples"), "a processor's write goes to the store");

            store.failing = 1;
            LegioException refused = assertThrows(LegioException.class, () -> map.put("apples", 99));
            assertTrue(refused.getMessage().contains("database down"), refused.getMessage());
            assertEquals(1, map.get("apples"), "the map did not change");
            assertEquals(1, store.row("apples"));
            LegioException removal = assertThrows(LegioException.class, () -> map.remove("apples"));
            assertTrue(removal.getMessage().contains("database down"), removal.getMessage());
            LegioException batch = assertThrows(
                    LegioException.class,
                    () -> map.executeOnKeys(Set.of("apples", "pears"), e -> {
                        e.setValue(0);
                        return 0;
                    }));
            assertTrue(batch.getMessage().contains("database down"), batch.getMessage());

            store.failing = 0;
            assertEquals(1, map.remove("apples"));
            assertNull(store.row("apples"), "the removal deleted the row");
            assertEquals(java.util.Arrays.asList(10, 1, null), store.history("apples"));
        }
    }

    @Test
    void aNewLifetimeLoadsAMissingEntryAndWritesNothingToTheStore() {
        for (Duration delay : List.of(Duration.ZERO, Duration.ofSeconds(1))) {
            RecordingStore<String, Integer> store = new RecordingStore<>();
            store.put("apples", 10);
            try (var sim = Simulation.builder(43)
                    .nodes(c -> c.map("stock", delay.isZero() ? through(store) : behind(store, delay, 10)))
                    .build()) {
                SimNode a = sim.start();
                SimNode b = sim.start();
                sim.awaitMembers(2, a, b);
                LegioMap<String, Integer> map = a.map("stock");
                assertTrue(map.setTtl("apples", Duration.ofSeconds(5)), "loaded first");
                assertEquals(1, store.loads.get());
                assertFalse(map.setTtl("plums", Duration.ofSeconds(5)));
                map.set("pears", 4);
                assertTrue(map.setTtl("pears", Duration.ofSeconds(5)));
                sim.runFor(Duration.ofSeconds(3));
                assertEquals(List.of(), store.history("apples"));
                assertEquals(List.of(4), store.history("pears"), "the write, not the new lifetime");
                assertEquals(2, map.size());
                sim.runFor(Duration.ofSeconds(4));
                assertEquals(0, map.size(), "expired from the map");
                assertEquals(10, store.row("apples"), "and still in the store");
            }
        }
    }

    @Test
    void oversizedWritesNeverReachTheExternalStore() {
        RecordingStore<String, byte[]> store = new RecordingStore<>();
        int limit = TransportFactory.Settings.MIN_MESSAGE_BYTES;
        try (var sim = Simulation.builder(42)
                .nodes(c -> c.maxMessageBytes(limit).map("stock", through(store)))
                .build()) {
            LegioMap<String, byte[]> map = sim.start().map("stock");
            byte[] original = {1};
            map.set("a", original);
            LegioException refused = assertThrows(LegioException.class, () -> map.set("a", new byte[limit / 2]));
            assertTrue(refused.getMessage().contains("maxMessageBytes"), refused.getMessage());
            assertThrows(
                    LegioException.class,
                    () -> map.executeOnKey("a", entry -> {
                        entry.setValue(new byte[limit / 2]);
                        return null;
                    }));
            assertEquals(1, store.history("a").size(), "only the first set reached the store");
            assertArrayEquals(original, store.row("a"));
            assertArrayEquals(original, map.get("a"));
            map.clear();
            assertArrayEquals(original, map.get("a"), "the store still holds the accepted value");
        }
    }

    @Test
    void oversizedLoadsAreRefusedForSingleKeysAndBatches() {
        RecordingStore<String, byte[]> store = new RecordingStore<>();
        int limit = TransportFactory.Settings.MIN_MESSAGE_BYTES;
        store.put("a", new byte[limit / 2]);
        try (var sim = Simulation.builder(43)
                .nodes(c -> c.maxMessageBytes(limit).map("stock", through(store)))
                .build()) {
            LegioMap<String, byte[]> map = sim.start().map("stock");
            LegioException refused = assertThrows(LegioException.class, () -> map.get("a"));
            assertTrue(refused.getMessage().contains("maxMessageBytes"), refused.getMessage());
            assertThrows(LegioException.class, map::loadAll);
            assertEquals(0, map.size());
            store.put("a", new byte[] {1});
            assertArrayEquals(new byte[] {1}, map.get("a"));
        }
    }

    @Test
    void expiryEvictionAndClearDropFromMemoryOnlyAndAMissLoadsAgain() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        MapConfig config = MapConfig.builder()
                .timeToLive(Duration.ofSeconds(5))
                .maxSize(300)
                .store(MapStoreConfig.builder(store).build())
                .build();
        try (var sim = Simulation.builder(33).nodes(c -> c.map("cache", config)).build()) {
            SimNode a = sim.start();
            LegioMap<String, Integer> map = a.map("cache");
            for (int i = 0; i < 1000; i++) {
                map.set("k" + i, i);
            }
            assertTrue(a.map("cache").localStats().evictions() > 0, "the size limit evicted entries");
            sim.runFor(Duration.ofSeconds(10));
            assertEquals(0, map.size(), "expired from memory");
            assertEquals(1000, store.rows.size(), "neither expiry nor eviction deleted from the store");
            assertEquals(7, map.get("k7"), "loaded again after expiry");
            map.clear();
            assertEquals(7, map.get("k7"), "clear empties the memory, not the store");
            assertEquals(1000, store.rows.size());
        }
    }

    @Test
    void writeBehindCoalescesPerKeyAndStoresInBatchesAfterTheDelay() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        try (var sim = Simulation.builder(34)
                .nodes(c -> c.map("orders", behind(store, Duration.ofSeconds(2), 10)))
                .build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<String, Integer> map = a.map("orders");
            for (int round = 0; round < 5; round++) {
                for (int i = 0; i < 30; i++) {
                    map.put("o" + i, round);
                }
            }
            map.remove("o0");
            assertEquals(0, store.rows.size(), "nothing stored before the delay");
            int loads = store.loads.get(); // the first put of each key loaded its previous value
            a.map("orders").clear();
            assertEquals(4, map.get("o1"), "a key with a pending write reads it from the queue");
            assertNull(map.get("o0"), "a pending removal too");
            assertEquals(loads, store.loads.get(), "a key with a pending write is not loaded");
            sim.await("stored", () -> store.rows.size() == 29, Duration.ofSeconds(10));
            for (int i = 1; i < 30; i++) {
                assertEquals(List.of(4), store.history("o" + i), "coalesced: only the last value of o" + i);
            }
            assertEquals(java.util.Arrays.asList((Integer) null), store.history("o0"), "the removal deleted o0 once");
            assertTrue(store.batchSizes.stream().allMatch(n -> n <= 10), "batches of 10 at most: " + store.batchSizes);
            sim.runFor(Duration.ofSeconds(1));
            assertEquals(0, a.map(queue("orders")).size(), "the queue is empty once stored");

            // an evicted or expired entry with a pending write reads as its pending value
            map.put("o5", 50);
            a.map("orders").clear();
            assertEquals(50, map.get("o5"), "read from the queue, not from the store's older row");
            sim.await("stored", () -> Objects.equals(store.row("o5"), 50), Duration.ofSeconds(10));
        }
    }

    @Test
    void aFailingStoreKeepsTheWritesQueuedAndBacksOff() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        try (var sim = Simulation.builder(35)
                .nodes(c -> c.map("orders", behind(store, Duration.ofMillis(500), 100)))
                .build()) {
            SimNode a = sim.start();
            LegioMap<String, Integer> map = a.map("orders");
            store.failing = 1;
            for (int i = 0; i < 20; i++) {
                map.set("o" + i, i); // put would need the previous value, which the store cannot load
            }
            sim.runFor(Duration.ofSeconds(30));
            assertEquals(0, store.rows.size());
            assertEquals(20, a.map(queue("orders")).size(), "every write still queued");
            store.failing = 0;
            sim.await("stored", () -> store.rows.size() == 20, Duration.ofMinutes(2));
            assertEquals(19, store.row("o19"));
        }
    }

    @Test
    void aGracefulShutdownStoresTheQueueFirst() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        try (var sim = Simulation.builder(36)
                .nodes(c -> c.map("orders", behind(store, Duration.ofHours(1), 50)))
                .build()) {
            SimNode a = sim.start();
            LegioMap<String, Integer> map = a.map("orders");
            for (int i = 0; i < 120; i++) {
                map.put("o" + i, i);
            }
            assertEquals(0, store.rows.size());
            a.shutdown();
            assertEquals(120, store.rows.size(), "the last member stored its queue before leaving");
        }
    }

    @Test
    void loadAllLoadsEveryKeyOnItsPrimaryInBatches() {
        RecordingStore<String, Integer> store = new RecordingStore<>();
        for (int i = 0; i < 500; i++) {
            store.put("k" + i, i);
        }
        try (var sim =
                Simulation.builder(37).nodes(c -> c.map("ref", through(store))).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, Integer> map = a.map("ref");
            map.set("k1", -1);
            assertEquals(500, map.loadAll());
            assertEquals(500, map.size());
            assertEquals(-1, map.get("k1"), "a key the map held keeps its value");
            assertEquals(0, store.loads.get(), "no key-by-key load");
            assertTrue(store.batchLoads.get() <= 2 * 271, "one loadAll per partition slice: " + store.batchLoads);
            assertThrows(LegioException.class, () -> a.map("plain").loadAll());
        }
    }

    record Account(String city, int balance) {}

    @Test
    void loadedEntriesAndWriteBehindWritesKeepTheIndexesRight() {
        RecordingStore<String, Account> store = new RecordingStore<>();
        for (int i = 0; i < 40; i++) {
            store.put("a" + i, new Account(i % 2 == 0 ? "Lyon" : "Paris", i));
        }
        MapConfig config = MapConfig.builder()
                .index("city", MapConfig.IndexType.HASH)
                .index("balance", MapConfig.IndexType.SORTED)
                .store(MapStoreConfig.builder(store)
                        .writeDelay(Duration.ofMillis(500))
                        .build())
                .build();
        try (var sim =
                Simulation.builder(40).nodes(c -> c.map("accounts", config)).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, Account> map = a.map("accounts");
            assertEquals(
                    0,
                    map.keySet(io.fginc.legio.query.Predicates.equal("city", "Lyon"))
                            .size(),
                    "nothing loaded yet");
            assertEquals(40, map.loadAll());
            sim.runFor(Duration.ofSeconds(2)); // indexes built for every partition
            assertEquals(
                    20,
                    map.keySet(io.fginc.legio.query.Predicates.equal("city", "Lyon"))
                            .size(),
                    "loaded entries are indexed");
            map.set("a0", new Account("Paris", 1000));
            map.clear();
            assertEquals(new Account("Paris", 1000), map.get("a0"), "read back from the queue");
            assertEquals(
                    Set.of("a0"),
                    map.keySet(io.fginc.legio.query.Predicates.greaterThan("balance", 500)),
                    "the entry read from the queue is indexed");
            sim.await("stored", () -> new Account("Paris", 1000).equals(store.row("a0")), Duration.ofSeconds(10));
        }
    }

    record OrderKey(String id, String customer) implements AffinityKey {
        @Override
        public Object affinityKey() {
            return customer;
        }
    }

    @Test
    void aKeyWithAnAffinityReachesTheStoreAsTheApplicationKey() {
        RecordingStore<OrderKey, String> store = new RecordingStore<>();
        store.put(new OrderKey("o-2", "c-1"), "loaded");
        try (var sim = Simulation.builder(38)
                .nodes(c -> c.map("orders", through(store)))
                .build()) {
            SimNode a = sim.start();
            LegioMap<OrderKey, String> map = a.map("orders");
            map.put(new OrderKey("o-1", "c-1"), "first");
            assertEquals("first", store.row(new OrderKey("o-1", "c-1")));
            assertEquals("loaded", map.get(new OrderKey("o-2", "c-1")));
        }
    }

    @Test
    void anEncryptedMapStoresSealedBytesAndReadsThemBack() {
        Random random = new Random(46);
        byte[] key = new byte[KeyProvider.KEY_BYTES];
        byte[] hmac = new byte[KeyProvider.KEY_BYTES];
        random.nextBytes(key);
        random.nextBytes(hmac);
        KeyProvider keys =
                KeyProvider.builder().key("k1", key).current("k1").hmacKey(hmac).build();
        RecordingStore<byte[], byte[]> store = new RecordingStore<>();
        MapConfig config = MapConfig.builder()
                .encrypted(true)
                .store(MapStoreConfig.builder(store).build())
                .build();
        try (var sim = Simulation.builder(39)
                .nodes(c -> c.keyProvider(keys).map("patients", config))
                .build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<String, String> map = a.map("patients");
            map.put("p-1", "diagnosis: secret");
            assertEquals(1, store.rows.size());
            Object storedKey = store.rows.keySet().iterator().next();
            byte[] sealed = store.rows.values().iterator().next();
            assertEquals(32, ((java.nio.ByteBuffer) storedKey).remaining(), "the HMAC of the key, not the key");
            assertFalse(new String(sealed, java.nio.charset.StandardCharsets.ISO_8859_1).contains("secret"));

            map.clear();
            assertEquals(
                    "diagnosis: secret", b.<String, String>map("patients").get("p-1"), "loaded sealed, opened here");
            assertArrayEquals(sealed, store.rows.values().iterator().next(), "a load writes nothing back");
            assertTrue(map.replace("p-1", "diagnosis: secret", "healed"));
            assertEquals("healed", map.get("p-1"));
        }
    }

    /**
     * Two clients write and delete keys of a write-behind map while a member crashes at an instant
     * drawn from the seed and the store fails 30 % of its calls. Every write reaches the store at
     * least once, in order per key, and the store ends with each key's last value.
     */
    @Test
    void writeBehindLosesNoWriteWhenThePrimaryCrashesMidQueue() {
        Seeds.check(
                b -> {
                    RecordingStore<String, Integer> store = new RecordingStore<>();
                    store.failing = 0.3;
                    SEEDED.set(store);
                    return b.nodes(c -> c.map("orders", behind(store, Duration.ofMillis(300), 8)));
                },
                SimulatedMapStoreTest::crashMidQueue);
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || QUEUED_AT_CRASH.get() >= seeds / 2,
                "the crashed member held queued writes for " + QUEUED_AT_CRASH.get() + " of " + seeds + " seeds");
        System.getLogger(SimulatedMapStoreTest.class.getName())
                .log(
                        System.Logger.Level.INFO,
                        "write-behind crash: queued writes on the crashed member for " + QUEUED_AT_CRASH.get() + "/"
                                + seeds + " seeds, a value stored twice for " + STORED_TWICE.get());
    }

    private static final int KEYS_PER_CLIENT = 6;
    private static final int WRITES = 60;

    private static void crashMidQueue(Simulation sim) {
        RecordingStore<String, Integer> store = SEEDED.get();
        List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start(), sim.start());
        sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        SimNode victim = nodes.getLast();
        List<SimNode> clients = nodes.subList(0, 2);
        // per key, the writes in order: a value, or -1 for a removal; and whether the last one was acknowledged
        Map<String, List<Integer>> attempted = new HashMap<>();
        Map<String, Integer> lastAcknowledged = new HashMap<>();
        AtomicInteger done = new AtomicInteger();
        for (int c = 0; c < clients.size(); c++) {
            int client = c;
            LegioMap<String, Integer> map = clients.get(c).map("orders");
            clients.get(c).run("writes", () -> {
                for (int i = 0; i < WRITES; i++) {
                    String key = "o" + (client * KEYS_PER_CLIENT + i % KEYS_PER_CLIENT);
                    boolean removal = i % 11 == 10;
                    int value = client * 1000 + i;
                    synchronized (attempted) {
                        attempted.computeIfAbsent(key, k -> new ArrayList<>()).add(removal ? -1 : value);
                    }
                    try {
                        if (removal) {
                            map.remove(key);
                        } else {
                            map.put(key, value);
                        }
                        synchronized (attempted) {
                            lastAcknowledged.put(key, removal ? -1 : value);
                        }
                    } catch (LegioException e) {
                        // unknown outcome: attempted only
                    }
                }
                done.incrementAndGet();
            });
        }
        // odd seeds crash while the clients write, even ones once they are done, before the queues drain
        if (sim.seed() % 2 == 0) {
            sim.await("clients done", () -> done.get() == clients.size(), Duration.ofMinutes(2));
        }
        sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 40_000) * 1000L));
        if (!victim.node().maps().localKeys(queue("orders")).isEmpty()) {
            QUEUED_AT_CRASH.incrementAndGet();
        }
        victim.crash();
        sim.await("clients done", () -> done.get() == clients.size(), Duration.ofMinutes(2));
        sim.awaitMembers(3, nodes.subList(0, 3).toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        LegioMap<String, Integer> queue = nodes.getFirst().map(queue("orders"));
        sim.await("queues drained", () -> queue.isEmpty(), Duration.ofMinutes(10));
        store.failing = 0; // the reads below load the removed keys

        LegioMap<String, Integer> map = nodes.getFirst().map("orders");
        boolean twice = false;
        List<String> wrong = new ArrayList<>();
        for (Map.Entry<String, List<Integer>> e : attempted.entrySet()) {
            String key = e.getKey();
            List<Integer> writes = e.getValue();
            List<Integer> stored = store.history(key);
            // in order per key: each stored value comes at or after the previous one in the writes
            int position = -1;
            for (Integer value : stored) {
                int v = value == null ? -1 : value;
                int at = value == null ? nextRemoval(writes, Math.max(position, 0)) : writes.indexOf(v);
                if (at < 0 || at < position) {
                    wrong.add(key + " stored " + stored + " for writes " + writes);
                    break;
                }
                twice |= at == position;
                position = at;
            }
            Integer row = store.row(key);
            Integer last = lastAcknowledged.get(key);
            int finalWrite = row == null ? -1 : row;
            int acknowledgedAt = last == null ? -1 : writes.lastIndexOf(last);
            int finalAt = finalWrite == -1 ? writes.lastIndexOf(-1) : writes.indexOf(finalWrite);
            if (last != null && (finalAt < acknowledgedAt && !(finalWrite == -1 && last == -1))) {
                wrong.add(
                        key + ": the store has " + row + ", the last acknowledged write was " + last + " of " + writes);
            }
            assertEquals(row, map.get(key), "the store and the map agree on " + key);
        }
        assertTrue(wrong.isEmpty(), "store calls out of order or lost: " + wrong);
        if (twice) {
            STORED_TWICE.incrementAndGet();
        }
    }

    private static int nextRemoval(List<Integer> writes, int from) {
        for (int i = from; i < writes.size(); i++) {
            if (writes.get(i) == -1) return i;
        }
        return -1;
    }

    private static String queue(String map) {
        return "__legio.mapstore/" + map;
    }

    private static <K, V> EntryListener<K, V> listener(List<EntryEvent<K, V>> events) {
        return events::add;
    }
}
