package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.spi.MapStore;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * Write-behind: a graceful shutdown stores the whole queue even while a periodic flush is in the
 * store; a batch that lands on a former primary after the partition moved does not leave an old
 * value in the store; a flush reads only the due entries, not the queues' removal markers.
 */
class WriteBehindSimulationTest {

    /** A store whose batch writes take (virtual) time, like a database. */
    static final class SlowStore implements MapStore<String, Integer> {
        final Map<String, Integer> rows = new HashMap<>();
        final AtomicInteger inFlight = new AtomicInteger();
        final AtomicInteger batches = new AtomicInteger();
        volatile SimScheduler.Group waits;
        volatile Duration latency = Duration.ZERO;
        /** When positive, only that many next batches are slow. */
        final AtomicInteger slowOnly = new AtomicInteger(-1);

        final Map<String, java.util.List<Integer>> history = new HashMap<>();

        @Override
        public Integer load(String key) {
            synchronized (rows) {
                return rows.get(key);
            }
        }

        @Override
        public Map<String, Integer> loadAll(Collection<String> keys) {
            return Map.of();
        }

        @Override
        public Iterable<String> loadAllKeys() {
            return java.util.List.of();
        }

        @Override
        public void store(String key, Integer value) {
            synchronized (rows) {
                rows.put(key, value);
            }
        }

        @Override
        public void delete(String key) {
            synchronized (rows) {
                rows.remove(key);
            }
        }

        @Override
        public void storeAll(Map<String, Integer> entries) throws Exception {
            batches.incrementAndGet();
            inFlight.incrementAndGet();
            try {
                boolean slow = !latency.isZero()
                        && (slowOnly.get() == -1 || slowOnly.getAndUpdate(n -> Math.max(0, n - 1)) > 0);
                if (slow) {
                    waits.sleep(latency);
                }
                synchronized (rows) {
                    rows.putAll(entries);
                    entries.forEach((k, v) -> history.computeIfAbsent(k, x -> new java.util.ArrayList<>())
                            .add(v));
                }
            } finally {
                inFlight.decrementAndGet();
            }
        }

        @Override
        public void deleteAll(Collection<String> keys) {
            synchronized (rows) {
                keys.forEach(rows::remove);
            }
        }
    }

    private static int ownedBy(LegioMap<String, Integer> map, SimNode node, int keys) {
        int owned = 0;
        for (int i = 0; i < keys; i++) {
            if (map.ownerOf("o" + i).map(m -> m.equals(node.member())).orElse(false)) {
                owned++;
            }
        }
        return owned;
    }

    private static MapConfig behind(MapStore<?, ?> store, Duration delay) {
        return MapConfig.builder()
                .store(MapStoreConfig.builder(store)
                        .writeDelay(delay)
                        .writeBatchSize(100)
                        .build())
                .build();
    }

    /**
     * The last member of the cluster shuts down while the periodic flush is inside the store (a
     * database call that takes 300 ms). The writes queued after that flush started are not due yet;
     * the shutdown waits for that flush, then stores them.
     */
    @Test
    void aShutdownDuringAPeriodicFlushStillStoresTheWholeQueue() {
        for (long seed = 1; seed <= 10; seed++) {
            run(seed, Duration.ofMillis(300));
        }
    }

    /** The statistics count the writes still queued for the store, once each over the cluster. */
    @Test
    void theStatisticsCountThePendingWrites() {
        for (long seed = 1; seed <= 3; seed++) {
            SlowStore store = new SlowStore();
            try (var sim = Simulation.builder(seed)
                    .nodes(c -> c.map("orders", behind(store, Duration.ofSeconds(3))))
                    .build()) {
                SimNode a = sim.start();
                SimNode b = sim.start();
                sim.awaitMembers(2, a, b);
                LegioMap<String, Integer> map = a.map("orders");
                for (int i = 0; i < 30; i++) {
                    map.set("o" + i, i);
                }
                assertEquals(30, map.stats().pendingStoreWrites(), "seed " + seed + ": queued, not stored yet");
                sim.runFor(Duration.ofSeconds(10));
                assertEquals(0, map.stats().pendingStoreWrites(), "seed " + seed + ": all stored");
                synchronized (store.rows) {
                    assertEquals(30, store.rows.size());
                }
            }
        }
    }

    /** Control: the same scenario with an instant store loses nothing. */
    @Test
    void controlAnInstantStoreLosesNothing() {
        run(81, Duration.ZERO);
    }

    private static void run(long seed, Duration latency) {
        SlowStore store = new SlowStore();
        try (var sim = Simulation.builder(seed)
                .nodes(c -> c.map("orders", behind(store, Duration.ofMillis(500))))
                .build()) {
            store.waits = sim.scheduler().group("store");
            SimNode a = sim.start();
            LegioMap<String, Integer> map = a.map("orders");
            store.latency = latency;
            for (int i = 0; i < 10; i++) {
                map.set("o" + i, i);
            }
            if (latency.isZero()) {
                sim.await("first batch stored", () -> store.batches.get() > 0, Duration.ofSeconds(5));
            } else {
                sim.await("periodic flush inside the store", () -> store.inFlight.get() > 0, Duration.ofSeconds(5));
            }
            for (int i = 10; i < 20; i++) {
                map.set("o" + i, i); // queued now: not due before 500 ms
            }
            a.shutdown();
            sim.runFor(Duration.ofSeconds(5));
            int stored;
            synchronized (store.rows) {
                stored = store.rows.size();
            }
            log("PROBE write-behind shutdown, store latency " + latency + ": " + stored + " of 20 writes stored, "
                    + store.batches.get() + " batches");
            assertEquals(20, stored, "acknowledged writes never stored after a graceful shutdown of the last member");
        }
    }

    /**
     * The last two members shut down one right after the other: the last one stops at the very moment
     * it hears of the departure, while its partitions sync again. It still stores its whole queue.
     */
    @Test
    void theLastMemberStoresItsQueueEvenWhileItsPartitionsSync() {
        for (long seed = 1; seed <= 10; seed++) {
            SlowStore store = new SlowStore();
            try (var sim = Simulation.builder(seed)
                    .nodes(c -> c.map("orders", behind(store, Duration.ofHours(1))))
                    .build()) {
                store.waits = sim.scheduler().group("store");
                SimNode a = sim.start();
                SimNode b = sim.start();
                sim.awaitMembers(2, a, b);
                SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                LegioMap<String, Integer> map = b.map("orders");
                for (int i = 0; i < 100; i++) {
                    map.set("o" + i, i);
                }
                assertTrue(ownedBy(map, a, 100) > 0, "the last member has writes of its own to store");
                b.run("shutdown", b::shutdown);
                sim.scheduler().runUntil(() -> a.members().size() == 1);
                assertTrue(
                        IntStream.range(0, 271)
                                .anyMatch(p -> !a.node().partitions().serves(p)),
                        "the shutdown starts while partitions sync");
                a.shutdown();
                assertEquals(100, store.rows.size(), "acknowledged writes never stored, seed " + seed);
            }
        }
    }

    /**
     * The store ends with the last value of each key. A member is inside a slow storeAll when a
     * second member joins and takes over some of its partitions. The new primary stores the newer
     * values at once (the pending entry it inherited is already due), then the former primary's
     * call lands with the old values: it asks the new primary to queue the current values again.
     */
    @Test
    void aBatchInFlightOnAFormerPrimaryDoesNotOverwriteNewerValues() {
        for (long seed = 82; seed <= 84; seed++) {
            inFlight(seed);
        }
    }

    private static void inFlight(long seed) {
        SlowStore store = new SlowStore();
        try (var sim = Simulation.builder(seed)
                .nodes(c -> c.map("orders", behind(store, Duration.ofMillis(200))))
                .build()) {
            store.waits = sim.scheduler().group("store");
            SimNode a = sim.start();
            LegioMap<String, Integer> first = a.map("orders");
            store.latency = Duration.ofSeconds(40);
            store.slowOnly.set(1);
            int keys = 100;
            for (int i = 0; i < keys; i++) {
                first.set("o" + i, 1);
            }
            sim.await("periodic flush inside the store", () -> store.inFlight.get() > 0, Duration.ofSeconds(5));
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, io.fginc.legio.Redundancy.SAFE);
            log("PROBE joined and safe at " + sim.scheduler().elapsed() + ", batch still in flight: "
                    + store.inFlight.get());
            LegioMap<String, Integer> second = b.map("orders");
            sim.await(
                    "b is primary for some keys",
                    () -> ownedBy(second, b, keys) > 10 && ownedBy(first, b, keys) > 10,
                    Duration.ofSeconds(30));
            log("PROBE at " + sim.scheduler().elapsed() + " b is primary for " + ownedBy(second, b, keys)
                    + " keys, batch still in flight: " + store.inFlight.get());
            for (int i = 0; i < keys; i++) {
                second.set("o" + i, 2);
            }
            sim.runFor(Duration.ofSeconds(5));
            synchronized (store.rows) {
                log("PROBE 5 s later, before the slow batch lands: histories o0 " + store.history.get("o0")
                        + " o1 " + store.history.get("o1") + " o2 " + store.history.get("o2") + ", batches "
                        + store.batches.get());
            }
            sim.runFor(Duration.ofSeconds(90)); // the slow batch has landed, every queue had time to drain
            int wrong = 0;
            String example = null;
            for (int i = 0; i < keys; i++) {
                String key = "o" + i;
                Integer row;
                java.util.List<Integer> calls;
                synchronized (store.rows) {
                    row = store.rows.get(key);
                    calls = store.history.get(key);
                }
                if (!Integer.valueOf(2).equals(row)) {
                    wrong++;
                    if (example == null) {
                        example = key + " stored as " + calls + ", map holds "
                                + second.withConsistency(io.fginc.legio.api.Consistency.QUORUM)
                                        .get(key);
                    }
                }
            }
            synchronized (store.rows) {
                log("PROBE histories: o0 " + store.history.get("o0") + " o1 " + store.history.get("o1")
                        + " o2 " + store.history.get("o2") + " o3 " + store.history.get("o3") + ", batches "
                        + store.batches.get() + ", in flight " + store.inFlight.get());
            }
            long queued = a.<String, Integer>map("__legio.mapstore/orders").size();
            log("PROBE write-behind after a rebalance: " + wrong + " of " + keys
                    + " keys end in the store with their old value, queue size " + queued + "; e.g. " + example);
            assertEquals(0, wrong, "keys whose store row is older than the map, with nothing left queued: " + example);
        }
    }

    private static void log(String line) {
        if (Boolean.getBoolean("legio.sim.verbose")) System.out.println(line);
    }

    /**
     * A partition store that counts the queue entries the write-behind flushes read (other readers,
     * such as the expiry sweep, are not counted).
     */
    static final class CountingStore implements io.fginc.legio.spi.PartitionStore {
        final io.fginc.legio.spi.PartitionStore delegate;
        final java.util.concurrent.atomic.AtomicLong queueReads = new java.util.concurrent.atomic.AtomicLong();

        CountingStore(int partitions) {
            delegate = new io.fginc.legio.internal.store.InMemoryPartitionStore(partitions);
        }

        private static boolean byWriteBehind() {
            return StackWalker.getInstance()
                    .walk(frames -> frames.anyMatch(f -> f.getClassName().endsWith(".WriteBehind")));
        }

        @Override
        public io.fginc.legio.spi.Versioned get(int partition, String map, byte[] key) {
            return delegate.get(partition, map, key);
        }

        @Override
        public void put(int partition, String map, byte[] key, io.fginc.legio.spi.Versioned value) {
            delegate.put(partition, map, key, value);
        }

        @Override
        public void forEach(int partition, java.util.function.Consumer<io.fginc.legio.spi.StoredEntry> action) {
            delegate.forEach(partition, e -> {
                if (e.map().startsWith("__legio.mapstore/") && byWriteBehind()) queueReads.incrementAndGet();
                action.accept(e);
            });
        }

        @Override
        public void forEach(
                int partition, String map, java.util.function.Consumer<io.fginc.legio.spi.StoredEntry> action) {
            boolean queue = map.startsWith("__legio.mapstore/") && byWriteBehind();
            delegate.forEach(partition, map, e -> {
                if (queue) queueReads.incrementAndGet();
                action.accept(e);
            });
        }

        @Override
        public java.util.Set<String> maps(int partition) {
            return delegate.maps(partition);
        }

        @Override
        public void removeIf(int partition, java.util.function.Predicate<io.fginc.legio.spi.StoredEntry> filter) {
            delegate.removeIf(partition, filter);
        }

        @Override
        public void removeMap(int partition, String map) {
            delegate.removeMap(partition, map);
        }

        @Override
        public void clear(int partition) {
            delegate.clear(partition);
        }

        @Override
        public boolean isEmpty(int partition) {
            return delegate.isEmpty(partition);
        }

        @Override
        public void remove(int partition, String map, byte[] key) {
            delegate.remove(partition, map, key);
        }

        @Override
        public void touch(int partition, String map, byte[] key, long millis) {
            delegate.touch(partition, map, key, millis);
        }

        @Override
        public io.fginc.legio.spi.EntryAccess access(int partition, String map, byte[] key) {
            return delegate.access(partition, map, key);
        }

        @Override
        public int liveCount(int partition, String map) {
            return delegate.liveCount(partition, map);
        }

        @Override
        public long estimatedBytes(int partition, String map) {
            return delegate.estimatedBytes(partition, map);
        }
    }

    /**
     * Two thousand writes stored and taken off their queue leave two thousand removal markers. The
     * next flushes, ten a second, read none of them: only the entries due.
     */
    @Test
    void aFlushReadsTheDueEntriesNotTheRemovalMarkers() {
        SlowStore store = new SlowStore();
        CountingStore[] counting = new CountingStore[1];
        try (var sim = Simulation.builder(85)
                .nodes(c -> c.map("orders", behind(store, Duration.ofMillis(200)))
                        .partitionStore(n -> counting[0] = new CountingStore(n)))
                .build()) {
            store.waits = sim.scheduler().group("store");
            SimNode a = sim.start();
            LegioMap<String, Integer> map = a.map("orders");
            int keys = 2_000;
            for (int i = 0; i < keys; i++) {
                map.set("o" + i, i);
            }
            sim.await(
                    "every write stored",
                    () -> {
                        synchronized (store.rows) {
                            return store.rows.size() == keys;
                        }
                    },
                    Duration.ofSeconds(10));
            sim.runFor(Duration.ofSeconds(1)); // the last batch is off its queue
            long before = counting[0].queueReads.get();
            sim.runFor(Duration.ofSeconds(5)); // fifty flushes
            long read = counting[0].queueReads.get() - before;
            assertEquals(0, read, "queue entries read by fifty flushes with nothing due");

            map.set("o1", -1); // one write: the next flushes read it, and only it
            sim.await(
                    "the write stored",
                    () -> {
                        synchronized (store.rows) {
                            return Integer.valueOf(-1).equals(store.rows.get("o1"));
                        }
                    },
                    Duration.ofSeconds(5));
            assertEquals(0, counting[0].queueReads.get() - before, "queue entries read for one due write");
        }
    }

    /** A store that stays down: the warning comes back every period, with the size of the queue. */
    @Test
    void aStoreThatStaysDownIsReportedAgainAndAgain() {
        MapStore<String, Integer> store = new MapStore<>() {
            @Override
            public Integer load(String key) {
                return null;
            }

            @Override
            public void store(String key, Integer value) throws Exception {
                throw new java.io.IOException("database down");
            }

            @Override
            public void delete(String key) throws Exception {
                throw new java.io.IOException("database down");
            }
        };
        java.util.List<String> warnings = new java.util.concurrent.CopyOnWriteArrayList<>();
        java.util.logging.Logger logger =
                java.util.logging.Logger.getLogger("io.fginc.legio.internal.data.WriteBehind");
        java.util.logging.Handler handler = new java.util.logging.Handler() {
            @Override
            public void publish(java.util.logging.LogRecord record) {
                if (record.getLevel().intValue() >= java.util.logging.Level.WARNING.intValue()) {
                    warnings.add(record.getMessage());
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        logger.addHandler(handler);
        try (var sim = Simulation.builder(7)
                .nodes(c -> c.map("orders", behind(store, Duration.ofMillis(100))))
                .build()) {
            SimNode a = sim.start();
            LegioMap<String, Integer> map = a.map("orders");
            for (int i = 0; i < 5; i++) {
                map.set("o" + i, i);
            }
            sim.runFor(Duration.ofMinutes(10));
            assertTrue(warnings.size() >= 9 && warnings.size() <= 11, warnings.size() + " warnings: " + warnings);
            assertTrue(warnings.getLast().contains("5 write(s) kept queued"), warnings.getLast());
        } finally {
            logger.removeHandler(handler);
        }
    }
}
