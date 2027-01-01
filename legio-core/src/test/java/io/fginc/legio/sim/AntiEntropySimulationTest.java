package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.Redundancy;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;

class AntiEntropySimulationTest {

    /** Ten rounds of two seconds, and one more. */
    private static final Duration VERIFY_PERIOD = Duration.ofSeconds(22);

    @Test
    void onlyDivergentRangesTravelAndConvergeWithoutARead() {
        List<PartitionStore> stores = new ArrayList<>();
        try (var sim = Simulation.builder(57)
                .nodes(b -> b.partitionCount(1)
                        .backupCount(1)
                        .antiEntropyInterval(Duration.ofSeconds(2))
                        .partitionStore(n -> {
                            var store = new InMemoryPartitionStore(n);
                            stores.add(store);
                            return store;
                        }))
                .build()) {
            SimNode a = sim.start(), b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            int i = a.node().partitions().isPrimary(0) ? 0 : 1;
            var primary = stores.get(i);
            var backup = stores.get(1 - i);
            var map = a.<Integer, String>map("m");
            for (int k = 0; k < 256; k++) map.set(k, "value-" + k);
            var serializer = a.node().serializer();
            List<Integer> sizes = new ArrayList<>();
            sim.network().observeRequests(bytes -> {
                if (ByteBuffer.wrap(bytes).getShort() == 36) sizes.add(bytes.length);
            });
            sim.runFor(Duration.ofSeconds(3));
            assertTrue(sizes.isEmpty());
            byte[] key = serializer.toBytes(3);
            // Changed behind the node's back: seen when the partition is rehashed whole, within
            // VERIFY_EVERY rounds of two seconds.
            backup.remove(0, "m", key);
            sim.runFor(VERIFY_PERIOD);
            assertArrayEquals(
                    serializer.toBytes("value-3"), backup.get(0, "m", key).value());
            assertEquals(1, sizes.size());
            assertTrue(sizes.getFirst() < 2048, "the whole partition would exceed 10 KiB");
            byte[] hidden = serializer.toBytes(86);
            primary.remove(0, "m", hidden);
            byte[] deleted = serializer.toBytes(92);
            backup.put(0, "m", deleted, backup.get(0, "m", deleted).asRemoved());
            Versioned original = primary.get(0, "m", key);
            backup.put(0, "m", key, new Versioned(new byte[] {1}, original.timestamp(), original.writer()));
            sim.runFor(VERIFY_PERIOD);
            assertTrue(primary.get(0, "m", deleted).removed());
            assertArrayEquals(
                    serializer.toBytes("value-86"), primary.get(0, "m", hidden).value());
            assertArrayEquals(original.value(), backup.get(0, "m", key).value());
            sizes.clear();
            sim.runFor(Duration.ofSeconds(4));
            assertTrue(sizes.isEmpty());
        }
    }

    @Test
    void zeroDisablesTheBackgroundExchange() {
        try (var sim = Simulation.builder(12)
                .nodes(b -> b.partitionCount(1).antiEntropyInterval(Duration.ZERO))
                .build()) {
            var a = sim.start();
            var b = sim.start();
            sim.awaitMembers(2, a, b);
            List<Integer> requests = new ArrayList<>();
            sim.network().observeRequests(bytes -> {
                if (ByteBuffer.wrap(bytes).getShort() == 34) requests.add(bytes.length);
            });
            sim.runFor(Duration.ofSeconds(35));
            assertTrue(requests.isEmpty());
        }
    }

    @Test
    void aRoundWithoutWritesReadsNoValue() {
        for (long seed : new long[] {3, 4, 5}) {
            AtomicInteger reads = new AtomicInteger();
            try (var sim = Simulation.builder(seed)
                    .nodes(b -> b.partitionCount(4)
                            .backupCount(1)
                            .antiEntropyInterval(Duration.ofSeconds(1))
                            .partitionStore(n -> new ReadCounting(
                                    new InMemoryPartitionStore(n), reads, new AtomicInteger(), new AtomicInteger())))
                    .build()) {
                SimNode a = sim.start(), b = sim.start();
                sim.awaitMembers(2, a, b);
                SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                var map = a.<Integer, String>map("m");
                int entries = 2000;
                for (int k = 0; k < entries; k++) map.set(k, "value-" + k);
                sim.runFor(Duration.ofSeconds(3));
                reads.set(0);
                // Nine rounds: at most one of them rehashes each partition whole, on both copies.
                sim.runFor(Duration.ofMillis(9_500));
                assertTrue(
                        reads.get() <= 2 * entries,
                        "seed " + seed + ": " + reads.get() + " values read for " + entries
                                + " entries in nine quiet rounds");
                assertEquals(entries, map.size());
            }
        }
    }

    /** Writes spread over every range cost a round nothing: only the partitions it reads whole are visited. */
    @Test
    void aRoundAfterWritesEverywhereVisitsNoEntry() {
        for (long seed : new long[] {3, 4, 5}) {
            var visits = new AtomicInteger();
            var compared = new AtomicInteger();
            try (var sim = Simulation.builder(seed)
                    .nodes(b -> b.partitionCount(20)
                            .backupCount(1)
                            .antiEntropyInterval(Duration.ofSeconds(1))
                            .partitionStore(n -> new ReadCounting(
                                    new InMemoryPartitionStore(n), new AtomicInteger(), visits, new AtomicInteger())))
                    .build()) {
                SimNode a = sim.start(), b = sim.start();
                sim.awaitMembers(2, a, b);
                SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                var map = a.<Integer, String>map("m");
                int entries = 2000;
                for (int k = 0; k < entries; k++) map.set(k, "value-" + k);
                sim.runFor(Duration.ofSeconds(3));
                sim.network().observeRequests(bytes -> {
                    if (ByteBuffer.wrap(bytes).getShort() == 34) compared.incrementAndGet();
                });
                visits.set(0);
                for (int round = 0; round < 10; round++) {
                    for (int k = 0; k < entries; k += 2) map.set(k, "round-" + round + "-" + k);
                    sim.runFor(Duration.ofSeconds(1));
                }
                // A round compares the twenty partitions, and reads a tenth of them whole, on both copies.
                int rounds = compared.get() / 20;
                assertTrue(rounds >= 10, rounds + " rounds");
                assertTrue(
                        visits.get() <= 2 * rounds * 2 * entries / 10,
                        "seed " + seed + ": " + visits.get() + " entries visited in " + rounds + " rounds, for twice "
                                + entries + " entries with writes everywhere");
            }
        }
    }

    /** The reads and writes of a partition wait for a slice of it, not for the whole comparison. */
    @Test
    void theComparisonNeverVisitsAWholeLargePartitionAtOnce() {
        var visits = new AtomicInteger();
        var largest = new AtomicInteger();
        try (var sim = Simulation.builder(8)
                .nodes(b -> b.partitionCount(1)
                        .backupCount(1)
                        .antiEntropyInterval(Duration.ofSeconds(1))
                        .partitionStore(n ->
                                new ReadCounting(new InMemoryPartitionStore(n), new AtomicInteger(), visits, largest)))
                .build()) {
            SimNode a = sim.start(), b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var map = a.<Integer, String>map("m");
            for (int k = 0; k < 5_000; k++) map.set(k, "value-" + k);
            visits.set(0);
            largest.set(0);
            sim.runFor(Duration.ofSeconds(12)); // at least one round that reads the partition whole
            assertTrue(visits.get() >= 2 * 5_000, "both copies were read: " + visits.get());
            assertTrue(largest.get() <= 1_000, largest.get() + " entries visited in one go");
        }
    }

    /**
     * A store counting what the comparison of copies reads from it: values, entries visited, and the most
     * entries visited in one call.
     */
    private record ReadCounting(PartitionStore inner, AtomicInteger reads, AtomicInteger visits, AtomicInteger largest)
            implements PartitionStore {
        private static final StackWalker WALKER = StackWalker.getInstance();

        private static boolean comparing() {
            return WALKER.walk(frames -> frames.anyMatch(f -> f.getClassName().endsWith(".AntiEntropy")));
        }

        private Consumer<EntryVersion> counting(Consumer<EntryVersion> action) {
            if (!comparing()) return action;
            var visited = new AtomicInteger();
            return v -> {
                visits.incrementAndGet();
                largest.accumulateAndGet(visited.incrementAndGet(), Math::max);
                action.accept(v);
            };
        }

        @Override
        public Versioned get(int partition, String map, byte[] key) {
            if (comparing()) reads.incrementAndGet();
            return inner.get(partition, map, key);
        }

        @Override
        public long forEachVersion(int partition, String map, long cursor, int limit, Consumer<EntryVersion> action) {
            return inner.forEachVersion(partition, map, cursor, limit, counting(action));
        }

        @Override
        public int removedCount(int partition, String map) {
            return inner.removedCount(partition, map);
        }

        @Override
        public void put(int partition, String map, byte[] key, Versioned value) {
            inner.put(partition, map, key, value);
        }

        @Override
        public void forEach(int partition, Consumer<StoredEntry> action) {
            inner.forEach(partition, action);
        }

        @Override
        public void forEach(int partition, String map, Consumer<StoredEntry> action) {
            inner.forEach(partition, map, action);
        }

        @Override
        public Set<String> maps(int partition) {
            return inner.maps(partition);
        }

        @Override
        public void forEachVersion(int partition, Consumer<EntryVersion> action) {
            inner.forEachVersion(partition, counting(action));
        }

        @Override
        public void removeIf(int partition, Predicate<StoredEntry> filter) {
            inner.removeIf(partition, filter);
        }

        @Override
        public void removeMap(int partition, String map) {
            inner.removeMap(partition, map);
        }

        @Override
        public void clear(int partition) {
            inner.clear(partition);
        }

        @Override
        public boolean isEmpty(int partition) {
            return inner.isEmpty(partition);
        }

        @Override
        public void touch(int partition, String map, byte[] key, long millis) {
            inner.touch(partition, map, key, millis);
        }

        @Override
        public EntryAccess access(int partition, String map, byte[] key) {
            return inner.access(partition, map, key);
        }

        @Override
        public int liveCount(int partition, String map) {
            return inner.liveCount(partition, map);
        }

        @Override
        public int expiringCount(int partition, String map) {
            return inner.expiringCount(partition, map);
        }
    }
}
