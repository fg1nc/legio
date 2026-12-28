package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.MapInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;

/** {@code size()} and the storage report read the store's counters, not its entries. */
class StorageCountersSimulationTest {

    @Test
    void sizeAndTheStorageReportScanNothingWhenNoEntryCanExpire() {
        for (long seed : new long[] {1, 2, 3}) {
            AtomicInteger scans = new AtomicInteger();
            try (var sim = Simulation.builder(seed)
                    .nodes(b -> b.partitionCount(8)
                            .backupCount(1)
                            .partitionStore(n -> new ScanCounting(new InMemoryPartitionStore(n), scans)))
                    .build()) {
                SimNode a = sim.start(), b = sim.start();
                sim.awaitMembers(2, a, b);
                SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                var plain = a.<Integer, String>map("plain");
                for (int k = 0; k < 500; k++) plain.set(k, "value-" + k);
                plain.remove(0);
                scans.set(0);

                assertEquals(499, plain.size());
                assertTrue(!plain.isEmpty());
                ClusterInfo info = sim.result(a.clusterInfo(), Duration.ofSeconds(10));
                MapInfo stored = info.maps().stream()
                        .filter(m -> m.name().equals("plain"))
                        .findFirst()
                        .orElseThrow();
                assertEquals(499, stored.entries(), "seed " + seed);
                assertTrue(stored.bytes() > 499 * "value-".length(), "seed " + seed + ": " + stored.bytes());
                assertEquals(
                        stored.bytes(),
                        info.partitions().stream()
                                .mapToLong(p -> p.load().orElseThrow().bytes())
                                .sum());
                for (int i = 0; i < 50; i++) plain.get(7);
                var later = sim.result(b.clusterInfo(), Duration.ofSeconds(10));
                long[] deltas = later.partitions().stream()
                        .mapToLong(p -> p.load().orElseThrow().operations()
                                - info.partitions()
                                        .get(p.id())
                                        .load()
                                        .orElseThrow()
                                        .operations())
                        .sorted()
                        .toArray();
                assertEquals(0, deltas[deltas.length - 2]);
                assertEquals(50, deltas[deltas.length - 1]);
                for (var p : a.info().partitions()) {
                    assertEquals(
                            p.primary().orElseThrow().equals(a.member()),
                            p.load().isPresent());
                }
                assertEquals(0, scans.get(), "seed " + seed + ": scans for size() and the storage report");

                var expiring = a.<Integer, String>map("expiring");
                for (int k = 0; k < 10; k++) expiring.set(k, "short", Duration.ofSeconds(2));
                expiring.set(10, "kept");
                assertEquals(11, expiring.size());
                assertTrue(scans.get() > 0, "a map whose entries can expire is counted entry by entry");
                sim.runFor(Duration.ofSeconds(3));
                assertEquals(1, expiring.size(), "seed " + seed + ": the expired entries are not counted");
                assertEquals(499, plain.size());
            }
        }
    }

    /** A store counting the scans that size() and the storage report make. */
    private record ScanCounting(PartitionStore inner, AtomicInteger scans) implements PartitionStore {
        private static final StackWalker WALKER = StackWalker.getInstance();

        private void count() {
            if (WALKER.walk(frames -> frames.anyMatch(f ->
                    f.getMethodName().equals("handleScan") || f.getClassName().endsWith(".StorageStats")))) {
                scans.incrementAndGet();
            }
        }

        @Override
        public Versioned get(int partition, String map, byte[] key) {
            return inner.get(partition, map, key);
        }

        @Override
        public void put(int partition, String map, byte[] key, Versioned value) {
            inner.put(partition, map, key, value);
        }

        @Override
        public void forEach(int partition, Consumer<StoredEntry> action) {
            count();
            inner.forEach(partition, action);
        }

        @Override
        public void forEach(int partition, String map, Consumer<StoredEntry> action) {
            count();
            inner.forEach(partition, map, action);
        }

        @Override
        public void forEachVersion(int partition, Consumer<EntryVersion> action) {
            count();
            inner.forEachVersion(partition, action);
        }

        @Override
        public Set<String> maps(int partition) {
            return inner.maps(partition);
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
        public long estimatedBytes(int partition, String map) {
            return inner.estimatedBytes(partition, map);
        }

        @Override
        public int expiringCount(int partition, String map) {
            return inner.expiringCount(partition, map);
        }

        @Override
        public long liveBytes(int partition, String map) {
            return inner.liveBytes(partition, map);
        }
    }
}
