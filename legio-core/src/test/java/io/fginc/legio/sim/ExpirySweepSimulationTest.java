package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Redundancy;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * The background purge reads only maps with something to purge, and holds a partition lock for a
 * bounded number of entries.
 */
class ExpirySweepSimulationTest {

    /** Entries the purge may examine per hold of a partition lock ({@code MapService.EXPIRY_CHUNK}). */
    private static final int CHUNK = 1_000;

    @Test
    void anIdleStoreWithNothingToPurgeIsNotRead() {
        for (long seed : new long[] {1, 2, 3}) {
            Sweeps sweeps = new Sweeps();
            List<PartitionStore> stores = new CopyOnWriteArrayList<>();
            try (var sim = Simulation.builder(seed)
                    .nodes(b -> b.partitionCount(8)
                            .backupCount(1)
                            .tombstoneTtl(Duration.ofSeconds(5))
                            .partitionStore(n -> {
                                PartitionStore inner = new InMemoryPartitionStore(n);
                                stores.add(inner);
                                return new SweepCounting(inner, sweeps);
                            }))
                    .build()) {
                SimNode a = sim.start(), b = sim.start();
                sim.awaitMembers(2, a, b);
                SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                var plain = a.<Integer, String>map("plain");
                for (int k = 0; k < 2_000; k++) plain.set(k, "value-" + k);
                for (int k = 0; k < 200; k++) plain.delete(k);

                // removal markers are looked at until they are old enough to go
                sim.runFor(Duration.ofSeconds(10));
                assertEquals(0, removed(stores, 8, "plain"), "seed " + seed + ": removal markers purged");
                assertEquals(1_800, plain.size());

                sweeps.examined.set(0);
                sim.runFor(Duration.ofSeconds(10));
                assertEquals(0, sweeps.examined.get(), "seed " + seed + ": entries the idle purge read");
            }
        }
    }

    @Test
    void aLargePartitionIsPurgedAFewEntriesAtATime() {
        for (long seed : new long[] {1, 2, 3}) {
            Sweeps sweeps = new Sweeps();
            List<PartitionStore> stores = new CopyOnWriteArrayList<>();
            try (var sim = Simulation.builder(seed)
                    .nodes(b -> b.partitionCount(2)
                            .tombstoneTtl(Duration.ofSeconds(3))
                            .partitionStore(n -> {
                                PartitionStore inner = new InMemoryPartitionStore(n);
                                stores.add(inner);
                                return new SweepCounting(inner, sweeps);
                            }))
                    .build()) {
                SimNode a = sim.start();
                sim.awaitMembers(1, a);
                var expiring = a.<Integer, String>map("expiring");
                var kept = a.<Integer, String>map("kept");
                for (int k = 0; k < 6_000; k++) expiring.set(k, "short", Duration.ofSeconds(2));
                for (int k = 0; k < 100; k++) kept.set(k, "kept");

                sim.runFor(Duration.ofSeconds(15));
                assertNull(expiring.get(1));
                assertEquals(0, expiring.size());
                assertEquals(100, kept.size());
                assertEquals(0, removed(stores, 2, "expiring"), "seed " + seed + ": everything purged");
                assertEquals(0, live(stores, 2, "expiring"), "seed " + seed);
                assertTrue(
                        sweeps.largest.get() <= CHUNK,
                        "seed " + seed + ": entries examined under one lock: " + sweeps.largest.get());
            }
        }
    }

    /**
     * Entries idle past their limit and written longer than {@code tombstoneTtl} ago: the primary
     * drops them without a removal marker, and so does the backup it tells, rather than keep a
     * marker its primary does not have until its own purge.
     */
    @Test
    void anOldEntryIdleTooLongLeavesNoMarkerOnTheBackup() {
        for (long seed : new long[] {1, 2}) {
            List<PartitionStore> stores = new CopyOnWriteArrayList<>();
            try (var sim = Simulation.builder(seed)
                    .nodes(b -> b.partitionCount(8)
                            .backupCount(1)
                            .tombstoneTtl(Duration.ofSeconds(2))
                            .map(
                                    "idle",
                                    io.fginc.legio.MapConfig.builder()
                                            .maxIdle(Duration.ofSeconds(5))
                                            .build())
                            .partitionStore(n -> {
                                PartitionStore inner = new InMemoryPartitionStore(n);
                                stores.add(inner);
                                return inner;
                            }))
                    .build()) {
                SimNode a = sim.start(), b = sim.start();
                sim.awaitMembers(2, a, b);
                SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                var idle = a.<Integer, String>map("idle");
                for (int k = 0; k < 500; k++) idle.set(k, "v" + k);
                int markers = 0;
                for (int step = 0; step < 150; step++) {
                    sim.runFor(Duration.ofMillis(100));
                    markers = Math.max(markers, removed(stores, 8, "idle"));
                }
                assertEquals(0, live(stores, 8, "idle"), "seed " + seed + ": every entry expired");
                assertEquals(0, markers, "seed " + seed + ": most removal markers seen at once");
            }
        }
    }

    /**
     * A million entries that stay, a hundred that expire halfway through a round of the purge: those it
     * has already passed go in the next round, no more than a round after their end.
     */
    @Test
    void aFewExpiredEntriesOfALargeMapGoWithinOneRound() {
        List<PartitionStore> stores = new CopyOnWriteArrayList<>();
        try (var sim = oneLargeMember(stores)) {
            SimNode a = sim.start();
            sim.awaitMembers(1, a);
            PartitionStore store = stores.getFirst();
            int stay = 1_000_000;
            Versioned value = new Versioned(new byte[1], sim.scheduler().clock().millis() << 16, "writer");
            for (int k = 0; k < stay; k++) {
                store.put(k % PARTITIONS, "large", key(k), value);
            }
            var large = a.<String, String>map("large");
            for (int k = 0; k < 100; k++) large.set("short-" + k, "short", Duration.ofSeconds(15));

            sim.runFor(Duration.ofSeconds(10));
            long lag = a.memberApi().expiryLag().toMillis();
            assertTrue(lag >= 8_000, "the lag grows with the round: " + lag);

            sim.runFor(Duration.ofSeconds(24));
            lag = a.memberApi().expiryLag().toMillis();
            assertTrue(lag >= 25_000 && lag <= ROUND_MILLIS, "lag after a whole round: " + lag);

            sim.runFor(Duration.ofMillis(15_000 + ROUND_MILLIS).minusSeconds(34));
            assertEquals(stay, live(stores, PARTITIONS, "large"), "only the entries that stay are left");
            assertEquals(0, removed(stores, PARTITIONS, "large"));
        }
    }

    /** New keys that live a second come at twice the pace of a small member's purge: they do not pile up. */
    @Test
    void expiredEntriesDoNotPileUpWhateverTheRateOfTheWrites() {
        List<PartitionStore> stores = new CopyOnWriteArrayList<>();
        try (var sim = oneLargeMember(stores)) {
            SimNode a = sim.start();
            sim.awaitMembers(1, a);
            PartitionStore store = stores.getFirst();
            int rate = 20_000;
            int most = 0;
            for (int second = 0; second < 120; second++) {
                long now = sim.scheduler().clock().millis();
                Versioned value = new Versioned(new byte[1], now << 16, "writer", new Expiry(now + 1_000, 0));
                for (int k = 0; k < rate; k++) {
                    store.put(k % PARTITIONS, "pass", key(second * rate + k), value);
                }
                sim.runFor(Duration.ofSeconds(1));
                most = Math.max(most, live(stores, PARTITIONS, "pass") + removed(stores, PARTITIONS, "pass"));
            }
            // everything expires between two visits: a round lasts twice as long, half full on average
            assertTrue(most <= rate * 40, "most entries held at once, of " + 120 * rate + " written: " + most);

            sim.runFor(Duration.ofMillis(2 * ROUND_MILLIS));
            assertEquals(0, live(stores, PARTITIONS, "pass"));
            assertEquals(0, removed(stores, PARTITIONS, "pass"));
            long lag = a.memberApi().expiryLag().toMillis();
            assertTrue(lag <= 2_000, "the lag goes back down once nothing is left: " + lag);
        }
    }

    private static final int PARTITIONS = 8;

    /** Longest round of the purge: what it aims at ({@code MapService.EXPIRY_ROUND_MILLIS}) and a tenth more. */
    private static final int ROUND_MILLIS = 33_000;

    private static Simulation oneLargeMember(List<PartitionStore> stores) {
        return Simulation.builder(1)
                .nodes(b -> b.partitionCount(PARTITIONS)
                        .tombstoneTtl(Duration.ofSeconds(1))
                        .partitionStore(n -> {
                            PartitionStore store = new InMemoryPartitionStore(n);
                            stores.add(store);
                            return store;
                        }))
                .build();
    }

    private static byte[] key(int k) {
        return ByteBuffer.allocate(Integer.BYTES).putInt(k).array();
    }

    /** The removal markers of {@code map} in every store, over {@code partitions} partitions. */
    private static int removed(List<PartitionStore> stores, int partitions, String map) {
        return stores.stream()
                .mapToInt(s -> IntStream.range(0, partitions)
                        .map(p -> s.removedCount(p, map))
                        .sum())
                .sum();
    }

    /** The live entries of {@code map} in every store. */
    private static int live(List<PartitionStore> stores, int partitions, String map) {
        return stores.stream()
                .mapToInt(s -> IntStream.range(0, partitions)
                        .map(p -> s.liveCount(p, map))
                        .sum())
                .sum();
    }

    /** What the purge read: entries in all, and most in one call (one call per lock hold). */
    private static final class Sweeps {
        final AtomicInteger examined = new AtomicInteger();
        final AtomicInteger largest = new AtomicInteger();
    }

    /** A store counting the entries the background purge reads. */
    private record SweepCounting(PartitionStore inner, Sweeps sweeps) implements PartitionStore {
        private static final StackWalker WALKER = StackWalker.getInstance();

        private static boolean purging() {
            return WALKER.walk(frames -> frames.anyMatch(f -> f.getClassName().endsWith(".MapService")
                    && f.getMethodName().startsWith("expire")));
        }

        private <T> Consumer<T> counted(Consumer<T> action, int[] calls) {
            if (!purging()) {
                return action;
            }
            return v -> {
                calls[0]++;
                action.accept(v);
            };
        }

        private void record(int[] calls) {
            sweeps.examined.addAndGet(calls[0]);
            sweeps.largest.accumulateAndGet(calls[0], Math::max);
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
            int[] calls = {0};
            inner.forEach(partition, counted(action, calls));
            record(calls);
        }

        @Override
        public void forEach(int partition, String map, Consumer<StoredEntry> action) {
            int[] calls = {0};
            inner.forEach(partition, map, counted(action, calls));
            record(calls);
        }

        @Override
        public void forEachVersion(int partition, Consumer<EntryVersion> action) {
            int[] calls = {0};
            inner.forEachVersion(partition, counted(action, calls));
            record(calls);
        }

        @Override
        public long forEachVersion(int partition, String map, long cursor, int limit, Consumer<EntryVersion> action) {
            int[] calls = {0};
            long next = inner.forEachVersion(partition, map, cursor, limit, counted(action, calls));
            record(calls);
            return next;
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
        public void remove(int partition, String map, byte[] key) {
            inner.remove(partition, map, key);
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

        @Override
        public int removedCount(int partition, String map) {
            return inner.removedCount(partition, map);
        }

        @Override
        public long liveBytes(int partition, String map) {
            return inner.liveBytes(partition, map);
        }

        @Override
        public long estimatedBytes(int partition, String map) {
            return inner.estimatedBytes(partition, map);
        }
    }
}
