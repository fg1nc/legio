package io.fginc.legio.internal.partition;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoreFullException;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;

/** The digests kept with each write are those of the entries, whatever happens to the store. */
class TrackedDigestsTest {

    private static byte[] key(int i) {
        return ("key-" + i).getBytes(StandardCharsets.UTF_8);
    }

    private static Versioned value(int size, long timestamp) {
        return new Versioned(new byte[size], timestamp, "w");
    }

    /** A heap store that can refuse a write, miss entries in a pass as one that moves them, or not count. */
    private static final class Probe implements PartitionStore {
        final InMemoryPartitionStore inner = new InMemoryPartitionStore(1);
        boolean full;
        boolean uncounted;
        int passesMissingEntries;
        int largestRead;
        long largestValues;
        long valuesSinceRead;

        @Override
        public Versioned get(int partition, String map, byte[] key) {
            Versioned value = inner.get(partition, map, key);
            if (value != null && !value.removed()) {
                valuesSinceRead += value.value().length;
                largestValues = Math.max(largestValues, valuesSinceRead);
            }
            return value;
        }

        @Override
        public EntryVersion version(int partition, String map, byte[] key) {
            return inner.version(partition, map, key);
        }

        @Override
        public void put(int partition, String map, byte[] key, Versioned value) {
            if (full) throw new StoreFullException("full");
            inner.put(partition, map, key, value);
        }

        @Override
        public void remove(int partition, String map, byte[] key) {
            inner.remove(partition, map, key);
        }

        @Override
        public long forEachVersion(int partition, String map, long cursor, int limit, Consumer<EntryVersion> action) {
            int[] read = {0};
            long next = inner.forEachVersion(partition, map, cursor, limit, v -> {
                if (passesMissingEntries == 0 || ++read[0] % 7 != 0) action.accept(v);
                else read[0]++;
            });
            largestRead = Math.max(largestRead, read[0]);
            if (next == 0 && passesMissingEntries > 0) passesMissingEntries--;
            return next;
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
        public int liveCount(int partition, String map) {
            return inner.liveCount(partition, map);
        }

        @Override
        public int removedCount(int partition, String map) {
            return uncounted ? -1 : inner.removedCount(partition, map);
        }
    }

    private final Probe probe = new Probe();
    private final TrackedStore store = new TrackedStore(probe, 1);

    private void fill(int entries) {
        for (int i = 0; i < entries; i++) store.put(0, i % 3 == 0 ? "a" : "b", key(i), value(i % 50, i + 1));
    }

    /** One change of any kind, a refused write included. */
    private void change(SplittableRandom random, long timestamp) {
        String map = random.nextBoolean() ? "a" : "b";
        byte[] key = key(random.nextInt(4_000));
        Versioned value = random.nextInt(4) == 0
                ? new Versioned(null, timestamp, "w" + random.nextInt(3))
                : new Versioned(
                        new byte[random.nextInt(60)],
                        timestamp,
                        "w" + random.nextInt(3),
                        random.nextInt(3) == 0 ? new Expiry(timestamp + 1, random.nextInt(2)) : Expiry.NONE);
        switch (random.nextInt(100)) {
            case 0 -> store.removeMap(0, "a");
            case 1 -> store.removeIf(0, e -> e.key().length == 5);
            case 2 -> {
                if (random.nextInt(5) == 0) store.clear(0);
            }
            case 3, 4, 5 -> {
                probe.full = true;
                assertThrows(StoreFullException.class, () -> store.put(0, map, key, value));
                probe.full = false;
            }
            case 6, 7, 8 -> {
                Runnable refused = () -> {
                    throw new IllegalStateException("journal");
                };
                assertThrows(IllegalStateException.class, () -> store.putAfter(0, map, key, value, refused));
            }
            case 9, 10, 11, 12 -> store.putAfter(0, map, key, value, () -> {});
            default -> {
                if (random.nextInt(4) == 0) store.remove(0, map, key);
                else store.put(0, map, key, value);
            }
        }
    }

    private void assertExact(String message) {
        byte[] known = store.digests(0);
        if (known != null) assertArrayEquals(DigestChecks.compute(store, 0), known, message);
    }

    @Test
    void theDigestsFollowEveryChange() {
        for (int seed = 0; seed < 20; seed++) {
            var random = new SplittableRandom(seed);
            int known = 0;
            for (int i = 0; i < 3_000; i++) {
                if (store.digests(0) == null) DigestChecks.scan(store, 0, false, () -> {});
                else known++;
                change(random, i + 1);
                if (i % 10 == 0) assertExact("seed " + seed + ", change " + i);
            }
            assertTrue(known > 2_500, "the digests are mostly known, not computed again: " + known);
            assertEquals(0, store.corrections(), "seed " + seed);
        }
    }

    @Test
    void aScanCutByWritesEndsWithThePartitionAsItIs() {
        for (int seed = 0; seed < 40; seed++) {
            var random = new SplittableRandom(seed);
            long[] clock = {10_000};
            store.clear(0);
            fill(3_000);
            probe.passesMissingEntries = seed % 3;
            boolean values = seed % 2 == 0;
            int[] left = {60}; // steps with writes in between, then the scan catches up
            var found = DigestChecks.scan(store, 0, values, () -> {
                if (left[0]-- <= 0) return;
                for (int i = random.nextInt(40); i > 0; i--) change(random, clock[0]++);
            });
            assertTrue(found.reads() > 3, "cut in slices: " + found.reads());
            assertArrayEquals(DigestChecks.compute(store, 0), found.digests(), "seed " + seed);
            if (values) assertArrayEquals(DigestChecks.leaves(store, 0), found.leaves(), "seed " + seed);
            for (int i = 0; i < 200; i++) change(random, clock[0]++);
            assertExact("writes after the scan, seed " + seed);
        }
    }

    /** Writes that never stop cannot keep a scan going: it ends in one call. */
    @Test
    void aScanEndsWhileThePartitionNeverStopsChanging() {
        fill(5_000);
        long[] clock = {10_000};
        var found = DigestChecks.scan(store, 0, true, () -> {
            for (int i = 0; i < 50; i++) store.put(0, "b", key((int) (clock[0] % 5_000)), value(8, clock[0]++));
        });
        assertArrayEquals(DigestChecks.compute(store, 0), found.digests());
        assertArrayEquals(DigestChecks.leaves(store, 0), found.leaves());
    }

    @Test
    void aStoreThatDoesNotCountItsEntriesIsReadInOneCall() {
        fill(5_000);
        probe.uncounted = true;
        var found = DigestChecks.scan(store, 0, true, () -> {});
        assertEquals(1, found.reads());
        assertArrayEquals(DigestChecks.compute(store, 0), found.digests());
        store.put(0, "b", key(1), value(1, 9_999));
        assertExact("a write");
    }

    @Test
    void oneHoldOfTheLockReadsASliceOnly() {
        for (int i = 0; i < 40; i++) store.put(0, "large", key(i), value(300_000, i + 1));
        fill(10_000);
        probe.valuesSinceRead = 0;
        probe.largestValues = 0;
        DigestChecks.scan(store, 0, true, () -> probe.valuesSinceRead = 0);
        assertTrue(probe.largestRead <= PartitionScan.STEP, probe.largestRead + " entries at once");
        assertTrue(probe.largestValues <= PartitionScan.STEP_BYTES + 300_000, probe.largestValues + " bytes at once");
    }

    /** What changes in the store without going through it is found and put right. */
    @Test
    void aDigestThatNoLongerMatchesIsPutRight() {
        fill(1_000);
        DigestChecks.scan(store, 0, false, () -> {});
        // As many entries as before, one of them changed: only reading them tells.
        probe.inner.put(0, "b", key(1), value(3, 77_777));
        byte[] wrong = store.digests(0);
        assertNotNull(wrong);
        assertFalse(Arrays.equals(wrong, DigestChecks.compute(store, 0)));
        DigestChecks.scan(store, 0, true, () -> {});
        assertExact("after the scan");
        assertEquals(1, store.corrections());
        // An entry less: the count tells at once.
        probe.inner.remove(0, "b", key(1));
        assertNull(store.digests(0));
        assertEquals(2, store.corrections());
    }

    @Test
    void theOrderIsIrrelevantAndEveryFieldOfTheVersionCounts() {
        var v = new Versioned(new byte[] {1}, 4, "node");
        var a = EntryVersion.of(new StoredEntry("a", new byte[] {0}, v));
        var b = EntryVersion.of(new StoredEntry("a", new byte[] {1}, v));
        byte[] base = DigestChecks.of(List.of(a, b));
        assertArrayEquals(base, DigestChecks.of(List.of(b, a)));
        List<EntryVersion> changes = new ArrayList<>();
        for (var change : List.of(
                v.asRemoved(),
                new Versioned(v.value(), 5, "node"),
                new Versioned(v.value(), 4, "peer"),
                new Versioned(v.value(), 4, "node", new Expiry(123, 0)),
                new Versioned(v.value(), 4, "node", new Expiry(0, 123)))) {
            changes.add(EntryVersion.of(new StoredEntry(a.map(), a.key(), change)));
        }
        for (var change : changes) {
            assertEquals(
                    List.of(MerkleTree.range(a.map(), a.key())),
                    MerkleTree.differences(base, DigestChecks.of(List.of(change, b))));
        }
        assertEquals(
                List.of(MerkleTree.range(a.map(), a.key())), MerkleTree.differences(base, DigestChecks.of(List.of(b))));
    }
}
