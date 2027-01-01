package io.fginc.legio.testing;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The behavior every {@link PartitionStore} must have, as JUnit tests. To check a store, extend this
 * class and create the store in {@link #create(int)}:
 *
 * <pre>{@code
 * class MyStoreContractTest extends PartitionStoreContract {
 *     protected PartitionStore create(int partitions) {
 *         return new MyStore(partitions);
 *     }
 * }
 * }</pre>
 *
 * A store that implements {@link AutoCloseable} is closed after each test. A store that keeps no
 * access record ({@link PartitionStore#touch} does nothing) overrides {@link #recordsAccess()}.
 */
public abstract class PartitionStoreContract {

    /** Partitions of the store under test. */
    protected static final int PARTITIONS = 3;

    /** The store under test, created before each test. */
    protected PartitionStore store;

    /** A new, empty store of {@code partitions} partitions. */
    protected abstract PartitionStore create(int partitions) throws Exception;

    /** Whether {@link PartitionStore#touch} records reads; default true. */
    protected boolean recordsAccess() {
        return true;
    }

    @BeforeEach
    void createStore() throws Exception {
        store = create(PARTITIONS);
    }

    @AfterEach
    void closeStore() throws Exception {
        if (store instanceof AutoCloseable closeable) {
            closeable.close();
        }
    }

    // ---------------------------------------------------------------- helpers

    /** Encodes a test key as UTF-8 bytes. */
    protected static byte[] key(String text) {
        return text.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    /** Creates a live test value with a writer chosen deterministically from the timestamp. */
    protected static Versioned value(String text, long timestamp) {
        return new Versioned(key(text), timestamp, "member-" + (timestamp % 3));
    }

    /** Creates a removal marker at the given logical timestamp. */
    protected static Versioned marker(long timestamp) {
        return new Versioned(null, timestamp, "member-x");
    }

    /** Same value bytes, timestamp, writer and expiry. */
    protected static void assertSameVersion(Versioned expected, Versioned actual) {
        assertNotNull(actual, "missing entry");
        assertEquals(expected.removed(), actual.removed(), "removed");
        assertArrayEquals(expected.value(), actual.value(), "value");
        assertEquals(expected.timestamp(), actual.timestamp(), "timestamp");
        assertEquals(expected.writer(), actual.writer(), "writer");
        assertEquals(expected.expiry(), actual.expiry(), "expiry");
    }

    private static String text(byte[] bytes) {
        return HexFormat.of().formatHex(bytes);
    }

    /** map/key in hex to the entry, from {@link PartitionStore#forEach(int, java.util.function.Consumer)}. */
    private Map<String, Versioned> contents(int partition) {
        Map<String, Versioned> all = new TreeMap<>();
        store.forEach(partition, e -> {
            Versioned previous = all.put(e.map() + "/" + text(e.key()), e.value());
            assertNull(previous, "listed twice: " + e.map() + "/" + text(e.key()));
        });
        return all;
    }

    // ---------------------------------------------------------------- reads and writes

    @Test
    void anAbsentKeyReadsAsNull() {
        assertNull(store.get(0, "m", key("a")));
        store.put(0, "m", key("a"), value("1", 1));
        assertNull(store.get(0, "m", key("b")));
        assertNull(store.get(0, "other", key("a")));
        assertNull(store.get(1, "m", key("a")));
    }

    @Test
    void aStoredVersionComesBackWhole() {
        Versioned v = new Versioned(key("value"), 123_456L << 16 | 7, "writer-1", new Expiry(99_000, 5_000));
        store.put(0, "m", key("a"), v);
        assertSameVersion(v, store.get(0, "m", key("a")));
        Versioned replaced = new Versioned(new byte[0], 2, "writer-2");
        store.put(0, "m", key("a"), replaced);
        assertSameVersion(replaced, store.get(0, "m", key("a")));
    }

    @Test
    void keysAreComparedByTheirBytes() {
        store.put(0, "m", new byte[] {1}, value("one", 1));
        store.put(0, "m", new byte[] {1, 0}, value("one-zero", 2));
        store.put(0, "m", new byte[0], value("empty", 3));
        assertSameVersion(value("one", 1), store.get(0, "m", new byte[] {1}));
        assertSameVersion(value("one-zero", 2), store.get(0, "m", new byte[] {1, 0}));
        assertSameVersion(value("empty", 3), store.get(0, "m", new byte[0]));
        store.put(0, "m", new byte[] {1}, value("again", 4));
        assertEquals(3, store.liveCount(0, "m"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 7, 8, 9, 1000, 200_000, 300_000, 2_000_000})
    void valuesOfAnySizeRoundTrip(int size) {
        byte[] bytes = new byte[size];
        new SplittableRandom(size).nextBytes(bytes);
        Versioned v = new Versioned(bytes, 5, "w");
        store.put(1, "m", key("big"), v);
        store.put(1, "m", key("small"), value("s", 6));
        assertSameVersion(v, store.get(1, "m", key("big")));
        store.put(1, "m", key("big"), value("now small", 7));
        assertSameVersion(value("now small", 7), store.get(1, "m", key("big")));
        store.put(1, "m", key("big"), v);
        assertSameVersion(v, store.get(1, "m", key("big")));
        assertSameVersion(value("s", 6), store.get(1, "m", key("small")));
    }

    @Test
    void removalMarkersAreKeptListedAndNotCounted() {
        store.put(0, "m", key("a"), value("1", 1));
        store.put(0, "m", key("a"), marker(2));
        Versioned read = store.get(0, "m", key("a"));
        assertTrue(read.removed());
        assertEquals(2, read.timestamp());
        assertEquals(Expiry.NONE, read.expiry());
        assertEquals(0, store.liveCount(0, "m"));
        assertEquals(Set.of("m"), store.maps(0));
        assertFalse(store.isEmpty(0));
        assertEquals(1, contents(0).size());
        assertEquals(List.of(), store.sample(0, "m", 5, new SplittableRandom(1)));
        store.put(0, "m", key("a"), value("3", 3));
        assertEquals(1, store.liveCount(0, "m"));
    }

    @Test
    void removeForgetsTheEntryWithoutMarker() {
        store.put(0, "m", key("a"), value("1", 1));
        store.put(0, "m", key("b"), value("2", 2));
        store.remove(0, "m", key("a"));
        store.remove(0, "m", key("never"));
        store.remove(0, "none", key("a"));
        assertNull(store.get(0, "m", key("a")));
        assertEquals(1, store.liveCount(0, "m"));
        store.remove(0, "m", key("b"));
        assertTrue(store.isEmpty(0));
        assertEquals(Set.of(), store.maps(0));
        assertEquals(0, store.estimatedBytes(0, "m"));
    }

    // ---------------------------------------------------------------- access records

    @Test
    void touchRecordsReadsAndAReplacementKeepsThem() {
        if (!recordsAccess()) {
            return;
        }
        store.touch(0, "m", key("a"), 50);
        assertEquals(EntryAccess.NONE, store.access(0, "m", key("a")));
        store.put(0, "m", key("a"), value("1", 1));
        assertEquals(EntryAccess.NONE, store.access(0, "m", key("a")));
        store.touch(0, "m", key("a"), 100);
        store.touch(0, "m", key("a"), 90);
        assertEquals(new EntryAccess(100, 2), store.access(0, "m", key("a")));
        // Same size, larger, much smaller, removal marker: the record stays.
        store.put(0, "m", key("a"), value("2", 2));
        store.put(0, "m", key("a"), new Versioned(new byte[5000], 3, "w"));
        assertEquals(new EntryAccess(100, 2), store.access(0, "m", key("a")));
        store.put(0, "m", key("a"), value("4", 4));
        store.put(0, "m", key("a"), marker(5));
        assertEquals(new EntryAccess(100, 2), store.access(0, "m", key("a")));
        store.remove(0, "m", key("a"));
        assertEquals(EntryAccess.NONE, store.access(0, "m", key("a")));
    }

    // ---------------------------------------------------------------- scans

    @Test
    void forEachListsEveryMapOfThePartitionWithMarkers() {
        store.put(0, "m", key("a"), value("1", 1));
        store.put(0, "m", key("b"), marker(2));
        store.put(0, "n", key("a"), value("3", 3));
        store.put(1, "m", key("c"), value("4", 4));
        Map<String, Versioned> all = contents(0);
        assertEquals(Set.of("m/" + text(key("a")), "m/" + text(key("b")), "n/" + text(key("a"))), all.keySet());
        assertSameVersion(value("3", 3), all.get("n/" + text(key("a"))));
        List<String> ofM = new ArrayList<>();
        store.forEach(
                0, "m", e -> ofM.add(e.map() + "/" + new String(e.key(), java.nio.charset.StandardCharsets.UTF_8)));
        assertEquals(Set.of("m/a", "m/b"), new HashSet<>(ofM));
        assertEquals(2, ofM.size());
        store.forEach(0, "none", e -> {
            throw new AssertionError("no entry expected");
        });
    }

    @Test
    void theScanActionMayReadTheSamePartition() {
        for (int i = 0; i < 50; i++) {
            store.put(2, "m", key("k" + i), value("v" + i, i + 1));
            store.touch(2, "m", key("k" + i), 1000 + i);
        }
        int[] seen = {0};
        store.forEach(2, "m", e -> {
            assertSameVersion(e.value(), store.get(2, "m", e.key()));
            store.access(2, "m", e.key());
            seen[0]++;
        });
        store.forEachVersion(2, v -> {
            assertNotNull(store.get(2, v.map(), v.key()));
            seen[0]++;
        });
        store.forEach(2, e -> seen[0]++);
        assertEquals(150, seen[0]);
    }

    @Test
    void forEachVersionDescribesEachEntryWithoutItsValue() throws NoSuchAlgorithmException {
        Versioned live = new Versioned(key("hello"), 77, "w1", new Expiry(500, 20));
        store.put(1, "m", key("a"), live);
        store.put(1, "n", key("b"), marker(78));
        Map<String, EntryVersion> versions = new HashMap<>();
        store.forEachVersion(
                1, v -> versions.put(v.map() + "/" + new String(v.key(), java.nio.charset.StandardCharsets.UTF_8), v));
        assertEquals(Set.of("m/a", "n/b"), versions.keySet());
        EntryVersion a = versions.get("m/a");
        assertEquals(77, a.timestamp());
        assertEquals("w1", a.writer());
        assertEquals(new Expiry(500, 20), a.expiry());
        assertFalse(a.removed());
        assertEquals(5, a.length());
        if (a.digest() != null) {
            assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(key("hello")), a.digest());
        }
        EntryVersion b = versions.get("n/b");
        assertTrue(b.removed());
        assertEquals(0, b.length());
        assertNull(b.digest());
        assertEquals(Expiry.NONE, b.expiry());
    }

    @Test
    void theVersionOfAnEntryIsTheOneAPassGives() {
        store.put(1, "m", key("a"), new Versioned(key("hello"), 77, "w1", new Expiry(500, 20)));
        store.put(1, "m", key("b"), marker(78));
        store.put(1, "n", key("a"), value("", 79));
        assertNull(store.version(1, "m", key("c")));
        assertNull(store.version(1, "none", key("a")));
        assertNull(store.version(0, "m", key("a")));
        int[] seen = {0};
        store.forEachVersion(1, v -> {
            EntryVersion one = store.version(1, v.map(), v.key());
            assertEquals(v.map(), one.map());
            assertArrayEquals(v.key(), one.key());
            assertEquals(v.timestamp(), one.timestamp());
            assertEquals(v.writer(), one.writer());
            assertEquals(v.expiry(), one.expiry());
            assertEquals(v.removed(), one.removed());
            assertEquals(v.length(), one.length());
            seen[0]++;
        });
        assertEquals(3, seen[0]);
        store.remove(1, "m", key("a"));
        assertNull(store.version(1, "m", key("a")));
    }

    @Test
    void aPassOverAMapEndsWhileItChangesAndCountsItsRemovalMarkers() {
        for (int i = 0; i < 200; i++) {
            store.put(2, "m", key("k" + i), i % 4 == 0 ? marker(i + 1) : value("v" + i, i + 1));
        }
        store.put(2, "other", key("x"), value("x", 1));
        int removed = store.removedCount(2, "m");
        if (removed != -1) {
            assertEquals(50, removed);
            assertEquals(0, store.removedCount(2, "other"));
            assertEquals(0, store.removedCount(2, "none"));
        }
        assertEquals(0, store.forEachVersion(2, "none", 0, 10, v -> fail("no entry")));
        Set<String> seen = new HashSet<>();
        long cursor = 0;
        int calls = 0;
        int written = 0;
        do {
            List<EntryVersion> part = new ArrayList<>();
            cursor = store.forEachVersion(2, "m", cursor, 16, v -> {
                assertEquals("m", v.map());
                assertNotNull(store.get(2, "m", v.key()));
                store.access(2, "m", v.key());
                part.add(v);
            });
            assertTrue(part.size() <= 16 || cursor == 0, "a part visits at most its limit, or ends the pass");
            // what the purge does between two parts: drop markers it saw, write elsewhere
            for (EntryVersion v : part) {
                seen.add(text(v.key()));
                if (v.removed()) {
                    store.remove(2, "m", v.key());
                }
            }
            store.put(2, "m", key("new" + written++), value("n", 1));
            assertTrue(++calls < 400, "a pass ends");
        } while (cursor != 0);
        assertTrue(seen.size() >= 150, "most entries visited: " + seen.size());
        // A removal may move an entry out of the pass under way: the next passes find the markers left.
        List<byte[]> markers = new ArrayList<>();
        int passes = 0;
        do {
            markers.clear();
            cursor = 0;
            do {
                cursor = store.forEachVersion(2, "m", cursor, 16, v -> {
                    if (v.removed()) {
                        markers.add(v.key());
                    }
                });
            } while (cursor != 0);
            markers.forEach(k -> store.remove(2, "m", k));
            assertTrue(++passes < 10, "the next passes find no marker left");
        } while (!markers.isEmpty());
        if (store.removedCount(2, "m") != -1) {
            assertEquals(0, store.removedCount(2, "m"));
        }
    }

    @Test
    void removeIfRemovesWhatMatchesAndTheFilterMayRead() {
        for (int i = 0; i < 300; i++) {
            store.put(0, i % 2 == 0 ? "even" : "odd", key("k" + i), i % 7 == 0 ? marker(i + 1) : value("v" + i, i + 1));
        }
        Set<String> tested = new HashSet<>();
        store.removeIf(0, e -> {
            assertTrue(tested.add(e.map() + "/" + text(e.key())), "tested twice");
            assertNotNull(store.get(0, e.map(), e.key()));
            store.access(0, e.map(), e.key());
            return e.value().removed() || e.map().equals("odd") && e.key().length % 2 == 0;
        });
        assertEquals(300, tested.size());
        for (int i = 0; i < 300; i++) {
            String map = i % 2 == 0 ? "even" : "odd";
            boolean gone = i % 7 == 0 || map.equals("odd") && key("k" + i).length % 2 == 0;
            assertEquals(gone, store.get(0, map, key("k" + i)) == null, "k" + i);
        }
        store.removeIf(0, e -> true);
        assertTrue(store.isEmpty(0));
        assertEquals(Set.of(), store.maps(0));
    }

    // ---------------------------------------------------------------- maps and partitions

    @Test
    void mapsListsTheMapsWithEntriesOrMarkers() {
        assertEquals(Set.of(), store.maps(0));
        store.put(0, "a", key("1"), value("1", 1));
        store.put(0, "b", key("1"), marker(2));
        store.put(1, "c", key("1"), value("1", 3));
        assertEquals(Set.of("a", "b"), store.maps(0));
        store.removeMap(0, "a");
        assertEquals(Set.of("b"), store.maps(0));
        assertNull(store.get(0, "a", key("1")));
        store.removeMap(0, "none");
        assertEquals(Set.of("c"), store.maps(1));
    }

    @Test
    void clearEmptiesOnePartitionOnly() {
        for (int p = 0; p < PARTITIONS; p++) {
            for (int i = 0; i < 100; i++) {
                store.put(p, "m" + (i % 3), key("k" + i), value("v", i + 1));
            }
        }
        store.clear(1);
        assertTrue(store.isEmpty(1));
        assertEquals(Set.of(), store.maps(1));
        assertEquals(0, store.liveCount(1, "m0"));
        assertFalse(store.isEmpty(0));
        assertEquals(100, contents(0).size());
        assertEquals(100, contents(2).size());
        store.put(1, "m0", key("again"), value("v", 1000));
        assertSameVersion(value("v", 1000), store.get(1, "m0", key("again")));
    }

    @Test
    void putAfterCallsTheCallbackOnceBeforeTheEntryChanges() {
        store.put(0, "m", key("a"), value("old", 1));
        store.touch(0, "m", key("a"), 42);
        List<Versioned> seen = new ArrayList<>();
        store.putAfter(0, "m", key("a"), value("new", 2), () -> seen.add(store.get(0, "m", key("a"))));
        store.putAfter(0, "m", key("b"), value("first", 3), () -> seen.add(store.get(0, "m", key("b"))));
        assertEquals(2, seen.size(), "one call per write");
        assertSameVersion(value("old", 1), seen.get(0));
        assertNull(seen.get(1));
        assertSameVersion(value("new", 2), store.get(0, "m", key("a")));
        assertSameVersion(value("first", 3), store.get(0, "m", key("b")));
        if (recordsAccess()) {
            assertEquals(new EntryAccess(42, 1), store.access(0, "m", key("a")), "a replacement keeps the reads");
        }
    }

    @Test
    void aFailingPutAfterCallbackLeavesTheEntryUnchanged() {
        store.put(0, "m", key("a"), value("old", 1));
        Runnable fail = () -> {
            throw new IllegalStateException("journal unavailable");
        };
        for (Versioned update : List.of(value("new", 2), value("x".repeat(10_000), 3), marker(4))) {
            IllegalStateException error =
                    assertThrows(IllegalStateException.class, () -> store.putAfter(0, "m", key("a"), update, fail));
            assertEquals("journal unavailable", error.getMessage());
        }
        assertThrows(IllegalStateException.class, () -> store.putAfter(0, "m", key("b"), value("b", 5), fail));
        assertThrows(IllegalStateException.class, () -> store.putAfter(0, "other", key("a"), value("o", 6), fail));
        assertSameVersion(value("old", 1), store.get(0, "m", key("a")));
        assertNull(store.get(0, "m", key("b")));
        assertNull(store.get(0, "other", key("a")));
        assertEquals(1, store.liveCount(0, "m"));
        assertEquals(Set.of("m"), store.maps(0));
        assertEquals(Set.of("m/" + text(key("a"))), contents(0).keySet());
    }

    @Test
    void inBatchRunsTheWritesAndMayNest() {
        store.inBatch(0, () -> {
            store.put(0, "m", key("a"), value("1", 1));
            store.inBatch(0, () -> store.put(0, "m", key("b"), value("2", 2)));
        });
        assertEquals(2, store.liveCount(0, "m"));
    }

    // ---------------------------------------------------------------- counts, sizes, samples

    @Test
    void countsAndSizesFollowTheEntries() {
        assertEquals(0, store.liveCount(0, "m"));
        assertEquals(0, store.estimatedBytes(0, "m"));
        store.put(0, "m", key("a"), new Versioned(new byte[100], 1, "w"));
        long one = store.estimatedBytes(0, "m");
        assertTrue(one >= 101, "at least the key and value bytes: " + one);
        store.put(0, "m", key("b"), new Versioned(new byte[10_000], 2, "w"));
        assertTrue(store.estimatedBytes(0, "m") >= one + 10_000);
        store.put(0, "n", key("a"), value("1", 3));
        assertEquals(2, store.liveCount(0, "m"));
        assertEquals(1, store.liveCount(0, "n"));
        store.put(0, "m", key("b"), marker(4));
        assertEquals(1, store.liveCount(0, "m"));
        assertTrue(store.estimatedBytes(0, "m") < one + 10_000);
        assertEquals(key("a").length + 100, store.liveBytes(0, "m"), "a removal marker holds no data");
        store.put(0, "m", key("a"), new Versioned(new byte[30], 5, "w"));
        assertEquals(key("a").length + 30, store.liveBytes(0, "m"), "a replaced value counts its new length");
        store.removeMap(0, "m");
        assertEquals(0, store.liveCount(0, "m"));
        assertEquals(0, store.liveBytes(0, "m"));
        assertEquals(0, store.estimatedBytes(0, "m"));
    }

    @Test
    void sampleReturnsDistinctLiveEntriesAndReachesThemAll() {
        for (int i = 0; i < 100; i++) {
            store.put(1, "m", key("k" + i), i % 3 == 0 ? marker(i + 1) : value("v" + i, i + 1));
        }
        store.put(1, "other", key("x"), value("x", 1));
        Set<String> sampled = new HashSet<>();
        SplittableRandom random = new SplittableRandom(7);
        for (int round = 0; round < 300; round++) {
            List<StoredEntry> sample = store.sample(1, "m", 15, random);
            assertEquals(15, sample.size());
            Set<String> distinct = new HashSet<>();
            for (StoredEntry e : sample) {
                assertEquals("m", e.map());
                assertFalse(e.value().removed());
                distinct.add(new String(e.key(), java.nio.charset.StandardCharsets.UTF_8));
            }
            assertEquals(15, distinct.size(), "distinct");
            sampled.addAll(distinct);
        }
        assertEquals(66, sampled.size(), "every live entry gets sampled");
        assertEquals(List.of(), store.sample(1, "none", 5, random));
        store.put(2, "m", key("only"), value("1", 1));
        assertEquals(1, store.sample(2, "m", 15, random).size());
    }

    // ---------------------------------------------------------------- against a model

    /** Seeds of {@link #randomOperationsMatchAPlainMap}; enough to cover growth, shrinking and compaction. */
    protected int modelSeeds() {
        return 20;
    }

    @Test
    void randomOperationsMatchAPlainMap() {
        for (int seed = 1; seed <= modelSeeds(); seed++) {
            runModel(seed);
            for (int p = 0; p < PARTITIONS; p++) {
                store.clear(p);
            }
        }
    }

    private void runModel(long seed) {
        SplittableRandom random = new SplittableRandom(seed);
        // partition -> map -> key (hex) -> version
        List<Map<String, Map<String, Versioned>>> model = new ArrayList<>();
        List<Map<String, Map<String, EntryAccess>>> accesses = new ArrayList<>();
        for (int p = 0; p < PARTITIONS; p++) {
            model.add(new TreeMap<>());
            accesses.add(new TreeMap<>());
        }
        String[] maps = {"a", "b", "c"};
        long time = 1;
        for (int op = 0; op < 3000; op++) {
            int p = random.nextInt(PARTITIONS);
            String map = maps[random.nextInt(maps.length)];
            byte[] key = new byte[random.nextInt(1, 6)];
            for (int i = 0; i < key.length; i++) {
                key[i] = (byte) random.nextInt(4);
            }
            String k = text(key);
            Map<String, Versioned> entries = model.get(p).computeIfAbsent(map, x -> new TreeMap<>());
            Map<String, EntryAccess> access = accesses.get(p).computeIfAbsent(map, x -> new TreeMap<>());
            int choice = random.nextInt(100);
            String where = "seed " + seed + " op " + op;
            if (choice < 50) {
                Versioned v;
                if (random.nextInt(10) == 0) {
                    v = marker(time++);
                } else {
                    int size = random.nextInt(20) == 0 ? random.nextInt(260_000, 300_000) : random.nextInt(200);
                    byte[] bytes = new byte[size];
                    random.nextBytes(bytes);
                    v = new Versioned(bytes, time++, "w" + random.nextInt(3), new Expiry(random.nextInt(2) * 1000L, 0));
                }
                store.put(p, map, key, v);
                entries.put(k, v);
                access.putIfAbsent(k, EntryAccess.NONE);
            } else if (choice < 62) {
                store.remove(p, map, key);
                entries.remove(k);
                access.remove(k);
            } else if (choice < 72) {
                long at = random.nextLong(1, 10_000);
                store.touch(p, map, key, at);
                EntryAccess before = access.get(k);
                if (before != null) {
                    access.put(k, new EntryAccess(Math.max(before.lastAccessMillis(), at), before.hits() + 1));
                }
            } else if (choice < 74) {
                int bit = random.nextInt(4);
                store.removeIf(p, e -> e.map().equals(map) && e.key()[0] == bit);
                entries.keySet().removeIf(x -> HexFormat.of().parseHex(x)[0] == bit);
                access.keySet().removeIf(x -> HexFormat.of().parseHex(x)[0] == bit);
            } else if (choice < 75) {
                store.removeMap(p, map);
                entries.clear();
                access.clear();
            } else if (choice < 76) {
                store.clear(p);
                model.get(p).clear();
                accesses.get(p).clear();
            } else {
                Versioned expected = entries.get(k);
                Versioned actual = store.get(p, map, key);
                if (expected == null) {
                    assertNull(actual, where);
                } else {
                    assertSameVersion(expected, actual);
                    if (recordsAccess()) {
                        assertEquals(access.get(k), store.access(p, map, key), where);
                    }
                }
            }
            if (op % 250 == 249) {
                for (int q = 0; q < PARTITIONS; q++) {
                    checkPartition(q, model.get(q), where);
                }
            }
        }
    }

    private void checkPartition(int p, Map<String, Map<String, Versioned>> expected, String where) {
        Map<String, Versioned> listed = contents(p);
        Set<String> maps = new TreeSet<>();
        int total = 0;
        for (var e : expected.entrySet()) {
            if (!e.getValue().isEmpty()) {
                maps.add(e.getKey());
            }
            total += e.getValue().size();
            long live = e.getValue().values().stream().filter(v -> !v.removed()).count();
            assertEquals(live, store.liveCount(p, e.getKey()), where + " live count of " + e.getKey());
            long bytes = e.getValue().entrySet().stream()
                    .filter(v -> !v.getValue().removed())
                    .mapToLong(v -> v.getKey().length() / 2 + v.getValue().value().length)
                    .sum();
            assertEquals(bytes, store.liveBytes(p, e.getKey()), where + " live bytes of " + e.getKey());
            int expiring = store.expiringCount(p, e.getKey());
            if (expiring != -1) {
                long withExpiry = e.getValue().values().stream()
                        .filter(v -> !v.removed() && !v.expiry().none())
                        .count();
                assertEquals(withExpiry, expiring, where + " expiring count of " + e.getKey());
            }
            int removed = store.removedCount(p, e.getKey());
            if (removed != -1) {
                long markers = e.getValue().values().stream()
                        .filter(Versioned::removed)
                        .count();
                assertEquals(markers, removed, where + " removed count of " + e.getKey());
            }
            for (var entry : e.getValue().entrySet()) {
                assertSameVersion(entry.getValue(), listed.get(e.getKey() + "/" + entry.getKey()));
            }
            Map<String, EntryVersion> passed = new HashMap<>();
            long cursor = 0;
            int calls = 0;
            do {
                int[] visited = {0};
                cursor = store.forEachVersion(p, e.getKey(), cursor, 7, v -> {
                    visited[0]++;
                    passed.put(text(v.key()), v);
                });
                assertTrue(visited[0] <= 7 || cursor == 0, where + " a part of a pass visits at most its limit");
                assertTrue(++calls <= e.getValue().size() + 1, where + " a pass ends");
            } while (cursor != 0);
            assertEquals(e.getValue().keySet(), passed.keySet(), where + " one pass over " + e.getKey());
            for (var entry : e.getValue().entrySet()) {
                EntryVersion v = passed.get(entry.getKey());
                assertEquals(entry.getValue().timestamp(), v.timestamp(), where);
                assertEquals(entry.getValue().removed(), v.removed(), where);
            }
        }
        assertEquals(total, listed.size(), where + " entries of partition " + p);
        assertEquals(maps, store.maps(p), where + " maps of partition " + p);
        assertEquals(total == 0, store.isEmpty(p), where);
    }
}
