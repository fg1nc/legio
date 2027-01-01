package io.fginc.legio.internal.partition;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoreFullException;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Keys read in order, a page at a time, while the partition changes: each one that stays is given once. */
class KeyOrdersTest {

    private static final int PARTITION = 0;
    private static final String MAP = "m";

    private static byte[] key(int i) {
        return ("k" + i).getBytes(StandardCharsets.UTF_8);
    }

    private static String text(byte[] key) {
        return new String(key, StandardCharsets.UTF_8);
    }

    private static Versioned live() {
        return new Versioned(new byte[8], 1, "w");
    }

    private static Versioned removed() {
        return new Versioned(null, 2, "w");
    }

    /** Counts what is read, and can fail a write or forget entries in a pass, as a store that moves them. */
    private static final class Probe implements PartitionStore {
        final InMemoryPartitionStore inner = new InMemoryPartitionStore(2);
        long visits;
        int largestStep;
        int passesMissingEntries;
        boolean full;

        @Override
        public long forEachVersion(int partition, String map, long cursor, int limit, Consumer<EntryVersion> action) {
            int[] step = {0};
            long next = inner.forEachVersion(partition, map, cursor, limit, v -> {
                step[0]++;
                if (passesMissingEntries == 0 || step[0] % 7 != 0) action.accept(v);
            });
            visits += step[0];
            largestStep = Math.max(largestStep, step[0]);
            if (next == 0 && passesMissingEntries > 0) passesMissingEntries--;
            return next;
        }

        @Override
        public Versioned get(int partition, String map, byte[] key) {
            return inner.get(partition, map, key);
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
        public void forEach(int partition, Consumer<StoredEntry> action) {
            throw new AssertionError("a pass over the partition");
        }

        @Override
        public void forEach(int partition, String map, Consumer<StoredEntry> action) {
            throw new AssertionError("a pass over the map in one call");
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
    }

    private final Probe probe = new Probe();
    private final TrackedStore store = new TrackedStore(probe, 2);
    private final KeyOrders orders = store.orders();

    private void fill(int count) {
        for (int i = 0; i < count; i++) store.put(PARTITION, MAP, key(i), live());
    }

    /** The next keys, once the order is built. */
    private List<byte[]> keysAfter(byte[] after, int limit) {
        while (true) {
            List<byte[]> keys = orders.keysAfter(PARTITION, MAP, after, limit, 0);
            if (keys != null) return keys;
        }
    }

    private List<byte[]> readAll(int page) {
        List<byte[]> all = new ArrayList<>();
        List<byte[]> keys;
        do {
            keys = keysAfter(all.isEmpty() ? null : all.getLast(), page);
            all.addAll(keys);
        } while (keys.size() == page);
        return all;
    }

    private static List<String> sorted(int count) {
        List<byte[]> keys = new ArrayList<>();
        for (int i = 0; i < count; i++) keys.add(key(i));
        keys.sort(Arrays::compareUnsigned);
        return keys.stream().map(KeyOrdersTest::text).toList();
    }

    /** Whatever the page size, the entries are visited once, never more than a step at a time. */
    @Test
    void aMapIsVisitedOnceHoweverManyPagesReadIt() {
        int count = 25_300;
        fill(count);
        for (int page : new int[] {100, 10_000}) {
            probe.visits = 0;
            assertEquals(
                    sorted(count),
                    readAll(page).stream().map(KeyOrdersTest::text).toList());
            assertEquals(count, probe.visits, "entries visited with pages of " + page);
            orders.drop(PARTITION, MAP);
        }
        assertEquals(KeyOrders.STEP, probe.largestStep);
    }

    /**
     * Random changes between the steps of the build and between the pages, clears included: each page is
     * exact at the moment it is read, so an entry that stays is given once.
     */
    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4, 5, 6, 7, 8})
    void keysFollowTheChangesOfThePartition(long seed) {
        SplittableRandom random = new SplittableRandom(seed);
        fill(5_000);
        for (int round = 0; round < 30; round++) {
            byte[] after = null;
            while (true) {
                change(random);
                int limit = random.nextInt(1, 900);
                List<byte[]> keys = orders.keysAfter(PARTITION, MAP, after, limit, 0);
                if (keys == null) continue;
                TreeSet<byte[]> expected = new TreeSet<>(Arrays::compareUnsigned);
                byte[] from = after;
                probe.inner.forEach(PARTITION, MAP, e -> {
                    if (!e.value().removed() && (from == null || Arrays.compareUnsigned(e.key(), from) > 0)) {
                        expected.add(e.key());
                    }
                });
                assertEquals(
                        expected.stream().limit(limit).map(KeyOrdersTest::text).toList(),
                        keys.stream().map(KeyOrdersTest::text).toList());
                if (keys.size() < limit) break;
                after = keys.getLast();
            }
            if (random.nextBoolean()) orders.drop(PARTITION, MAP);
        }
    }

    private void change(SplittableRandom random) {
        for (int i = random.nextInt(200); i > 0; i--) {
            byte[] key = key(random.nextInt(8_000));
            switch (random.nextInt(8)) {
                case 0 -> store.put(PARTITION, MAP, key, removed());
                case 1 -> store.remove(PARTITION, MAP, key);
                case 2 -> store.putAfter(PARTITION, MAP, key, live(), () -> {});
                case 3 -> store.put(PARTITION, "other", key, live());
                case 4 -> store.put(1, MAP, key, live());
                default -> store.put(PARTITION, MAP, key, live());
            }
        }
        switch (random.nextInt(300)) {
            case 0 -> store.removeMap(PARTITION, MAP);
            case 1 -> store.clear(PARTITION);
            case 2 -> store.removeIf(PARTITION, e -> e.key()[1] == '3');
            default -> {}
        }
    }

    /** A store may miss entries it moves between two steps of a pass: the count tells, and they are read again. */
    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void entriesMissedByAPassAreReadByTheNext(int passes) {
        fill(3_500);
        probe.passesMissingEntries = passes;
        assertEquals(
                sorted(3_500), readAll(500).stream().map(KeyOrdersTest::text).toList());
    }

    @Test
    void aWriteTheStoreRefusesLeavesNoKeyBehind() {
        fill(10);
        keysAfter(null, 1);
        probe.full = true;
        assertThrows(StoreFullException.class, () -> store.put(PARTITION, MAP, key(99), live()));
        probe.full = false;
        assertEquals(sorted(10), readAll(100).stream().map(KeyOrdersTest::text).toList());
    }

    /** An order lives as long as somebody reads: writes alone make none, and a reader that left frees its own. */
    @Test
    void anOrderNobodyReadsIsFreed() {
        fill(2_500);
        assertEquals(0, orders.size());
        assertNull(orders.keysAfter(PARTITION, MAP, null, 10, 1_000));
        store.put(1, MAP, key(1), live());
        orders.keysAfter(1, MAP, null, 10, 2_000);
        orders.dropIdle(1_000 + KeyOrders.IDLE_NANOS);
        assertEquals(2, orders.size());
        orders.dropIdle(1_001 + KeyOrders.IDLE_NANOS);
        assertEquals(1, orders.size());
        store.clear(1);
        assertEquals(0, orders.size());
        assertTrue(readAll(1_000).size() == 2_500, "read again from a new order");
    }
}
