package io.fginc.legio.offheap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.StoreFullException;
import io.fginc.legio.spi.Versioned;
import java.lang.foreign.ValueLayout;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

/** What the off-heap store does with its memory: freeing, compaction, limit, closing. */
class OffHeapMemoryTest {

    private static byte[] key(int i) {
        return ByteBuffer.allocate(4).putInt(i).array();
    }

    private static Versioned value(int size, long timestamp) {
        byte[] bytes = new byte[size];
        new SplittableRandom(timestamp).nextBytes(bytes);
        return new Versioned(bytes, timestamp, "w");
    }

    @Test
    void removingAMapOrClearingAPartitionGivesTheMemoryBack() {
        try (OffHeapPartitionStore store = new OffHeapPartitionStore(4)) {
            for (int i = 0; i < 10_000; i++) {
                store.put(i % 4, i % 3 == 0 ? "a" : "b", key(i), value(100, i + 1));
            }
            long full = store.reservedBytes();
            assertTrue(full > 10_000 * 100, "reserved " + full);
            assertTrue(store.usedBytes() <= full);
            for (int p = 0; p < 4; p++) {
                store.removeMap(p, "a");
            }
            assertTrue(store.reservedBytes() < full * 3 / 4, "after removeMap " + store.reservedBytes());
            for (int p = 0; p < 4; p++) {
                store.clear(p);
            }
            assertEquals(0, store.reservedBytes());
            assertEquals(0, store.usedBytes());
        }
    }

    @Test
    void removingEveryEntryOfAMapFreesItsTable() {
        try (OffHeapPartitionStore store = new OffHeapPartitionStore(1)) {
            for (int i = 0; i < 5000; i++) {
                store.put(0, "m", key(i), value(50, i + 1));
            }
            for (int i = 0; i < 5000; i++) {
                store.remove(0, "m", key(i));
            }
            assertEquals(0, store.reservedBytes());
            store.put(0, "m", key(1), value(50, 1));
            store.removeIf(0, e -> true);
            assertEquals(0, store.reservedBytes());
        }
    }

    @Test
    void churnStaysWithinTwiceTheLiveBytes() {
        try (OffHeapPartitionStore store = new OffHeapPartitionStore(2)) {
            SplittableRandom random = new SplittableRandom(3);
            for (int round = 0; round < 200_000; round++) {
                int i = random.nextInt(20_000);
                int p = i % 2;
                if (random.nextInt(4) == 0) {
                    store.remove(p, "m", key(i));
                } else {
                    store.put(p, "m", key(i), value(random.nextInt(10, 300), round + 1));
                }
            }
            long used = store.usedBytes();
            long reserved = store.reservedBytes();
            // Dead records stay until compaction, which runs once half of a table's chunks is dead;
            // the chunk being filled and the index rounding add a little.
            assertTrue(reserved < used * 2 + 2 * Table.MAX_CHUNK, "reserved " + reserved + ", used " + used);
            int count = store.liveCount(0, "m") + store.liveCount(1, "m");
            assertTrue(count > 10_000 && count < 20_000, "live " + count);
        }
    }

    @Test
    void aWriteOverTheLimitIsRefusedAndChangesNothing() {
        long limit = 2L << 20;
        try (OffHeapPartitionStore store = new OffHeapPartitionStore(1, limit)) {
            int stored = 0;
            StoreFullException refused = null;
            while (refused == null) {
                try {
                    store.put(0, "m", key(stored), value(1000, stored + 1));
                    stored++;
                } catch (StoreFullException e) {
                    refused = e;
                }
            }
            assertTrue(refused.getMessage().contains("limit of " + limit), refused.getMessage());
            assertTrue(stored > 1000, "stored " + stored);
            assertTrue(store.reservedBytes() <= limit, "reserved " + store.reservedBytes());
            assertEquals(stored, store.liveCount(0, "m"));
            assertNull(store.get(0, "m", key(stored)));
            // A replacement that needs more room is refused too, and leaves the old version.
            Versioned old = store.get(0, "m", key(0));
            store.touch(0, "m", key(0), 42);
            assertThrows(StoreFullException.class, () -> store.put(0, "m", key(0), value(100_000, 99)));
            assertArrayEquals(old.value(), store.get(0, "m", key(0)).value());
            assertEquals(new EntryAccess(42, 1), store.access(0, "m", key(0)));
            // A removal marker always goes through, in the record of the value it replaces.
            store.put(0, "m", key(1), new Versioned(null, 1000, "w"));
            assertTrue(store.get(0, "m", key(1)).removed());
            // Removing entries makes room again: compaction gets their chunks back.
            for (int i = 0; i < stored; i += 2) {
                store.remove(0, "m", key(i));
            }
            for (int i = 0; i < stored / 3; i++) {
                store.put(0, "m", key(1_000_000 + i), value(1000, i + 1));
            }
            assertTrue(store.reservedBytes() <= limit + Table.MAX_CHUNK, "reserved " + store.reservedBytes());
            for (int i = 1; i < stored; i += 2) {
                assertNotNull(store.get(0, "m", key(i)), "kept " + i);
            }
        }
    }

    @Test
    void aJournalFailureKeepsTheOldValueAndReleasesReservedRecords() {
        try (var store = new OffHeapPartitionStore(1, 1L << 20)) {
            var old = value(256, 1);
            store.put(0, "m", key(1), old);
            store.touch(0, "m", key(1), 42);
            long reserved = store.reservedBytes();
            long used = store.usedBytes();
            Runnable fail = () -> {
                throw new IllegalStateException("journal unavailable");
            };
            // In-place update, current head, new head, dedicated chunk and first entry of a map.
            for (int length : new int[] {256, 1000, 10_000, 500_000}) {
                Versioned update = value(length, 2);
                for (int id : new int[] {1, 2}) {
                    var error = assertThrows(
                            IllegalStateException.class, () -> store.putAfter(0, "m", key(id), update, fail));
                    assertEquals("journal unavailable", error.getMessage());
                }
            }
            assertThrows(IllegalStateException.class, () -> store.putAfter(0, "new", key(1), old, fail));
            assertEquals(reserved, store.reservedBytes());
            assertEquals(used, store.usedBytes());
            assertArrayEquals(old.value(), store.get(0, "m", key(1)).value());
            assertEquals(new EntryAccess(42, 1), store.access(0, "m", key(1)));
            assertNull(store.get(0, "m", key(2)));
            assertNull(store.get(0, "new", key(1)));
        }
    }

    @Test
    void failedJournalLeavesThePreviousHeadAvailable() {
        try (var store = new OffHeapPartitionStore(1, 8704)) {
            store.put(0, "m", key(1), value(8, 1));
            // The new record needs a fresh chunk. On failure the first chunk still has room.
            assertThrows(
                    IllegalStateException.class,
                    () -> store.putAfter(0, "m", key(2), value(4036, 2), () -> {
                        throw new IllegalStateException("journal unavailable");
                    }));
            store.put(0, "n", key(1), value(8, 3));
            store.put(0, "m", key(3), value(8, 4));
            assertEquals(2, store.liveCount(0, "m"));
        }
    }

    @Test
    void failedJournalGivesBackTheLargerIndex() {
        try (var store = new OffHeapPartitionStore(1, 8704)) {
            for (int i = 0; i < 12; i++) {
                store.put(0, "m", key(i), value(8, i));
            }
            // The thirteenth key needs a larger index. Its reservation must not displace map n.
            assertThrows(
                    IllegalStateException.class,
                    () -> store.putAfter(0, "m", key(12), value(8, 12), () -> {
                        throw new IllegalStateException("journal unavailable");
                    }));
            store.put(0, "n", key(1), value(8, 13));
            assertEquals(12, store.liveCount(0, "m"));
            for (int i = 0; i < 12; i++) {
                assertEquals(i, store.get(0, "m", key(i)).timestamp());
            }
        }
    }

    @Test
    void aFullStoreJournalsOnlyTheRemovalThatFits() {
        long limit = Table.MIN_CHUNK + (long) Table.MIN_SLOTS * Table.SLOT;
        try (var store = new OffHeapPartitionStore(1, limit)) {
            store.put(0, "m", key(1), value(4036, 1)); // exactly fills one chunk
            var journal = new ArrayList<Long>();
            assertThrows(
                    StoreFullException.class,
                    () -> store.putAfter(0, "m", key(1), value(5000, 2), () -> journal.add(2L)));
            store.putAfter(0, "m", key(1), new Versioned(null, 3, "w"), () -> journal.add(3L));
            assertEquals(List.of(3L), journal);
            assertTrue(store.get(0, "m", key(1)).removed());
        }
    }

    @Test
    void closingFreesEverythingAndLaterCallsThrow() {
        OffHeapPartitionStore store = new OffHeapPartitionStore(2);
        store.put(0, "m", key(1), value(10, 1));
        store.put(1, "m", key(2), value(1_000_000, 2));
        store.close();
        assertEquals(0, store.reservedBytes());
        assertThrows(IllegalStateException.class, () -> store.get(0, "m", key(1)));
        assertThrows(IllegalStateException.class, () -> store.put(0, "m", key(1), value(1, 1)));
        store.close();
    }

    @Test
    void aScanHoldsASliceOfThePartitionOnTheHeapNotAllOfIt() {
        var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        try (OffHeapPartitionStore store = new OffHeapPartitionStore(1)) {
            int entries = 2_000;
            for (int i = 0; i < entries; i++) {
                store.put(0, i % 2 == 0 ? "m" : "n", key(i), value(16 << 10, i));
            }
            long before = threads.getCurrentThreadAllocatedBytes();
            long[] seen = {0, 0}; // entries, most bytes copied before an entry is given
            store.forEach(0, e -> {
                long ahead = threads.getCurrentThreadAllocatedBytes()
                        - before
                        - seen[0] * e.value().value().length;
                seen[0]++;
                seen[1] = Math.max(seen[1], ahead);
            });
            assertEquals(entries, seen[0]);
            assertTrue(seen[1] < 3 * OffHeapPartitionStore.SLICE_BYTES, seen[1] + " bytes copied ahead");
        }
    }

    @Test
    void freedMemoryCannotBeRead() {
        // A block given back to the system: its arena is closed, and the JVM refuses access.
        NativeMemory memory = new NativeMemory(1 << 20);
        NativeMemory.Block block = memory.allocate(72, false); // not a power of two: never pooled
        block.segment().set(ValueLayout.JAVA_LONG, 0, 7L);
        memory.free(block);
        assertThrows(IllegalStateException.class, () -> block.segment().get(ValueLayout.JAVA_LONG, 0));
        assertEquals(0, memory.reservedBytes());
        // A pooled block comes back zeroed to the next allocation of its size.
        NativeMemory.Block pooled = memory.allocate(64, false);
        pooled.segment().set(ValueLayout.JAVA_LONG, 0, 7L);
        memory.free(pooled);
        assertEquals(0, memory.reservedBytes());
        NativeMemory.Block again = memory.allocate(64, false);
        assertSame(pooled.segment(), again.segment());
        assertEquals(0L, again.segment().get(ValueLayout.JAVA_LONG, 0));
        memory.free(again);
        assertNull(memory.allocate(2 << 20, false), "over the limit");
        assertNotNull(memory.allocate(2 << 20, true), "overdraft");
    }

    @Test
    void freedBlocksAreReusedWithoutGivingThemBackToTheSystem() {
        try (OffHeapPartitionStore store = new OffHeapPartitionStore(2)) {
            store.put(1, "other", key(0), value(64, 1));
            long before = store.closedBlocks();
            for (int i = 0; i < 2000; i++) {
                // a value whose size changes, then the only entry of a map put and removed
                store.put(0, "m", key(1), value(3000 + (i % 2) * 900, i + 1));
                store.put(0, "tiny", key(2), value(16, i + 1));
                store.remove(0, "tiny", key(2));
            }
            assertEquals(before, store.closedBlocks(), "no arena closed: every block came from the free list");
            assertTrue(store.freeListBytes() > 0);
            store.remove(0, "m", key(1));
            store.remove(1, "other", key(0));
            assertEquals(0, store.reservedBytes(), "the free list is not counted as reserved: " + store);
        }
    }

    @Test
    void theFreeListIsGivenBackBeforeAWriteIsRefused() {
        long limit = 2L << 20;
        try (OffHeapPartitionStore store = new OffHeapPartitionStore(1, limit)) {
            for (int i = 0; i < 1500; i++) {
                store.put(0, "m", key(i), value(1000, i + 1));
            }
            for (int i = 0; i < 1500; i++) {
                store.remove(0, "m", key(i));
            }
            assertTrue(store.freeListBytes() > 0 && store.freeListBytes() <= limit / 8, "kept " + store);
            assertEquals(0, store.reservedBytes());
            // a large entry gets a chunk of its own, of a size the free list does not hold
            store.put(0, "big", key(1), value((int) (limit - limit / 16), 1));
            assertEquals(0, store.freeListBytes(), "the free list was given back to make room");
        }
    }
}
