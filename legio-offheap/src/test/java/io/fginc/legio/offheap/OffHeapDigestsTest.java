package io.fginc.legio.offheap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.partition.DigestChecks;
import io.fginc.legio.internal.partition.TrackedStore;
import io.fginc.legio.spi.Versioned;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** A pass over a table whose index grows, or shifts its entries back, between two slices misses none. */
class OffHeapDigestsTest {

    private static byte[] key(String name, int i) {
        return (name + i).getBytes(StandardCharsets.UTF_8);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 50, 300, 1_000})
    void aPassOverATableThatMovesItsEntriesEndsWithAllOfThem(int written) {
        try (var offHeap = new OffHeapPartitionStore(1)) {
            var store = new TrackedStore(offHeap, 1);
            for (int i = 0; i < 4_000; i++) {
                store.put(0, "m", key("stay", i), new Versioned(new byte[i % 30], i + 1, "w"));
                store.put(0, "m", key("gone", i), new Versioned(new byte[i % 30], i + 1, "w"));
            }
            int[] step = {0};
            var found = DigestChecks.scan(store, 0, true, () -> {
                if (step[0] >= 20) return;
                for (int i = 0; i < written; i++) {
                    store.put(0, "m", key("new", step[0] * written + i), new Versioned(new byte[8], 1, "w"));
                }
                for (int i = step[0] * 200; i < (step[0] + 1) * 200; i++) store.remove(0, "m", key("gone", i));
                step[0]++;
            });
            assertTrue(found.reads() > 1);
            assertArrayEquals(DigestChecks.compute(store, 0), found.digests());
            assertArrayEquals(DigestChecks.leaves(store, 0), found.leaves());
            store.put(0, "m", key("stay", 7), new Versioned(new byte[1], 9_999, "w"));
            assertArrayEquals(DigestChecks.compute(store, 0), DigestChecks.known(store, 0));
            assertEquals(0, store.corrections());
        }
    }
}
