package io.fginc.legio.offheap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import io.fginc.legio.internal.partition.KeyOrders;
import io.fginc.legio.internal.partition.TrackedStore;
import io.fginc.legio.spi.Versioned;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Keys given in order from a table whose index grows, or shifts its entries back, between two steps of
 * the pass over it: none of those that stay is missed.
 */
class OffHeapKeyOrdersTest {

    private static final int STAY = 4_000;

    private static byte[] key(String name, int i) {
        return (name + i).getBytes(StandardCharsets.UTF_8);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 50, 300, 1_000})
    void aTableThatMovesItsEntriesGivesThemAll(int written) {
        try (var offHeap = new OffHeapPartitionStore(1)) {
            var store = new TrackedStore(offHeap, 1);
            KeyOrders orders = store.orders();
            Set<String> expected = new HashSet<>();
            for (int i = 0; i < STAY; i++) {
                store.put(0, "m", key("stay", i), new Versioned(new byte[8], 1, "w"));
                store.put(0, "m", key("gone", i), new Versioned(new byte[8], 1, "w"));
                expected.add("stay" + i);
            }
            int step = 0;
            List<byte[]> keys;
            while ((keys = orders.keysAfter(0, "m", null, Integer.MAX_VALUE, 0)) == null) {
                for (int i = 0; i < written; i++) {
                    store.put(0, "m", key("new", step * written + i), new Versioned(new byte[8], 1, "w"));
                }
                for (int i = step * 200; i < (step + 1) * 200; i++) store.remove(0, "m", key("gone", i));
                step++;
            }
            assertEquals(store.liveCount(0, "m"), keys.size());
            Set<String> read = new HashSet<>();
            for (byte[] key : keys) read.add(new String(key, StandardCharsets.UTF_8));
            read.removeIf(key -> !key.startsWith("stay"));
            assertEquals(expected, read);
            assertNull(store.get(0, "m", key("gone", 0)));
        }
    }
}
