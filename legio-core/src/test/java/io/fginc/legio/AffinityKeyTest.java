package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.partition.PartitionTable;
import io.fginc.legio.internal.serial.AffinityFrame;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.spi.Serializer;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** How map keys with an affinity are stored and placed ({@link StoredKeys}). */
class AffinityKeyTest {

    record OrderKey(String orderId, String customerId) implements AffinityKey {
        @Override
        public Object affinityKey() {
            return customerId;
        }
    }

    record CustomerKey(String id) implements AffinityKey {
        @Override
        public Object affinityKey() {
            return id;
        }
    }

    /** An invoice placed with its order, and so with the order's customer. */
    record InvoiceKey(String id, OrderKey order) implements AffinityKey {
        @Override
        public Object affinityKey() {
            return order;
        }
    }

    record Loop(String id) implements AffinityKey {
        @Override
        public Object affinityKey() {
            return this;
        }
    }

    record Pointer(Object target) implements AffinityKey {
        @Override
        public Object affinityKey() {
            return target;
        }
    }

    record Unplaced(String id) implements AffinityKey {
        @Override
        public Object affinityKey() {
            return null;
        }
    }

    private final Serializer serializer = new DefaultSerializer(List.of(), Map.of(), true);

    @Test
    void keysWithTheSameAffinityGoToThePartitionOfTheAffinity() {
        int customer = partition("C-7");
        assertEquals(customer, partition(new OrderKey("O-1", "C-7")));
        assertEquals(customer, partition(new OrderKey("O-2", "C-7")));
        assertEquals(customer, partition(new CustomerKey("C-7")), "a key naming its own id");
        assertEquals(customer, partition(new InvoiceKey("I-1", new OrderKey("O-1", "C-7"))), "followed twice");
        int spread = 0;
        for (int i = 0; i < 100; i++) {
            if (partition(new OrderKey("O-1", "C-" + i)) != customer) spread++;
        }
        assertTrue(spread > 90, "other customers go elsewhere: " + spread);
    }

    @Test
    void theStoredKeyStaysDistinctAndReadsBack() {
        OrderKey key = new OrderKey("O-1", "C-7");
        byte[] stored = StoredKeys.encode(serializer, key);
        assertTrue(AffinityFrame.isFramed(stored));
        assertEquals(key, StoredKeys.decode(serializer, stored));
        assertTrue(StoredKeys.describe(serializer, stored).contains("O-1"), StoredKeys.describe(serializer, stored));
        assertFalse(java.util.Arrays.equals(stored, StoredKeys.encode(serializer, new OrderKey("O-2", "C-7"))));
        assertArrayEquals(stored, StoredKeys.encode(serializer, new OrderKey("O-1", "C-7")), "deterministic");
    }

    @Test
    void aKeyWithoutAffinityIsStoredAsItsBytes() {
        assertArrayEquals(serializer.toBytes("C-7"), StoredKeys.encode(serializer, "C-7"));
        Unplaced unplaced = new Unplaced("U");
        assertArrayEquals(serializer.toBytes(unplaced), StoredKeys.encode(serializer, unplaced));
        assertEquals(
                partition(unplaced),
                partition(new Pointer(unplaced)),
                "an affinity without one of its own is placed by its bytes");
        assertEquals("x", StoredKeys.decode(serializer, serializer.toBytes("x")));
    }

    @Test
    void anAffinityLeadingBackToItselfIsRefused() {
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> StoredKeys.encode(serializer, new Loop("L")));
        assertTrue(e.getMessage().contains("16"), e.getMessage());
    }

    private int partition(Object key) {
        return PartitionTable.partitionOf(StoredKeys.encode(serializer, key), 271);
    }
}
