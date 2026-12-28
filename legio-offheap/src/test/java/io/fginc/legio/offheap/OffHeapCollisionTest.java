package io.fginc.legio.offheap;

import io.fginc.legio.internal.store.CollidingKeys;
import org.junit.jupiter.api.Test;

class OffHeapCollisionTest {

    @Test
    void keysChosenToShareAHashCostNoMoreThanOrdinaryKeys() {
        try (OffHeapPartitionStore store = new OffHeapPartitionStore(1)) {
            CollidingKeys.assertCollisionsCostNoMore(store);
        }
    }
}
