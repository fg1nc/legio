package io.fginc.legio.offheap;

import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.testing.PartitionStoreContract;

class OffHeapPartitionStoreContractTest extends PartitionStoreContract {

    @Override
    protected PartitionStore create(int partitions) {
        return new OffHeapPartitionStore(partitions);
    }
}
