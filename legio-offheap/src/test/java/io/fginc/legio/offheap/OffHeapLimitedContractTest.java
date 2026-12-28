package io.fginc.legio.offheap;

import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.testing.PartitionStoreContract;

/** The contract with a limit the tests come close to: compaction at the limit runs often. */
class OffHeapLimitedContractTest extends PartitionStoreContract {

    @Override
    protected PartitionStore create(int partitions) {
        return new OffHeapPartitionStore(partitions, 24L << 20);
    }
}
