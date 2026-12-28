package io.fginc.legio.internal.store;

import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.testing.PartitionStoreContract;

class InMemoryPartitionStoreContractTest extends PartitionStoreContract {

    @Override
    protected PartitionStore create(int partitions) {
        return new InMemoryPartitionStore(partitions);
    }
}
