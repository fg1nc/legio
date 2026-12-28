package io.fginc.legio.offheap;

import io.fginc.legio.spi.OffHeapStore;
import io.fginc.legio.spi.OffHeapStoreProvider;

/**
 * Creates the {@link OffHeapPartitionStore} of a node. The core finds it with
 * {@link java.util.ServiceLoader} as soon as this module is on the class or module path: an
 * application only adds the module and names its off-heap maps ({@code MapConfig.storage(OFF_HEAP)}
 * or {@code LEGIO_OFFHEAP_MAPS}).
 */
public final class OffHeapStores implements OffHeapStoreProvider {

    /** Called by {@link java.util.ServiceLoader}. */
    public OffHeapStores() {}

    @Override
    public OffHeapStore create(int partitionCount, long maxBytes) {
        return new OffHeapPartitionStore(partitionCount, maxBytes);
    }
}
