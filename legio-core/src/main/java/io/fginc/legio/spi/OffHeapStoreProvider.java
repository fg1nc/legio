package io.fginc.legio.spi;

/**
 * Creates the {@link OffHeapStore} of a node. The {@code legio-offheap} module provides one, found
 * with {@link java.util.ServiceLoader} (a {@code provides} of its module, or its
 * {@code META-INF/services} entry on the class path); {@code LegioConfig.Builder.offHeapStores}
 * gives another.
 */
@FunctionalInterface
public interface OffHeapStoreProvider {

    /// A new, empty store.
    ///
    /// @param partitionCount number of partitions of the cluster
    /// @param maxBytes       most native bytes it holds; [Long#MAX_VALUE] for no limit
    /// @return an empty store with the requested partition count and native memory budget
    OffHeapStore create(int partitionCount, long maxBytes);
}
