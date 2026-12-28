package io.fginc.legio.internal.node;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.OffHeapStore;
import io.fginc.legio.spi.OffHeapStoreProvider;
import java.util.Iterator;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;

/** Opens the store of the maps a node keeps off-heap. */
final class OffHeapStores {

    private OffHeapStores() {}

    /**
     * The store {@link LegioConfig#offHeapStores()} gives, else the one {@link ServiceLoader} finds.
     * Fails with a message that says what is missing.
     */
    static OffHeapStore open(LegioConfig config, int partitionCount) {
        OffHeapStoreProvider provider = config.offHeapStores();
        if (provider == null) {
            provider = find();
        }
        return provider.create(partitionCount, config.offHeapMaxBytes());
    }

    private static OffHeapStoreProvider find() {
        try {
            Iterator<OffHeapStoreProvider> found = ServiceLoader.load(
                            OffHeapStoreProvider.class, OffHeapStores.class.getClassLoader())
                    .iterator();
            if (found.hasNext()) {
                return found.next();
            }
        } catch (ServiceConfigurationError | LinkageError e) {
            throw new LegioException(
                    "Off-heap maps are configured but the legio-offheap module cannot be loaded: " + e, e);
        }
        throw new LegioException("Off-heap maps are configured (MapConfig storage OFF_HEAP or LEGIO_OFFHEAP_MAPS) but"
                + " the legio-offheap module is not on the class or module path; add io.fginc.legio:legio-offheap");
    }
}
