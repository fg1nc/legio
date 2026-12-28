package io.fginc.legio.spi;

/**
 * A {@link PartitionStore} refused a write because its memory limit is reached. The store is left as
 * it was before the call: the entry keeps its previous version, or stays absent.
 *
 * <p>Free memory by removing entries, by giving the maps a maximum size (eviction), or raise the
 * limit of the store.
 */
public final class StoreFullException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /// Reports why the store could not fit the requested write.
    ///
    /// @param message explanation of the failure
    public StoreFullException(String message) {
        super(message);
    }
}
