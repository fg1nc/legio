package io.fginc.legio.spi;

/**
 * A {@link PartitionStore} in native memory, outside the Java heap, with a limit. The node creates
 * one through an {@link OffHeapStoreProvider} for the maps kept off-heap, and closes it when it
 * stops: closing gives the memory back.
 */
public interface OffHeapStore extends PartitionStore, AutoCloseable {

    /// {@return native bytes the entries take: their records and indexes}
    long usedBytes();

    /// {@return native bytes held, used or not (free space of partly filled blocks included)}
    long reservedBytes();

    /// {@return the limit of {@link #reservedBytes()}; {@link Long#MAX_VALUE} for none}
    long maxBytes();

    /** Frees the native memory; later calls of the store throw. Idempotent. */
    @Override
    void close();
}
