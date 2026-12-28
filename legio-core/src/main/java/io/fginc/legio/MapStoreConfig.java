package io.fginc.legio;

import io.fginc.legio.spi.MapLoader;
import io.fginc.legio.spi.MapStore;
import java.time.Duration;
import java.util.Objects;

/**
 * Backs a map with an external store, given in {@link MapConfig.Builder#store}: a
 * {@link MapLoader} for read-through, a {@link MapStore} for the writes as well.
 *
 * <pre>{@code
 * MapConfig.builder()
 *     .store(MapStoreConfig.builder(new OrdersTable(dataSource))   // write-through
 *         .build())
 * MapConfig.builder()
 *     .store(MapStoreConfig.builder(new OrdersTable(dataSource))
 *         .writeDelay(Duration.ofSeconds(2))                        // write-behind
 *         .writeBatchSize(500)
 *         .build())
 * }</pre>
 *
 * <p>Every data member calls the store for the keys it is primary for: give each one this
 * configuration, with an instance of the same class. One instance serves every map the
 * configuration applies to (a pattern such as {@code "orders-*"}).
 */
public final class MapStoreConfig {

    /** Longest wait between two attempts of a failing write-behind batch. */
    public static final Duration MAX_RETRY_DELAY = Duration.ofMinutes(1);

    private final MapLoader<?, ?> implementation;
    private final Duration writeDelay;
    private final int writeBatchSize;

    private MapStoreConfig(Builder b) {
        this.implementation = b.implementation;
        this.writeDelay = b.writeDelay;
        this.writeBatchSize = b.writeBatchSize;
    }

    /// A configuration for `implementation`: write-through when it is a [MapStore].
    ///
    /// @param implementation external loader, optionally also implementing writes
    /// @return a builder bound to the supplied loader
    public static Builder builder(MapLoader<?, ?> implementation) {
        return new Builder(implementation);
    }

    /// {@return the loader, or the store when it is a {@link MapStore}}
    public MapLoader<?, ?> implementation() {
        return implementation;
    }

    /// {@return whether the writes of the map go to the store: the implementation is a {@link MapStore}}
    public boolean writes() {
        return implementation instanceof MapStore<?, ?>;
    }

    /// [Duration#ZERO]: write-through; positive: write-behind after this delay.
    ///
    /// @return the flush delay, or zero for write-through
    public Duration writeDelay() {
        return writeDelay;
    }

    /// {@return whether writes are queued and stored later rather than before the map changes}
    public boolean writeBehind() {
        return writes() && writeDelay.isPositive();
    }

    /// Most entries given to one [MapStore#storeAll] or [MapStore#deleteAll] call.
    ///
    /// @return the maximum number of entries per external write batch
    public int writeBatchSize() {
        return writeBatchSize;
    }

    @Override
    public String toString() {
        return "MapStoreConfig[" + implementation.getClass().getName()
                + (writes()
                        ? (writeBehind()
                                ? ", write-behind " + writeDelay + ", batch " + writeBatchSize
                                : ", write-through")
                        : ", read-only")
                + "]";
    }

    /** Configures the external loader and the timing and size of write batches. */
    public static final class Builder {
        private final MapLoader<?, ?> implementation;
        private Duration writeDelay = Duration.ZERO;
        private int writeBatchSize = 500;

        private Builder(MapLoader<?, ?> implementation) {
            this.implementation = Objects.requireNonNull(implementation, "implementation");
        }

        /// [Duration#ZERO] (default): **write-through**. The primary calls
        /// [MapStore#store] or [MapStore#delete] under the partition lock, after the
        /// operation decided its write and before anything changes in memory; when the store throws,
        /// the map does not change, no event is published, and the operation fails with the store's
        /// message without being retried. A successful call is followed by the usual write: memory,
        /// backups, events. A write acknowledged to its caller is therefore in the store. Every
        /// operation on the partition waits for the store call: keep the store fast, or use
        /// write-behind.
        ///
        /// Positive: **write-behind**. The write completes in memory at once, and the key joins
        /// the queue of its partition with its new value; a later write of the same key replaces the
        /// queued value (coalescing) but keeps its place. Each data member stores the keys it is
        /// primary for, at least this delay after their first queued write, in batches of
        /// [#writeBatchSize], oldest first. A failed batch stays queued and is retried after
        /// this delay, doubled at each failure up to [#MAX_RETRY_DELAY]. The queue lives in the
        /// partition with the data: it is copied to the backups with each write and moves with the
        /// partition, so a pending write survives exactly what the written value survives (a crash of
        /// the primary, a migration). Guarantees: at least once, in order per key; the store ends with
        /// the last value of each key. A graceful shutdown first stores what its partitions have
        /// queued; a store call still running on a crashed member may land after the new primary
        /// stored the key again.
        ///
        /// @param v delay before flushing queued writes, or zero for write-through
        /// @return this builder for chaining
        public Builder writeDelay(Duration v) {
            Objects.requireNonNull(v, "writeDelay");
            if (v.isNegative()) {
                throw new IllegalArgumentException("writeDelay must not be negative: " + v);
            }
            writeDelay = v;
            return this;
        }

        /// Most entries per [MapStore#storeAll] or [MapStore#deleteAll] call (default 500).
        ///
        /// @param v maximum number of entries sent to the store per batch
        /// @return this builder for chaining
        public Builder writeBatchSize(int v) {
            if (v < 1) {
                throw new IllegalArgumentException("writeBatchSize must be >= 1: " + v);
            }
            writeBatchSize = v;
            return this;
        }

        /// Creates the store settings to pass to [MapConfig.Builder#store].
        ///
        /// @return a configuration capturing the selected settings
        public MapStoreConfig build() {
            return new MapStoreConfig(this);
        }
    }
}
