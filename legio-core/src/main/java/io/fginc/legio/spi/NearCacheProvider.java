package io.fginc.legio.spi;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Consumer;
import java.util.function.Supplier;

/// Optional local cache of serialized primary reads. An encrypted map only exposes sealed
/// values and stored keys to this service. The member checks quorum before consulting it.
public interface NearCacheProvider {
    /// Baseline for DEFAULT and new builders. Called only if cache settings are requested.
    Settings defaults();

    /// Creates an empty cache. Subscriptions are created on demand and owned by the member.
    Cache create(String name, Settings settings, Source source, Clock clock);

    /// Requires a unique provider when a near cache is configured.
    static NearCacheProvider load() {
        return Providers.require(NearCacheProvider.class, "legio-nearcache");
    }

    /// The effective options of a single map. Zero duration means no local age or idle limit.
    record Settings(
            int maxSize,
            EvictionPolicy evictionPolicy,
            Duration timeToLive,
            Duration maxIdle,
            boolean cacheMisses,
            boolean invalidateOnChange) {}

    /// A serialized value (null on a miss or an existence check), the presence flag, the
    /// primary's stream epoch and the remaining lifetime from the start of the read.
    /// A zero lifetime forbids keeping a present value.
    record Read(byte[] value, boolean present, long epoch, long cacheMillis) {}

    /// A snapshot of local occupancy and cumulative counters.
    record Stats(
            long entries,
            long bytes,
            long hits,
            long misses,
            long invalidations,
            long partitionResets,
            long evictions,
            long expirations) {}

    /// Callbacks bound to one map. No map contents are requested during subscription.
    interface Source {
        int partitionOf(byte[] key);

        AutoCloseable subscribe(Invalidations sink);
    }

    /// The primary stream reports changed keys and partition gaps. After reset, responses
    /// from a known earlier epoch must never populate that partition.
    interface Invalidations {
        void invalidate(byte[] key);

        void reset(int partition, long epoch);
    }

    /// Stored keys affected by one write. May be visited more than once, until the write ends.
    @FunctionalInterface
    interface Keys {
        void forEach(Consumer<byte[]> visitor);
    }

    /// The member closes the scope on both success and failure of a local write.
    @FunctionalInterface
    interface Write extends AutoCloseable {
        @Override
        void close();
    }

    /// One cache per map. Calls may be concurrent with invalidations and shutdown.
    interface Cache extends AutoCloseable {
        /// Invokes load at most once. An invalidation during the load takes precedence.
        Read read(byte[] key, boolean contains, Supplier<Read> load);

        /// Same without waiting for the load. The caller's thread may wait, as for a subscription. The
        /// default waits for the load on it: right, but it holds one thread per read in progress.
        default CompletableFuture<Read> readAsync(
                byte[] key, boolean contains, Supplier<CompletableFuture<Read>> load) {
            try {
                return CompletableFuture.completedFuture(
                        read(key, contains, () -> load.get().join()));
            } catch (CompletionException failure) {
                return CompletableFuture.failedFuture(failure.getCause() == null ? failure : failure.getCause());
            }
        }

        /// Invalidate the affected keys before the write and again when the scope closes.
        Write writing(Keys keys);

        /// A map-wide mutation such as clear or a processor with an unknown set of keys.
        Write writingAll();

        void resetAll();

        Stats stats();

        @Override
        void close();
    }
}
