package io.fginc.legio;

import io.fginc.legio.api.Consistency;
import io.fginc.legio.spi.EvictionPolicy;
import io.fginc.legio.spi.NearCacheProvider;
import io.fginc.legio.spi.NearCacheProvider.Settings;
import java.time.Duration;
import java.util.Objects;

/**
 * Settings of a map's near cache: a copy, in the JVM that reads, of the entries it read, so that
 * reading them again needs no network call. Set per map with {@link MapConfig.Builder#nearCache};
 * only the JVMs that read the map use it (typically lite members and applications that read far
 * more than they write); the data members need not have it.
 *
 * <pre>{@code
 * LegioConfig.builder()
 *     .map("products", MapConfig.builder()
 *         .nearCache(NearCacheConfig.builder().maxSize(50_000).build())
 *         .build())
 * }</pre>
 *
 * <p><b>Consistency.</b> A read served by the near cache returns a value the map held, possibly an
 * outdated one. Each primary sends this JVM the keys it changes (writes, removals, expiries,
 * evictions, entry processors, {@code clear}); a cached entry is dropped when that invalidation
 * arrives, usually within milliseconds. When invalidations may have been missed (a primary crashed
 * before sending them, a partition changed primary without continuity, this JVM was cut off from a
 * primary), the whole partition's cached entries are dropped as soon as the gap is detected: at the
 * latest {@code callTimeout} after the stream of that partition reaches this JVM again. Writes made
 * through this JVM drop its own copy at once (read your writes). Whatever happens, no entry stays
 * longer than {@link #timeToLive()}: this bounds how long a value can be outdated after a loss that
 * no stream could show. A cached value also honors the lifetime left on the primary when read,
 * including its maximum idle time. Local hits do not extend that lifetime. Reads with
 * {@link Consistency#QUORUM} or {@link Consistency#ALL} never use the near cache.
 */
public final class NearCacheConfig {

    /** Defaults supplied by the cache module. Referencing this constant alone never loads it. */
    public static final NearCacheConfig DEFAULT = new NearCacheConfig(null);

    private volatile Settings settings;

    private NearCacheConfig(Settings settings) {
        this.settings = settings;
    }

    // Only DEFAULT is lazy. A missing provider must not poison class initialization.
    private Settings settings() {
        Settings value = settings;
        if (value != null) return value;
        synchronized (this) {
            if (settings == null) {
                settings = new Builder(NearCacheProvider.load().defaults()).checked();
            }
            return settings;
        }
    }

    /// Starts a local read cache policy with the settings of [#DEFAULT].
    ///
    /// @return a new builder with the default policy
    public static Builder builder() {
        return DEFAULT.toBuilder();
    }

    /// {@return A builder holding these settings, to derive a variant}
    public Builder toBuilder() {
        return new Builder(settings());
    }

    /// {@return maximum number of entries kept in this JVM for the map}
    public int maxSize() {
        return settings().maxSize();
    }

    /// {@return which entry leaves the near cache when it is full}
    public EvictionPolicy evictionPolicy() {
        return settings().evictionPolicy();
    }

    /// {@return longest time an entry stays cached after it was read; {@link Duration#ZERO}: no limit}
    public Duration timeToLive() {
        return settings().timeToLive();
    }

    /// An entry not read from the near cache for this long is dropped; [Duration#ZERO]: never.
    ///
    /// @return the local idle timeout, or zero to disable it
    public Duration maxIdle() {
        return settings().maxIdle();
    }

    /// {@return whether a key found absent is remembered as absent}
    public boolean cacheMisses() {
        return settings().cacheMisses();
    }

    /// {@return whether the primaries send this JVM invalidations; see {@link Builder#invalidateOnChange}}
    public boolean invalidateOnChange() {
        return settings().invalidateOnChange();
    }

    @Override
    public String toString() {
        return "NearCacheConfig[maxSize=" + maxSize() + ", timeToLive=" + timeToLive() + ", maxIdle=" + maxIdle()
                + (cacheMisses() ? ", cacheMisses" : "") + (invalidateOnChange() ? "" : ", no invalidation") + "]";
    }

    /** Configures local entry limits, expiry and invalidation for a map's near cache. */
    public static final class Builder {
        private int maxSize;
        private EvictionPolicy evictionPolicy;
        private Duration timeToLive;
        private Duration maxIdle;
        private boolean cacheMisses;
        private boolean invalidateOnChange;

        private Builder(Settings initial) {
            maxSize(initial.maxSize());
            evictionPolicy(initial.evictionPolicy());
            timeToLive(initial.timeToLive());
            maxIdle(initial.maxIdle());
            cacheMisses(initial.cacheMisses());
            invalidateOnChange(initial.invalidateOnChange());
        }

        /// Maximum number of entries kept (default 10 000, at least 1).
        ///
        /// @param v entry count at which the configured eviction policy applies
        /// @return this builder for chaining
        public Builder maxSize(int v) {
            if (v < 1) {
                throw new IllegalArgumentException("maxSize must be >= 1: " + v);
            }
            maxSize = v;
            return this;
        }

        /// [EvictionPolicy#LRU] by default (the least recently read entry leaves), or
        /// [EvictionPolicy#LFU], or your own; a policy other than LRU picks among the 16 least recently
        /// read entries.
        ///
        /// @param v policy for selecting entries to evict at the limit
        /// @return this builder for chaining
        public Builder evictionPolicy(EvictionPolicy v) {
            evictionPolicy = Objects.requireNonNull(v, "evictionPolicy");
            return this;
        }

        /// Longest time an entry stays cached after it was read (default 5 minutes; [Duration#ZERO]: no
        /// limit). Invalidations normally drop an entry much sooner; this delay bounds how long an
        /// outdated value can be served after a loss no stream reveals (a primary that crashes with a
        /// write it neither replicated nor announced, a cut-off side that wrote during a network split).
        /// Keep it unless every write goes through this JVM.
        ///
        /// @param v lifetime after a write, or zero to disable time-based expiry
        /// @return this builder for chaining
        public Builder timeToLive(Duration v) {
            timeToLive = nonNegative(v, "timeToLive");
            return this;
        }

        /// An entry not read from the near cache for this long is dropped (default [Duration#ZERO]:
        /// never).
        ///
        /// @param v maximum idle duration, or zero to disable idle expiry
        /// @return this builder for chaining
        public Builder maxIdle(Duration v) {
            maxIdle = nonNegative(v, "maxIdle");
            return this;
        }

        /// `true` remembers keys found absent, so that asking again for a missing key needs no network
        /// call (default `false`). An addition by any member invalidates the miss like any change. With a
        /// `MapLoader`, a row added to the database behind Legio's back is seen only after [#timeToLive].
        ///
        /// @param v whether to remember missing keys locally
        /// @return this builder for chaining
        public Builder cacheMisses(boolean v) {
            cacheMisses = v;
            return this;
        }

        /// `true` (default) subscribes this JVM to the map's changes: each primary sends it the keys that
        /// change. `false` sends nothing: for reference data that never changes, or may be read up to
        /// [#timeToLive] late; then a time to live is required. Writes made through this JVM always drop
        /// its own copy.
        ///
        /// @param v whether updates from the cluster invalidate cached values
        /// @return this builder for chaining
        public Builder invalidateOnChange(boolean v) {
            invalidateOnChange = v;
            return this;
        }

        ///
        ///
        /// @return a configuration capturing the selected settings
        /// @throws IllegalArgumentException without invalidation and without a time to live
        public NearCacheConfig build() {
            return new NearCacheConfig(checked());
        }

        private Settings checked() {
            if (!invalidateOnChange && timeToLive.isZero()) {
                throw new IllegalArgumentException(
                        "A near cache without invalidation needs a timeToLive: its entries would never be refreshed");
            }
            return new Settings(maxSize, evictionPolicy, timeToLive, maxIdle, cacheMisses, invalidateOnChange);
        }

        private static Duration nonNegative(Duration v, String name) {
            Objects.requireNonNull(v, name);
            if (v.isNegative()) {
                throw new IllegalArgumentException(name + " must not be negative: " + v);
            }
            return v;
        }
    }
}
