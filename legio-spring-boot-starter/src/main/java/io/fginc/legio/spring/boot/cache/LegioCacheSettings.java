package io.fginc.legio.spring.boot.cache;

import io.fginc.legio.MapConfig;
import io.fginc.legio.NearCacheConfig;
import java.time.Duration;

/**
 * Settings of one Spring cache, or the defaults of every cache ({@code legio.cache.defaults}). A
 * component left {@code null} takes the default's value.
 *
 * <pre>{@code
 * legio.cache.caches.products.time-to-live=10m
 * legio.cache.caches.products.max-size=50000
 * legio.cache.caches.products.near-cache.enabled=true
 * }</pre>
 *
 * @param timeToLive lifetime of an entry after it was written; {@code null} or zero: no limit
 * @param maxSize entries kept per member before the least recently used are evicted; {@code null}
 *     or zero: no limit
 * @param nearCache copy of the entries read in this JVM, so that reading them again needs no network
 *     call
 */
public record LegioCacheSettings(Duration timeToLive, Integer maxSize, NearCache nearCache) {

    /** No lifetime, no size limit, no near cache. */
    public static final LegioCacheSettings NONE = new LegioCacheSettings(null, null, null);

    public LegioCacheSettings {
        if (timeToLive != null && timeToLive.isNegative()) {
            throw new IllegalArgumentException("time-to-live must not be negative: " + timeToLive);
        }
        if (maxSize != null && maxSize < 0) {
            throw new IllegalArgumentException("max-size must not be negative: " + maxSize);
        }
    }

    /**
     * The near cache of a Spring cache. A value read from it may be outdated for the few
     * milliseconds an invalidation takes, and at most {@code timeToLive} after a lost one.
     *
     * @param enabled whether this JVM keeps the entries it reads
     * @param maxSize entries kept in this JVM; {@code null}: 10,000
     * @param timeToLive longest time an entry stays in this JVM; {@code null}: 5 minutes
     */
    public record NearCache(Boolean enabled, Integer maxSize, Duration timeToLive) {

        public NearCache {
            if (maxSize != null && maxSize <= 0) {
                throw new IllegalArgumentException("near-cache.max-size must be positive: " + maxSize);
            }
            if (timeToLive != null && (timeToLive.isNegative() || timeToLive.isZero())) {
                throw new IllegalArgumentException("near-cache.time-to-live must be positive: " + timeToLive);
            }
        }

        NearCache orElse(NearCache defaults) {
            if (defaults == null) return this;
            return new NearCache(
                    enabled != null ? enabled : defaults.enabled,
                    maxSize != null ? maxSize : defaults.maxSize,
                    timeToLive != null ? timeToLive : defaults.timeToLive);
        }

        boolean on() {
            return Boolean.TRUE.equals(enabled);
        }
    }

    /** These settings, each missing one taken from {@code defaults}. */
    public LegioCacheSettings orElse(LegioCacheSettings defaults) {
        if (defaults == null) return this;
        return new LegioCacheSettings(
                timeToLive != null ? timeToLive : defaults.timeToLive,
                maxSize != null ? maxSize : defaults.maxSize,
                nearCache != null ? nearCache.orElse(defaults.nearCache) : defaults.nearCache);
    }

    /** The lifetime given to each write, or {@code null} to keep the map's own. */
    Duration entryTimeToLive() {
        return timeToLive == null || timeToLive.isZero() ? null : timeToLive;
    }

    /** The settings of the map behind the cache: lifetime, size limit and near cache. */
    public MapConfig toMapConfig() {
        var map = MapConfig.builder();
        if (entryTimeToLive() != null) map.timeToLive(timeToLive);
        if (maxSize != null && maxSize > 0) map.maxSize(maxSize);
        if (nearCache != null && nearCache.on()) {
            var near = NearCacheConfig.builder();
            if (nearCache.maxSize() != null) near.maxSize(nearCache.maxSize());
            if (nearCache.timeToLive() != null) near.timeToLive(nearCache.timeToLive());
            map.nearCache(near.build());
        }
        return map.build();
    }
}
