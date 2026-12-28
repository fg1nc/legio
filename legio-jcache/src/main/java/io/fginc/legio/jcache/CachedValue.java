package io.fginc.legio.jcache;

/**
 * What a cache stores in its Legio map for each key: the value and when it expires. Public only
 * because the members rebuild it by reflection; applications use {@link javax.cache.Cache}.
 *
 * @param value     the cached value
 * @param expiresAt when the entry expires, in milliseconds since the epoch; {@link Long#MAX_VALUE}:
 *                  never
 * @param version   drawn at random at each write, kept when only the expiry changes: tells a write
 *                  from a touch in the map's events
 * @param writtenAt when the value was written, in milliseconds since the epoch
 * @param <V>       value type
 */
public record CachedValue<V>(V value, long expiresAt, long version, long writtenAt) {

    /** An expiry that never comes. */
    public static final long NEVER = Long.MAX_VALUE;

    /** Whether the entry is still alive at {@code now}. */
    public boolean liveAt(long now) {
        return expiresAt > now;
    }

    /** The same value and version, expiring at {@code at}. */
    public CachedValue<V> withExpiresAt(long at) {
        return new CachedValue<>(value, at, version, writtenAt);
    }
}
