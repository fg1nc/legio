package io.fginc.legio.jcache;

import javax.cache.Cache;

/**
 * An entry of a {@link LegioCache}, as its iterator gives it and as a cache writer receives it.
 *
 * @param <K> key type
 * @param <V> value type
 */
public record LegioCacheEntry<K, V>(K key, V value) implements Cache.Entry<K, V> {

    @Override
    public K getKey() {
        return key;
    }

    @Override
    public V getValue() {
        return value;
    }

    /** Unwraps to this entry; anything else is refused. */
    @Override
    public <T> T unwrap(Class<T> type) {
        if (type.isInstance(this)) return type.cast(this);
        throw new IllegalArgumentException("A Legio cache entry does not unwrap to " + type.getName());
    }
}
