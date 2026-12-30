package io.fginc.legio.api;

import java.time.Duration;
import java.util.Map;
import java.util.Set;

/** Partitioned map. Conditional writes are atomic on the primary. Batch operations
 * are atomic per key and may apply partially. All participants must agree on the codecs. */
public interface LegioMap<K, V> extends LegioEntries<K, V> {
    /** Maximum entries in a portable batch or cursor page. */
    int MAX_ENTRIES = 64;

    /** Zero disables expiry. A positive duration is at least one millisecond. */
    V put(K key, V value, Duration ttl);

    /** True if inserted. */
    boolean putIfAbsent(K key, V value);

    /**
     * Same with a lifetime, set in the same atomic step. Zero disables expiry. A positive duration is
     * at least one millisecond. An existing value keeps its own lifetime.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_PUT_IF_ABSENT_TTL}
     */
    default boolean putIfAbsent(K key, V value, Duration ttl) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_PUT_IF_ABSENT_TTL, null);
    }

    /** True if an existing value was replaced. */
    boolean replace(K key, V value);
    /** Compare encoded values and replace on a match. */
    boolean replace(K key, V expected, V value);
    /** Compare encoded values and remove on a match. */
    boolean remove(K key, V expected);

    Map<K, V> getAll(Set<K> keys);

    void putAll(Map<K, V> entries);

    Map<K, V> removeAll(Set<K> keys);
    /** Null starts a scan. The cursor is map-specific. A scan is not a snapshot. */
    MapPage<Map.Entry<K, V>> page(String cursor, int limit);
}
