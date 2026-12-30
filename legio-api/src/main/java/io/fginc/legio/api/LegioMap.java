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

    /**
     * Calls {@code listener} for every change of the map made after this returns. The registration lives
     * as long as this member or client: nothing is kept for one that is away. {@code clear} gives no event.
     *
     * @param includeValue whether the events carry the old and new values (more traffic)
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_ENTRY_LISTENER}
     */
    default MapRegistration addEntryListener(MapListener<K, V> listener, boolean includeValue) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_ENTRY_LISTENER, null);
    }

    /**
     * Same for the changes of one key, present or not. The member that holds the key filters them: the
     * changes of other keys are not sent.
     *
     * <pre>{@code
     * try (var r = prices.addEntryListener("EURUSD", e -> show(e.newValue()), true)) { ... }
     * }</pre>
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_ENTRY_LISTENER}
     */
    default MapRegistration addEntryListener(K key, MapListener<K, V> listener, boolean includeValue) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_ENTRY_LISTENER, null);
    }

    /**
     * Same for the entries that match {@code predicate}, seen as a map of their own and filtered by the
     * members that hold them. An entry that starts to match is {@code ADDED}, one that matched and still
     * does is {@code UPDATED}, one that no longer matches is {@code REMOVED}; the value that does not
     * match is never sent. A removal, an expiry or an eviction comes when the old value matched.
     *
     * @throws IllegalArgumentException if the predicate cannot be read
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_ENTRY_LISTENER}
     */
    default MapRegistration addEntryListener(MapPredicate predicate, MapListener<K, V> listener, boolean includeValue) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_ENTRY_LISTENER, null);
    }
}
