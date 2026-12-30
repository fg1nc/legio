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

    /**
     * Writes with a lifetime and a maximum idle time of its own, whatever the map's settings. The entry
     * expires at the first of the two deadlines: {@code ttl} after this write, or {@code maxIdle} after
     * the last write or read by {@code get}, {@code getAll} or {@code containsKey}. Zero disables one. A
     * positive duration is at least one millisecond. The next write without these arguments takes the
     * map's settings again.
     *
     * @return the previous value, or null
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_MAX_IDLE}
     */
    default V put(K key, V value, Duration ttl, Duration maxIdle) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_MAX_IDLE, null);
    }

    /**
     * Same, only if the key is absent. True if inserted. An existing entry keeps its value and both
     * deadlines, and a refused attempt renews neither.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_MAX_IDLE}
     */
    default boolean putIfAbsent(K key, V value, Duration ttl, Duration maxIdle) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_MAX_IDLE, null);
    }

    /**
     * Makes an entry expire {@code ttl} from now, without sending its value. Atomic on the primary. Zero
     * removes the lifetime. A positive duration is at least one millisecond. The entry keeps its value,
     * whatever its type, and its maximum idle time, whose count starts again. Listeners get no event.
     *
     * @return true if the entry was there; false, and nothing changes, if it is absent or expired
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_SET_TTL}
     */
    default boolean setTtl(K key, Duration ttl) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_SET_TTL, null);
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

    /**
     * Removes the entries that match {@code predicate}, found by the members that hold them: no key comes
     * here. An index declared for the map is used when the predicate allows it.
     *
     * <pre>{@code
     * long removed = sessions.removeAll(new MapPredicate("this = 'closed'"));
     * }</pre>
     *
     * Each removal is atomic, and the condition holds at that moment; the call as a whole is not atomic.
     * An entry present during the whole call is examined once. One that starts to match meanwhile may or may
     * not be removed. A matching entry that is not text stays.
     *
     * @return how many entries were removed
     * @throws IllegalArgumentException if the predicate cannot be read: nothing was removed
     * @throws ClassCastException once the others are removed, if a matching entry is not text
     * @throws UnknownOutcomeException if the call stopped after it removed, or may have removed, some of them.
     *         Calling again is safe: it removes what matches then
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_REMOVE_ALL_PREDICATE}
     */
    default long removeAll(MapPredicate predicate) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_REMOVE_ALL_PREDICATE, null);
    }

    /**
     * Applies {@code processor} to each entry that matches {@code predicate}, with the same guarantees as
     * {@link #removeAll(MapPredicate)}, and at most once per entry.
     *
     * <pre>{@code
     * long closed = orders.executeOnEntries(
     *         new Compute.Processor(Compute.Mutation.SET, "closed"), new MapPredicate("this = 'paid'"));
     * }</pre>
     *
     * The processor's value is the stored text, as the map's value codec writes it. A processor that is not
     * one of the {@link Compute.Mutation}s, or needs its results, is Java code: it runs with the map of a
     * member.
     *
     * @return how many entries the processor ran on
     * @throws UnknownOutcomeException if the call stopped after it changed, or may have changed, some entries.
     *         Nothing was sent twice. Calling again runs the processor again on the entries that still match
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_EXECUTE_ON_ENTRIES}
     */
    default long executeOnEntries(Compute.Processor processor, MapPredicate predicate) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_EXECUTE_ON_ENTRIES, null);
    }
}
