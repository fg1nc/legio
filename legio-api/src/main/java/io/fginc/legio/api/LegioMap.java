package io.fginc.legio.api;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/** Partitioned map. Conditional writes are atomic on the primary. Batch operations
 * are atomic per key and may apply partially. All participants must agree on the codecs. */
public interface LegioMap<K, V> extends LegioEntries<K, V> {
    /** Maximum entries in a portable batch or cursor page. */
    int MAX_ENTRIES = 64;

    /** Maximum asynchronous operations in progress on one member or client, over all its maps. */
    int MAX_ASYNC = 1024;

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

    /**
     * {@link #get} without waiting: the same value and the same guarantees, in a future that fails with the
     * exception {@code get} throws. An invalid argument throws here, and nothing is sent.
     *
     * <p>What the six asynchronous operations share:
     *
     * <ul>
     *   <li>The application's callbacks never run on a thread of the network: they may wait.
     *   <li>At most {@link #MAX_ASYNC} operations are in progress. Beyond, the future fails at once with a
     *       {@link java.util.concurrent.RejectedExecutionException} and nothing is sent: wait for an
     *       earlier future before you try again.
     *   <li>The timeouts are those of the synchronous calls. A write whose answer was lost fails with an
     *       {@link UnknownOutcomeException}: it may have been applied.
     *   <li>Cancelling the future prevents only an operation that has not started. One already sent goes
     *       on, may still write, and keeps its place until it ends.
     *   <li>Operations in progress together have no order between them, even on the same key. Chain the
     *       second one to the first with {@link CompletableFuture#thenCompose}.
     * </ul>
     *
     * <pre>{@code
     * prices.putAsync("EURUSD", "1.08")
     *         .thenCompose(previous -> prices.getAsync("EURUSD"))
     *         .thenAccept(current -> show(current));
     * }</pre>
     */
    CompletableFuture<V> getAsync(K key);

    /** {@link #put(Object, Object)} without waiting, like {@link #getAsync}: gives the previous value, or null. */
    CompletableFuture<V> putAsync(K key, V value);

    /** Like {@link #putAsync}, when the previous value is of no interest. */
    CompletableFuture<Void> setAsync(K key, V value);

    /** {@link #remove(Object)} without waiting, like {@link #getAsync}: gives the previous value, or null. */
    CompletableFuture<V> removeAsync(K key);

    /** Like {@link #removeAsync}, when only its effect matters: true if the key was present. */
    CompletableFuture<Boolean> deleteAsync(K key);

    /**
     * {@link #putAll} without waiting, like {@link #getAsync}. A batch counts for one operation. When the
     * future fails, part of the entries may be written, as with {@code putAll}.
     */
    CompletableFuture<Void> putAllAsync(Map<K, V> entries);

    /** Null starts a scan. The cursor is map-specific. A scan is not a snapshot. */
    MapPage<Map.Entry<K, V>> page(String cursor, int limit);

    /**
     * Calls {@code listener} for every change of the map made after this returns. The registration lives
     * as long as this member or client: nothing is kept for one that is away. {@code clear} gives no event.
     *
     * @param includeValue whether the events carry the old and new values (more traffic)
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_ENTRY_LISTENER}
     */
    default Registration addEntryListener(MapListener<K, V> listener, boolean includeValue) {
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
    default Registration addEntryListener(K key, MapListener<K, V> listener, boolean includeValue) {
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
    default Registration addEntryListener(MapPredicate predicate, MapListener<K, V> listener, boolean includeValue) {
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

    /**
     * Drops an entry from the members' memory, whatever the type of its value, and leaves the database
     * behind the map as it is: a write still waiting to be stored there is stored, and the next read loads
     * the key again. In a map without a database, the value is gone for good. Listeners get an
     * {@code EVICTED} event with the old value. To remove the entry from the database too, use {@code remove}.
     *
     * @return true if the map held the entry
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_EVICT}
     */
    default boolean evict(K key) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_EVICT, null);
    }

    /**
     * Same for every entry, one {@code EVICTED} event each, where {@code clear} gives none. An entry written
     * meanwhile may stay. A client needs the operator token, as for {@code clear}.
     *
     * @throws LegioException if part of the map did not answer; other entries may be evicted already, and
     *                        calling again is safe
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_EVICT}
     */
    default void evictAll() {
        throw new UnsupportedCapabilityException(Capabilities.MAP_EVICT, null);
    }

    /**
     * Writes a value that the database behind the map never sees, with the map's lifetime. Everything else is
     * as with {@code put}: backup copies, disk journal, events. An earlier write still waiting to be stored is
     * stored all the same. Once the entry is evicted or expired, a read gives the value of the database
     * again; the next ordinary write of the key is stored as usual. In a map without a database, this is a
     * {@code put}.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_PUT_TRANSIENT}
     */
    default void putTransient(K key, V value) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_PUT_TRANSIENT, null);
    }

    /**
     * Same with a lifetime. Zero disables expiry. A positive duration is at least one millisecond.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_PUT_TRANSIENT}
     */
    default void putTransient(K key, V value, Duration ttl) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_PUT_TRANSIENT, null);
    }

    /**
     * Stores in the database the writes that wait for it, without waiting for the map's write delay. When
     * this returns, the database has accepted every write of the map that any member or client saw succeed
     * before the call, or a later value of its key. A write made during the call may still wait. Returns at
     * once when no write can wait: no database, or one written to with each change. A client needs the operator
     * token.
     *
     * @throws LegioException if the database refused a write, or if part of the map could not confirm its own;
     *                        some writes may be stored, the others still wait and are tried again
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_FLUSH}
     */
    default void flush() {
        throw new UnsupportedCapabilityException(Capabilities.MAP_FLUSH, null);
    }

    /**
     * Reads these keys from the database behind the map: those the map does not hold, or all of them with
     * {@code replaceExisting}. A value written while they are read, or still waiting to be stored, is newer
     * than the database and is kept. A key the database lacks keeps the value it has in the map, if any. A
     * loaded value takes the map's lifetime. Replacing a value gives an {@code UPDATED} event, loading an
     * absent key gives none.
     *
     * @param keys at most {@link #MAX_ENTRIES}
     * @return how many of these keys the map holds in the end
     * @throws LegioException if the map has no database, or if the database failed; other keys may be loaded
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_LOAD_KEYS}
     */
    default int loadAll(Set<K> keys, boolean replaceExisting) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_LOAD_KEYS, null);
    }

    /**
     * Gives {@code follower} the entries that match {@code predicate}, then every change of them, without a gap
     * in between: the state of each partition, then its changes, in one ordered stream from the member that
     * holds it. The members test the predicate: other entries are not sent.
     *
     * <p>Returns once every data member knows the follower; the entries come after, on another thread. To read
     * the result as a local map, use a query cache (module {@code legio-query-cache}).
     *
     * @throws IllegalArgumentException if the predicate cannot be read
     * @throws LegioException if the map is encrypted: the members cannot test its values
     * @throws UnsupportedCapabilityException without {@link Capabilities#MAP_FOLLOW}
     */
    default Registration follow(MapPredicate predicate, MapFollower<K, V> follower) {
        throw new UnsupportedCapabilityException(Capabilities.MAP_FOLLOW, null);
    }
}
