package io.fginc.legio.api;

/**
 * Receives the entries of a map that match a predicate, then keeps up with them: {@link LegioMap#follow}. It
 * is told a state, not events: which entries match and their values, then each difference, with nothing
 * missing in between.
 *
 * <p>Every call names a partition: a part of the map, from 0, always the same for a key. Keep the entries of
 * each partition apart, or remember the partition of each.
 *
 * <ul>
 *   <li>{@link #onStale}: what was held of the partition is in doubt. Its entries are given again;
 *   <li>{@link #onEntry} and {@link #onRemoved}: true as soon as they are called, in doubt or not;
 *   <li>{@link #onLoaded}: the partition is known again. What was in doubt and was not given again since the
 *       last {@code onStale} no longer matches: forget it.
 * </ul>
 *
 * Every partition starts in doubt, with nothing held. A change of member, a cut, a map cleared, or a follower
 * too slow all end in an {@code onStale}, then a new load: there is nothing to repair here.
 *
 * <p>Calls come one at a time, never on the caller's thread. A slow follower slows its own stream down, and is
 * told {@code onStale} when changes had to be dropped. An exception thrown here is logged and the next call
 * comes: do not throw after a partial change.
 */
public interface MapFollower<K, V> {

    /** The entry matches and has this value. Called again with the same value after a new load. */
    void onEntry(int partition, K key, V value);

    /** The entry no longer matches, or is gone: removed, expired or evicted. It may never have been given. */
    void onRemoved(int partition, K key);

    /**
     * What was given of the partition may be wrong or incomplete until its next {@link #onLoaded}.
     *
     * @param partition -1 for every partition
     */
    void onStale(int partition);

    /**
     * The partition was given in full.
     *
     * @param remaining partitions still in doubt; 0 when the whole view is up to date
     */
    void onLoaded(int partition, int remaining);

    /**
     * An entry was left out: the predicate threw on it, or it cannot be read here. If it was given before,
     * {@link #onRemoved} was called for it.
     */
    default void onUnreadable(int partition) {}

    /**
     * The registration ended without {@link Registration#close}: the member stopped, or the server refused
     * the client when it connected again. Nothing comes after this call.
     */
    default void onEnd(LegioException cause) {}
}
