package io.fginc.legio;

/**
 * One change of an entry, as an {@link EntryListener} receives it.
 *
 * @param type     what happened
 * @param map      the map's name
 * @param key      the entry's key
 * @param oldValue the value before the change; {@code null} for {@link Type#ADDED}, or when the
 *                 listener was registered without values
 * @param newValue the value after the change; {@code null} for a removal, an expiry, an eviction,
 *                 or when the listener was registered without values
 */
public record EntryEvent<K, V>(Type type, String map, K key, V oldValue, V newValue) {

    /** Kinds of change. */
    public enum Type {
        /** A value was stored for an absent key. */
        ADDED,
        /** A present value was replaced (even by an equal one). */
        UPDATED,
        /** The key was removed. */
        REMOVED,
        /** The entry expired (time to live or max idle), noticed by its primary. */
        EXPIRED,
        /** The entry was evicted because the map was over its maximum size. */
        EVICTED
    }
}
