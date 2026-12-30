package io.fginc.legio.api;

/**
 * One change of a map entry, as a {@link MapListener} receives it.
 *
 * @param type     what happened to the entry; for a listener with a {@link MapPredicate}, what happened to
 *                 the set of entries that match
 * @param key      the entry's key
 * @param oldValue the value before; {@code null} for {@link Type#ADDED}, and without {@code includeValue}
 * @param newValue the value after; {@code null} for a removal, an expiry or an eviction, and without
 *                 {@code includeValue}
 */
public record MapEvent<K, V>(Type type, K key, V oldValue, V newValue) {

    public enum Type {
        ADDED,
        UPDATED,
        REMOVED,
        /** The entry's lifetime ended. */
        EXPIRED,
        /** The map was over its maximum size. */
        EVICTED
    }
}
