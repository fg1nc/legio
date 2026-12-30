package io.fginc.legio.api;

import java.util.List;

/**
 * Several values under one key. The values of a key are distinct and keep the order in which they were
 * added. Two values are equal when their encoded texts are equal.
 *
 * <p>Each operation is atomic on its key: two writers never lose a value to each other. The values of a
 * key form one entry, so a change rewrites them all on the primary and sends them all to the
 * backups. Keep the lists short, and spread the values that change often over several keys.
 *
 * <p>Keys follow {@link TextEntries#key}. An operation is sent once. A write whose answer is lost throws
 * an {@link UnknownOutcomeException}. Calling {@code add} or {@code remove} again then gives the content
 * you wanted, never the value twice, but its answer may be {@code false} because the first call had
 * worked. The values taken by a lost {@code removeAll} are gone.
 */
public interface LegioMultiMap<K, V> {
    /** Most values one key holds. */
    int MAX_VALUES = 10_000;

    /** Most bytes the values of one key hold together, once encoded in UTF-8. */
    int MAX_BYTES = 1 << 20;

    String name();

    /**
     * Adds the value after those the key holds. False when the key already holds it: it keeps its place.
     *
     * @throws IllegalStateException if the key would exceed {@link #MAX_VALUES} or {@link #MAX_BYTES}.
     *                               Nothing was changed
     */
    boolean add(K key, V value);

    /** The values of the key, oldest first, read in one step. Empty when it has none. */
    List<V> values(K key);

    /** How many values the key holds, without reading them. */
    int count(K key);

    /** Removes the value. False when the key does not hold it. The key disappears with its last value. */
    boolean remove(K key, V value);

    /**
     * Removes the key and returns the values it held, oldest first, in one step. Empty when it had none.
     * A codec reads them after the removal: if it fails, the caller gets its exception and the values are gone.
     */
    List<V> removeAll(K key);
}
