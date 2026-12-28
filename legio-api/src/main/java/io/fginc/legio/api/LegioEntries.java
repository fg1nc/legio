package io.fginc.legio.api;

/**
 * Operations available on partitioned and replicated maps. Null keys and values are forbidden.
 * Put and remove return the previous value, or null for absence. A lost answer may throw
 * {@link UnknownOutcomeException}. Do not replay a mutation blindly.
 */
public interface LegioEntries<K, V> {
    String name();

    V get(K key);

    boolean containsKey(K key);

    V put(K key, V value);

    V remove(K key);

    int size();
    /** Requires operator privileges over HTTP. */
    void clear();
}
