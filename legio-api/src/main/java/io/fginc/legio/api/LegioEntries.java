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

    /**
     * Calls {@code listener} for every change that the local copy of a replicated map shows after this returns,
     * wherever it was made. The registration lives as long as this member or client. Two members can see
     * different events: a value replaced before it reached this copy gives none, and writing again the same value
     * gives none. {@code clear} gives one {@code REMOVED} per entry. {@link LegioMap} redefines this method
     * for partitioned maps, with other rules.
     *
     * @param includeValue whether the events carry the old and new values
     * @throws UnsupportedCapabilityException without {@link Capabilities#REPLICATED_ENTRY_LISTENER}
     */
    default MapRegistration addEntryListener(MapListener<K, V> listener, boolean includeValue) {
        throw new UnsupportedCapabilityException(Capabilities.REPLICATED_ENTRY_LISTENER, null);
    }

    /**
     * Same for the changes of one key, present or not.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#REPLICATED_ENTRY_LISTENER}
     */
    default MapRegistration addEntryListener(K key, MapListener<K, V> listener, boolean includeValue) {
        throw new UnsupportedCapabilityException(Capabilities.REPLICATED_ENTRY_LISTENER, null);
    }

    /**
     * Same for the entries that match {@code predicate}, seen as a map of their own: an entry that starts to
     * match is {@code ADDED}, one that no longer matches is {@code REMOVED}.
     *
     * @throws IllegalArgumentException if the predicate cannot be read
     * @throws UnsupportedCapabilityException without {@link Capabilities#REPLICATED_ENTRY_LISTENER}
     */
    default MapRegistration addEntryListener(MapPredicate predicate, MapListener<K, V> listener, boolean includeValue) {
        throw new UnsupportedCapabilityException(Capabilities.REPLICATED_ENTRY_LISTENER, null);
    }
}
