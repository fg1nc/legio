package io.fginc.legio;

/// A local view of small reference data. Concurrent writes converge by timestamp.
public interface ReplicatedMap<K, V> extends java.util.Map<K, V> {
    /// Replace a value only if the previous value can be returned as the requested type.
    V putChecked(K key, V value, Class<V> type);
    /// Remove a value only if it can be returned as the requested type.
    V removeChecked(K key, Class<V> type);
}
