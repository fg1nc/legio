package io.fginc.legio;

import java.time.Duration;

/// A local view of small reference data. Concurrent writes converge by timestamp.
///
/// An entry written with a time to live carries an absolute deadline: the date of the write plus the
/// time to live. Every member holds the same deadline and hides the entry once its own clock reaches it,
/// so clocks apart by a second make it disappear a second apart. Keep the clocks synchronized (NTP)
/// well within the shortest time to live in use. A later write replaces the entry and its deadline: any
/// write without a time to live, such as [#put(Object, Object)], `replace`, `compute` or `Entry.setValue`,
/// makes it permanent. An expired value never comes back, whichever member still holds a copy.
public interface ReplicatedMap<K, V> extends java.util.Map<K, V> {
    /// Stores the value, which expires `ttl` after this write, and returns the previous local value. A
    /// `ttl` below one millisecond counts as one millisecond.
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @param ttl lifetime from this write, or `Duration.ZERO` to never expire, like `put(key, value)`
    /// @return the previous value, or `null` if the key was absent or expired
    /// @throws IllegalArgumentException when `ttl` is negative; nothing is written
    V put(K key, V value, Duration ttl);

    /// Replace a value only if the previous value can be returned as the requested type.
    V putChecked(K key, V value, Class<V> type);

    /// [#putChecked(Object, Object, Class)] with a time to live, like [#put(Object, Object, Duration)].
    V putChecked(K key, V value, Class<V> type, Duration ttl);
    /// Remove a value only if it can be returned as the requested type.
    V removeChecked(K key, Class<V> type);
}
