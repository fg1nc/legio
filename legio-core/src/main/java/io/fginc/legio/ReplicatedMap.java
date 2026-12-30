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

    /// Calls `listener` for every change that **this member's copy** shows after this returns, wherever it was made.
    ///
    /// - The events of a copy come in the order it applied the changes, for all its keys.
    /// - Another member can see other events. A value replaced before it arrived here gives none, and
    ///   neither does a message that changes nothing visible, such as a repair or an equal value written again.
    /// - `EXPIRED` comes when the entry is freed: within about a second after its deadline, or just before the
    ///   event of a write that comes first. It carries the last value shown here.
    /// - `clear` gives one `REMOVED` per entry.
    ///
    /// A listener that is 10,000 events or 64 MiB behind loses the next ones: once it has caught up it receives
    /// [EntryListener#onLost], then the events that follow. It delays neither the writes nor the other
    /// listeners. To follow the content, register first, then read the map.
    ///
    /// @param includeValue whether the events carry the old and new values
    /// @return a registration to close when notifications are no longer needed
    ListenerRegistration addEntryListener(EntryListener<K, V> listener, boolean includeValue);

    /// As [#addEntryListener(EntryListener, boolean)] for the changes of one key, present or not.
    ListenerRegistration addEntryListener(K key, EntryListener<K, V> listener, boolean includeValue);

    /// As [#addEntryListener(EntryListener, boolean)] for the entries that match `predicate`, seen as a map of
    /// their own: an entry that starts to match is `ADDED`, one that no longer matches is `REMOVED`, and the
    /// value that does not match is left out.
    ///
    /// The predicate runs on this member, in the thread of the listener: it sends nothing and delays only this
    /// listener. If it throws, the change is reported by [EntryListener#onLost]. A loss for lack of room
    /// counts every change of the map, whether it matched or not.
    ListenerRegistration addEntryListener(
            EntryPredicate<? super K, ? super V> predicate, EntryListener<K, V> listener, boolean includeValue);
}
