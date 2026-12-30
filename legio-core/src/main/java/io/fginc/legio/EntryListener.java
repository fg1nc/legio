package io.fginc.legio;

/**
 * Receives the changes of a {@link LegioMap}: {@link LegioMap#addEntryListener} for the whole map,
 * {@link LegioMap#addLocalEntryListener} for the keys this member is primary for. Also receives those of a
 * {@link ReplicatedMap}, whose {@link ReplicatedMap#addEntryListener} has other rules.
 *
 * <pre>{@code
 * try (ListenerRegistration r = orders.addEntryListener(e -> log.info("{} {}", e.type(), e.key()), true)) {
 *     ...
 * }
 * }</pre>
 *
 * <p>Calls come one at a time per registration, never on the caller's thread, in the order the
 * primaries made the changes for each key (changes of different keys are not ordered between
 * primaries). An exception thrown here is logged and the next event comes.
 *
 * @param <K> key type
 * @param <V> value type
 */
@FunctionalInterface
public interface EntryListener<K, V> {

    /// Handles a change reported by this listener's registration. Keep the callback short to avoid
    /// delaying subsequent events.
    ///
    /// @param event notification for the changed entry
    void onEvent(EntryEvent<K, V> event);

    /// Events of a partition were lost: a primary failed before sending them, or this listener fell too
    /// far behind and its primary's queue overflowed. Re-read the entries the listener tracks if it keeps
    /// state. Does nothing by default; every loss is also logged as a warning.
    ///
    /// @param lost details of the gap in the partition's event sequence
    default void onLost(EventsLost lost) {}
}
