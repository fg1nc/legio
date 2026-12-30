package io.fginc.legio.collections;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.EntryEvent.Type;
import io.fginc.legio.EntryListener;
import io.fginc.legio.EntryPredicate;
import io.fginc.legio.EventsLost;
import io.fginc.legio.spi.Serializer;

/**
 * Turns the changes of this member's copy of a map into the events of one {@link EntryListener}. Runs in the
 * listener's own task: keys, values and predicate cost nothing to the writers.
 *
 * @param predicate the entries to follow, seen as a map of their own, or {@code null} for all
 */
record LocalMapEvents<K, V>(
        String map,
        Serializer serializer,
        EntryPredicate<? super K, ? super V> predicate,
        boolean includeValue,
        EntryListener<K, V> listener)
        implements LocalListener.Sink {

    @Override
    @SuppressWarnings("unchecked")
    public void changed(LocalListener.Change change) {
        EntryEvent<K, V> event;
        try {
            K key = (K) serializer.fromBytes(change.key());
            V before = decode(change.before());
            V after = decode(change.after());
            event = predicate == null
                    ? new EntryEvent<>(change.type(), map, key, before, after)
                    : selected(change.type(), key, before, after);
        } catch (Exception | LinkageError unreadable) {
            lost(1);
            throw new IllegalStateException("A change cannot be read, or tested on the predicate", unreadable);
        }
        if (event != null) listener.onEvent(event);
    }

    /** What the change is to the entries that match; null for nothing. */
    private EntryEvent<K, V> selected(Type type, K key, V before, V after) throws Exception {
        boolean was = before != null && predicate.test(key, before);
        boolean is = after != null && predicate.test(key, after);
        if (!was && !is) return null;
        if (was && !is && after != null) type = Type.REMOVED;
        if (!was) type = Type.ADDED;
        return new EntryEvent<>(type, map, key, includeValue && was ? before : null, includeValue && is ? after : null);
    }

    @SuppressWarnings("unchecked")
    private V decode(byte[] bytes) {
        return bytes == null ? null : (V) serializer.fromBytes(bytes);
    }

    @Override
    public void lost(long count) {
        listener.onLost(new EventsLost(map, -1, count));
    }
}
