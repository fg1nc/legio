package io.fginc.legio.collections;

import io.fginc.legio.MemberContext;
import io.fginc.legio.ServiceMaps;
import io.fginc.legio.api.ItemEvent;
import io.fginc.legio.api.ItemListener;
import io.fginc.legio.api.MapRegistration;
import io.fginc.legio.spi.Serializer;
import java.nio.charset.StandardCharsets;
import java.util.Deque;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Turns the changes of the entry that holds a queue into the elements added and removed: those whose sequence is
 * on one side only. The primary numbers these changes and sends the elements concerned, not the whole queue
 * ({@link BufferCommands.BufferAppend#change}).
 */
record QueueEvents<E>(String queue, Serializer serializer, ItemListener<E> listener, boolean includeValue)
        implements ServiceMaps.DataListener {
    private static final System.Logger LOG = System.getLogger(QueueEvents.class.getName());

    static <E> MapRegistration listen(
            MemberContext node, String queue, ItemListener<E> listener, boolean includeValue) {
        Objects.requireNonNull(listener, "listener");
        return node.maps(BufferCommands.SERVICE)
                .listenData(
                        BufferCommands.QUEUES,
                        queue.getBytes(StandardCharsets.UTF_8),
                        new QueueEvents<>(queue, node.serializer(), listener, includeValue))::close;
    }

    @Override
    public void changed(byte[] before, byte[] after) {
        Deque<BufferEntry.Item> old = BufferEntry.items(before);
        Deque<BufferEntry.Item> now = BufferEntry.items(after);
        Set<Long> kept = sequences(now);
        Set<Long> known = sequences(old);
        for (var item : old) if (!kept.contains(item.sequence())) tell(ItemEvent.Type.REMOVED, item);
        for (var item : now) if (!known.contains(item.sequence())) tell(ItemEvent.Type.ADDED, item);
    }

    private static Set<Long> sequences(Deque<BufferEntry.Item> items) {
        Set<Long> sequences = new HashSet<>();
        for (var item : items) sequences.add(item.sequence());
        return sequences;
    }

    @SuppressWarnings("unchecked")
    private void tell(ItemEvent.Type type, BufferEntry.Item item) {
        try {
            E element;
            try {
                element = includeValue ? (E) serializer.fromBytes(item.payload()) : null;
            } catch (RuntimeException | LinkageError unreadable) {
                LOG.log(System.Logger.Level.WARNING, "An element of queue " + queue + " is unreadable", unreadable);
                listener.onLost(1);
                return;
            }
            listener.onEvent(new ItemEvent<>(type, element));
        } catch (RuntimeException | Error failure) {
            // One change can hold several elements: the next ones still come.
            LOG.log(System.Logger.Level.WARNING, "A listener of queue " + queue + " failed", failure);
        }
    }

    @Override
    public void lost(long count) {
        listener.onLost(count);
    }
}
