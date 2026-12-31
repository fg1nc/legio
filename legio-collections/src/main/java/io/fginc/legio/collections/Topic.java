package io.fginc.legio.collections;

import io.fginc.legio.MemberContext;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.TopicListener;
import io.fginc.legio.api.protocol.OrderedCalls;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Replicated bounded log. Each subscriber name shares one cursor across the cluster. Polling
 * advances it on delivery, without waiting for processing. New subscribers start at the oldest
 * retained message. An overrun is explicit: call resumeAtOldest() to accept the gap.
 */
final class Topic<E> extends io.fginc.legio.ReliableTopic<E> {
    private final MemberContext node;
    private final String name;
    private final ReplicatedBuffer<E> buffer;
    private final OrderedCalls publications;

    Topic(MemberContext node, String name, int capacity) {
        this.node = node;
        this.name = name;
        buffer = new ReplicatedBuffer<>(node, BufferCommands.TOPICS, name, capacity);
        publications = new OrderedCalls(
                task -> node.scheduler().execute("topic-publish", task),
                task -> node.scheduler().execute("topic-published", task));
    }

    @Override
    public long publish(E message) {
        return buffer.append(message, true);
    }

    @Override
    public long publishAll(List<? extends E> messages) {
        Objects.requireNonNull(messages, "messages");
        if (messages.isEmpty()) {
            return read(Long.MAX_VALUE, 0).next();
        }
        return buffer.appendAll(messages, true).first();
    }

    @Override
    public CompletableFuture<Long> publishAsync(E message) {
        return publishAllAsync(Collections.singletonList(message));
    }

    @Override
    public CompletableFuture<Long> publishAllAsync(List<? extends E> messages) {
        List<byte[]> payloads = buffer.encode(messages);
        return publications.submit(
                Math.max(1, payloads.size()),
                () -> payloads.isEmpty()
                        ? buffer.slice(Long.MAX_VALUE, 0).next()
                        : buffer.append(payloads, true).first());
    }

    @Override
    public Registration addMessageListener(String subscriber, TopicListener<E> listener) {
        Objects.requireNonNull(subscriber, "subscriber");
        Objects.requireNonNull(listener, "listener");
        return new TopicDelivery<>(node, buffer, name, subscriber, -1, listener).start();
    }

    @Override
    public Registration addMessageListener(long next, TopicListener<E> listener) {
        Objects.requireNonNull(listener, "listener");
        if (next < -1) throw new IllegalArgumentException("Invalid cursor");
        return new TopicDelivery<>(node, buffer, name, null, next, listener).start();
    }

    /**
     * Opens a named cursor at the oldest retained message, or resumes the existing cursor. Reuse the name on
     * another member to continue reading.
     *
     * @param subscriber non-null name shared by readers that consume from the same position
     * @return a handle for polling the shared cursor
     */
    @Override
    public Subscription subscribe(String subscriber) {
        Objects.requireNonNull(subscriber);
        if (buffer.cursor(subscriber) < 0)
            buffer.moveCursor(subscriber, -1, buffer.slice(0, 0).oldest());
        return new Cursor(subscriber);
    }

    /** A replicated cursor. Polling advances the position for all readers using this subscriber name. */
    private final class Cursor extends Subscription {
        private final String name;

        private Cursor(String name) {
            this.name = name;
        }

        @Override
        public E poll() {
            while (true) {
                long cursor = buffer.cursor(name);
                if (cursor < 0) {
                    buffer.moveCursor(name, -1, buffer.slice(0, 0).oldest()); // as subscribe
                    continue;
                }
                BufferEntry.Slice slice = buffer.slice(cursor, 1);
                if (slice.oldest() > cursor)
                    throw new IllegalStateException(
                            cursor < slice.start()
                                    ? "The topic was destroyed since the last message; call resumeAtOldest()"
                                    : "Missed " + (slice.oldest() - cursor) + " messages; call resumeAtOldest()");
                if (slice.payloads().isEmpty()) return null;
                if (buffer.moveCursor(name, cursor, cursor + 1))
                    return buffer.decode(slice.payloads().getFirst());
            }
        }

        /** Skip overwritten messages, preserving any progress made by another consumer. */
        @Override
        public void resumeAtOldest() {
            while (true) {
                long cursor = buffer.cursor(name);
                long oldest = buffer.slice(0, 0).oldest();
                if (cursor >= oldest || buffer.moveCursor(name, cursor, oldest)) return;
            }
        }
    }

    // --- stream ---

    @Override
    public Batch<E> read(long from, int max) {
        if (from < 0 || max < 0) throw new IllegalArgumentException("Invalid sequence or limit");
        BufferEntry.Slice slice = buffer.slice(from, max);
        List<E> messages = new ArrayList<>(slice.payloads().size());
        for (byte[] payload : slice.payloads()) {
            messages.add(buffer.decode(payload));
        }
        return new Batch<>(slice.oldest(), slice.next(), slice.first(), messages, slice.start());
    }
}
