package io.fginc.legio.collections;

import io.fginc.legio.LocalEvents;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.TopicListener;
import io.fginc.legio.api.TopicMessage;
import java.time.Duration;

/**
 * One message listener on a member: a task of its own reads the topic's primary and calls it, so a slow
 * listener only delays itself. The next messages are read after the callbacks of the previous ones, and
 * the sequences tell exactly what was overwritten meanwhile.
 *
 * <p>With a subscriber name, the shared cursor moves after each callback: a member that stops in the
 * middle leaves the message to the next listener of that name. When something else moved the cursor, the
 * delivery goes on from there.
 */
final class TopicDelivery<E> implements Registration {
    private static final System.Logger LOG = System.getLogger(TopicDelivery.class.getName());
    private static final int BATCH = 32;

    private final MemberContext node;
    private final ReplicatedBuffer<E> buffer;
    private final String topic;
    private final String subscriber;
    private final TopicListener<E> listener;
    private volatile boolean closed;
    /** The next message to hand over; -1 until known. */
    private long position = -1;
    /** The position the listener knows of. */
    private long announced;
    /** The shared cursor as last seen, -1 before that. Behind {@link #position} until the move is confirmed. */
    private long stored = -1;
    /** The shared cursor cannot be found: not created yet, or gone with its copies. */
    private boolean absent;

    /**
     * @param subscriber owner of the shared cursor, or {@code null} to keep the position here only
     * @param next       first sequence without a subscriber, -1 for the oldest retained message
     */
    TopicDelivery(
            MemberContext node,
            ReplicatedBuffer<E> buffer,
            String topic,
            String subscriber,
            long next,
            TopicListener<E> listener) {
        this.node = node;
        this.buffer = buffer;
        this.topic = topic;
        this.subscriber = subscriber;
        this.listener = listener;
        // Read now: from here on, what is overwritten before its turn is a loss to announce.
        if (subscriber != null) open();
        else position = next >= 0 ? next : buffer.slice(0, 0).oldest();
        announced = position;
    }

    Registration start() {
        node.scheduler().execute("topic-listener", this::run);
        return this;
    }

    @Override
    public void close() {
        closed = true;
    }

    private boolean active() {
        return !closed && node.isRunning();
    }

    private void run() {
        long idle = LocalEvents.IDLE_MIN_MS;
        boolean failing = false;
        while (active()) {
            try {
                boolean moved = deliver();
                failing = false;
                if (moved) {
                    idle = LocalEvents.IDLE_MIN_MS;
                    continue;
                }
            } catch (LegioException unavailable) {
                if (!active()) return;
                if (!failing)
                    LOG.log(System.Logger.Level.WARNING, "A listener of topic " + topic + " waits", unavailable);
                failing = true;
            } catch (RuntimeException fatal) {
                if (active()) end(fatal);
                return;
            }
            try {
                node.scheduler().sleep(Duration.ofMillis(idle));
            } catch (InterruptedException stopped) {
                return;
            }
            idle = Math.min(LocalEvents.IDLE_MAX_MS, idle * 2);
        }
    }

    /** Reads once and hands over what came; {@code false} when nothing did. */
    private boolean deliver() {
        if (subscriber != null) {
            if (absent || position == stored) refresh();
            if (!absent && position != stored) save();
            if (position < announced) {
                // Another listener of this name found that the topic started again.
                announced = position;
                call(() -> listener.onLost(announced, -1));
            }
        }
        BufferEntry.Slice slice = buffer.slice(position, BATCH);
        // An empty topic proves nothing: a member cut off from the copies sees one too. Its position, and
        // a shared cursor it cannot see, still hold when the copies come back.
        if (slice.next() == 0 && position > 0) return false;
        if (absent) {
            long expected = position;
            save();
            if (position != expected) return true;
        }
        if (position > slice.next()) {
            // The topic started again at a lower sequence.
            lost(slice.oldest(), -1);
            return true;
        }
        long first = slice.first();
        // A position of before a destruction: how many messages it had left is not known.
        long missed = position < slice.start() ? -1 : first - position;
        if (first > position && !lost(first, missed)) return true;
        for (byte[] payload : slice.payloads()) {
            if (!active() || !hand(payload)) return true;
        }
        return !slice.payloads().isEmpty();
    }

    /** One message to the listener; {@code false} when the shared cursor went elsewhere. */
    private boolean hand(byte[] payload) {
        long sequence = position;
        E value;
        try {
            value = buffer.decode(payload);
        } catch (RuntimeException | LinkageError unreadable) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "Message " + sequence + " of topic " + topic + " is unreadable",
                    unreadable);
            return lost(sequence + 1, 1);
        }
        call(() -> listener.onMessage(new TopicMessage<>(sequence, value)));
        return advance(sequence + 1);
    }

    private boolean lost(long next, long count) {
        call(() -> listener.onLost(next, count));
        return advance(next);
    }

    private boolean advance(long next) {
        position = announced = next;
        if (subscriber != null) save();
        return position == next;
    }

    /** Moves the shared cursor to {@link #position}, or follows it when something else moved it. */
    private void save() {
        if (buffer.moveCursor(subscriber, absent ? -1 : stored, position)) {
            stored = position;
            absent = false;
        } else {
            refresh();
        }
    }

    /** Follows the shared cursor, unless it is absent or still where this listener is about to move it from. */
    private void refresh() {
        long cursor = buffer.cursor(subscriber);
        absent = cursor < 0;
        if (!absent && cursor != stored) position = stored = cursor;
    }

    /** Takes the shared cursor, created at the oldest retained message if absent. */
    private void open() {
        refresh();
        while (absent) {
            position = buffer.slice(0, 0).oldest();
            save();
        }
    }

    private void end(RuntimeException failure) {
        LOG.log(System.Logger.Level.WARNING, "A listener of topic " + topic + " ended", failure);
        call(() -> listener.onEnd(new LegioException("The topic listener ended: " + failure.getMessage(), failure)));
    }

    private void call(Runnable callback) {
        try {
            callback.run();
        } catch (RuntimeException | Error failure) {
            LOG.log(System.Logger.Level.WARNING, "A listener of topic " + topic + " failed", failure);
        }
    }
}
