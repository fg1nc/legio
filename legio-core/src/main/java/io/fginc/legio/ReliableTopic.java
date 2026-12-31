package io.fginc.legio;

import io.fginc.legio.api.Registration;
import io.fginc.legio.api.TopicListener;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Replicated bounded log. Each subscriber name shares one cursor across the cluster. Polling
 * advances it on delivery, without waiting for processing. New subscribers start at the oldest
 * retained message. An overrun is explicit: call resumeAtOldest() to accept the gap.
 */
public abstract class ReliableTopic<E> {
    protected ReliableTopic() {}

    /// Returns the message sequence, starting at zero.
    ///
    /// @param message payload to append to the log
    /// @return the sequence number assigned to the message, starting at zero
    public abstract long publish(E message);

    /// Publishes `messages` in order, in one operation on the topic's primary: cheaper than one [#publish]
    /// each. Their sequences follow one another.
    ///
    /// @param messages retained payloads in sequence order
    /// @return the sequence of the first message; the next one if `messages` is empty
    public abstract long publishAll(List<? extends E> messages);

    /// [#publish] without waiting. The publications of one handle leave one after the other, in the order of
    /// the calls. A failed publication does not stop the next ones. The order is not kept against [#publish],
    /// nor against another handle.
    ///
    /// @param message payload to append to the log, serialized before this method returns
    /// @return the sequence, or the failure [#publish] would have thrown: after an
    ///         [io.fginc.legio.api.UnknownOutcomeException], the message may have been published. Fails at once
    ///         with a [java.util.concurrent.RejectedExecutionException], and sends nothing, when 1024 messages
    ///         of this handle are waiting. Cancelling it only prevents a publication that has not started.
    public abstract CompletableFuture<Long> publishAsync(E message);

    /// [#publishAll] without waiting, under the rules of [#publishAsync].
    ///
    /// @param messages payloads in sequence order, serialized before this method returns
    /// @return the sequence of the first message; the next one if `messages` is empty
    public abstract CompletableFuture<Long> publishAllAsync(List<? extends E> messages);

    /// Calls `listener` for each message from the shared cursor of `subscriber` on, the one [#subscribe] opens.
    /// The cursor moves once the callback returned, even if it threw: a member that stops during a callback
    /// leaves that message to the next listener of the same name, which receives it again. No message is
    /// skipped without a call to [TopicListener#onLost].
    ///
    /// Give a subscriber one listener at a time. Two of them, on the same member or not, share the cursor
    /// without sharing the work: a message may reach both.
    ///
    /// @param subscriber name of the cursor, created at the oldest retained message if absent
    /// @param listener called on a thread of its own, one message at a time
    /// @return the registration, to close when the messages are no longer wanted
    public abstract Registration addMessageListener(String subscriber, TopicListener<E> listener);

    /// Calls `listener` for each message from sequence `next` on. The position stays in this process.
    ///
    /// @param next first sequence to receive, or -1 for the oldest retained message
    /// @param listener called on a thread of its own, one message at a time
    /// @return the registration, to close when the messages are no longer wanted
    public abstract Registration addMessageListener(long next, TopicListener<E> listener);

    /**
     * Opens a named cursor at the oldest retained message, or resumes the existing cursor. Reuse the name on
     * another member to continue reading.
     *
     * @param subscriber non-null name shared by readers that consume from the same position
     * @return a handle for polling the shared cursor
     */
    public abstract Subscription subscribe(String subscriber);

    /** A replicated cursor. Polling advances the position for all readers using this subscriber name. */
    public abstract class Subscription {
        protected Subscription() {}

        /// Advances the shared subscriber cursor by one message when a message is available.
        ///
        /// @return the next unread message, or `null` if caught up
        /// @throws IllegalStateException if unread messages have been overwritten
        public abstract E poll();

        /** Skip overwritten messages, preserving any progress made by another consumer. */
        public abstract void resumeAtOldest();
    }

    // --- stream ---

    /// The retained messages from sequence `from` on, at most `max`, in order, without moving any
    /// subscriber's cursor: one operation on the topic's primary, which sends back only these messages.
    /// Start at zero for the oldest retained message, or pass zero as the limit to inspect the bounds
    /// only. If `first() > from`, earlier messages have been overwritten. A position beyond `next()`
    /// returns an empty list. Both parameters must be non-negative.
    ///
    /// @param from first sequence to request, inclusive and non-negative
    /// @param max maximum messages to read, or zero to inspect only the bounds
    /// @return retained messages and the sequence bounds needed to detect gaps
    public abstract Batch<E> read(long from, int max);

    /**
     * What {@link #read} found: the oldest sequence retained, the sequence the next message will
     * get, and the messages from sequence {@code first} on. A position below {@code start} is one of the
     * topic of this name that was destroyed: how many messages it had left is not known.
     */
    public record Batch<E>(long oldest, long next, long first, List<E> messages, long start) {
        /// Captures a range of topic sequences and an immutable copy of the messages read.
        ///
        /// @param oldest earliest sequence still present in the log
        /// @param next sequence to assign to the next published message
        /// @param first starting sequence of the returned batch
        /// @param messages retained payloads in sequence order
        /// @param start first sequence of the topic since it was last destroyed, 0 when it never was
        public Batch {
            messages = List.copyOf(messages);
        }

        /// The messages of a topic never destroyed.
        ///
        /// @param oldest earliest sequence still present in the log
        /// @param next sequence to assign to the next published message
        /// @param first starting sequence of the returned batch
        /// @param messages retained payloads in sequence order
        public Batch(long oldest, long next, long first, List<E> messages) {
            this(oldest, next, first, messages, 0);
        }
    }
}
