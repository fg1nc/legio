package io.fginc.legio;

import java.util.List;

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
     * get, and the messages from sequence {@code first} on.
     */
    public record Batch<E>(long oldest, long next, long first, List<E> messages) {
        /// Captures a range of topic sequences and an immutable copy of the messages read.
        ///
        /// @param oldest earliest sequence still present in the log
        /// @param next sequence to assign to the next published message
        /// @param first starting sequence of the returned batch
        /// @param messages retained payloads in sequence order
        public Batch {
            messages = List.copyOf(messages);
        }
    }
}
