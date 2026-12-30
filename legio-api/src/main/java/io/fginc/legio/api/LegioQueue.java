package io.fginc.legio.api;

import java.io.IOException;
import java.time.Duration;

/**
 * A bounded first-in, first-out queue shared by the cluster, on a member and through a client.
 * An element goes to one reader. Waits last 0 to 300 seconds, see {@link Services#waitMillis}.
 *
 * <p>An operation is sent once and never replayed. When its answer is lost, an element offered may be in
 * the queue, and an element taken is gone: use a durable task for work that must not be lost.
 */
public interface LegioQueue<E> {
    /** Adds the element, or returns false at once when the queue is full. */
    boolean offer(E value) throws IOException, InterruptedException;

    /**
     * Adds the element, waiting for a free slot. False when the queue is still full after the timeout.
     * An interrupted client cannot withdraw a request its server received: the element may still be added
     * before the timeout.
     *
     * @throws IllegalArgumentException if the timeout is not between 0 and 300 seconds
     * @throws UnsupportedCapabilityException if the server lacks {@link Capabilities#QUEUE_OFFER_WAIT}
     */
    default boolean offer(E value, Duration timeout) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.QUEUE_OFFER_WAIT, null);
    }

    /** The next element, left in the queue. Null when the queue is empty. */
    E peek() throws IOException, InterruptedException;

    /** Takes the next element. Null on timeout. A remote interruption cannot undo a poll already received by the server. */
    E poll(Duration timeout) throws IOException, InterruptedException;

    /** Takes the next element, or returns null at once when the queue is empty. */
    default E poll() throws IOException, InterruptedException {
        return poll(Duration.ZERO);
    }

    int size() throws IOException, InterruptedException;
}
