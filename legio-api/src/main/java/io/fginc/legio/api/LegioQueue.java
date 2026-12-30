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

    /**
     * Calls {@code listener} for every element added or taken after this returns, whoever does it, in the order
     * of the queue. It takes nothing: the elements still go to the readers. The registration lives as long as this
     * member or client.
     *
     * <p>When the member that holds the queue fails, an element announced as taken can come back and be
     * announced again, or an element announced as added can be gone, if no copy knew of the change.
     *
     * @param includeValue whether the events carry the element. Without it the element is not decoded
     * @throws UnsupportedCapabilityException without {@link Capabilities#QUEUE_ITEM_LISTENER}
     */
    default MapRegistration addItemListener(ItemListener<E> listener, boolean includeValue)
            throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.QUEUE_ITEM_LISTENER, null);
    }
}
