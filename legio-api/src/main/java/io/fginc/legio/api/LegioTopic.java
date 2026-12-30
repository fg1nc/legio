package io.fginc.legio.api;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** A topic that keeps its last messages, on a member and through a client. Every subscriber reads all of them. */
public interface LegioTopic<E> {
    /** Returns the sequence of the message. */
    long publish(E message) throws IOException, InterruptedException;

    /** Resume at the next expected sequence, or use -1 for the oldest retained message. */
    LegioFeed<E> subscribe(long next) throws IOException, InterruptedException;

    /** Starts at the oldest retained message. */
    default LegioFeed<E> subscribe() throws IOException, InterruptedException {
        return subscribe(-1);
    }

    /**
     * Publishes the messages in order, in one operation: all of them or none, with sequences that follow one
     * another. At most {@value LegioMap#MAX_ENTRIES} messages. An empty list writes nothing.
     *
     * @return the sequence of the first message, or the next sequence of the topic for an empty list
     * @throws UnsupportedCapabilityException when the server lacks {@link Capabilities#TOPIC_PUBLISH_ALL}
     */
    default long publishAll(List<? extends E> messages) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.TOPIC_PUBLISH_ALL, null);
    }

    /**
     * {@link #publish} without waiting. The publications of one {@code LegioTopic} object leave one after
     * the other, in the order of the calls. A failed publication does not stop the next ones. The order
     * is not kept against {@link #publish}, nor against another object for the same topic.
     *
     * <p>The future gives the sequence, or fails with the exception that {@link #publish} would have thrown.
     * After a lost answer, the message may have been published, or may still be. At most 1024 messages
     * wait at once per object: beyond that, the future fails at once with a
     * {@link java.util.concurrent.RejectedExecutionException} and nothing is sent. Cancelling the future
     * prevents a publication that has not started, and has no effect on the others. An invalid message
     * throws here.
     */
    CompletableFuture<Long> publishAsync(E message);

    /** {@link #publishAll} without waiting, under the rules of {@link #publishAsync}. */
    CompletableFuture<Long> publishAllAsync(List<? extends E> messages);

    /**
     * Calls {@code listener} for each message from the next expected sequence on. Use -1 for the oldest
     * retained message. Returns once the listener is registered. The position lives in this process: store
     * {@link TopicMessage#cursor()} after your processing to resume there after a restart.
     */
    TopicRegistration addMessageListener(long next, TopicListener<E> listener) throws IOException, InterruptedException;

    /** Starts at the oldest retained message. */
    default TopicRegistration addMessageListener(TopicListener<E> listener) throws IOException, InterruptedException {
        return addMessageListener(-1, listener);
    }
}
