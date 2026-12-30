package io.fginc.legio.api;

/**
 * Receives the messages of a topic: {@link LegioTopic#addMessageListener}.
 *
 * <p>Calls come one at a time per registration, in the order of the sequences, on a thread of their own:
 * a slow listener delays neither the cluster nor the other listeners. The next message is read once the
 * callback returned. An exception thrown here is logged and the next message comes: a message is never
 * delivered twice because its callback failed.
 *
 * <p>A listener that stays behind by more than the capacity of the topic loses the messages that were
 * overwritten, and {@link #onLost} says how many.
 */
@FunctionalInterface
public interface TopicListener<E> {
    void onMessage(TopicMessage<E> message);

    /**
     * Messages this listener was waiting for are gone: overwritten before it read them, or unreadable for
     * the codec. The next call brings the message that follows.
     *
     * @param cursor the position after the gap
     * @param count  how many messages are missing, -1 when unknown: the topic started again at a lower sequence
     */
    default void onLost(long cursor, long count) {}

    /**
     * The registration ended without {@link TopicRegistration#close}: nothing comes after this call. The
     * topic cannot be read any more, for instance because a server refused the client when it reconnected.
     * Stopping the member or closing the client does not call it.
     */
    default void onEnd(LegioException cause) {}
}
