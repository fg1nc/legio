package io.fginc.legio.api;

/**
 * A message received by a {@link TopicListener}.
 *
 * @param sequence its place in the topic, starting at zero
 * @param value    what was published
 */
public record TopicMessage<E>(long sequence, E value) {
    /** The position after this message: pass it to {@link LegioTopic#addMessageListener} to go on from here. */
    public long cursor() {
        return sequence + 1;
    }
}
