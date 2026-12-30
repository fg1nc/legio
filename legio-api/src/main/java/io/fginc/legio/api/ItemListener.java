package io.fginc.legio.api;

/**
 * Receives the elements that enter and leave a queue or a set: {@link LegioQueue#addItemListener},
 * {@link LegioSet#addItemListener}.
 *
 * <p>Calls come one at a time per registration, never on the caller's thread, in the order of the changes.
 * An exception thrown here is logged and the next event comes. Keep the callback short: a listener too
 * far behind loses events.
 */
@FunctionalInterface
public interface ItemListener<E> {
    void onEvent(ItemEvent<E> event);

    /**
     * Changes this listener was waiting for were lost, or may have been: read the queue or the set again. A
     * listener too slow, a member that fails and, on a client, a connection opened again all end up
     * here. An element that this listener cannot read counts too.
     *
     * @param count how many, -1 when unknown (possibly none)
     */
    default void onLost(long count) {}

    /**
     * The registration ended without {@link MapRegistration#close}: nothing comes after this call. On a
     * client, the server refused the listener when it reconnected, for instance a token withdrawn. A
     * member never calls it.
     */
    default void onEnd(LegioException cause) {}
}
