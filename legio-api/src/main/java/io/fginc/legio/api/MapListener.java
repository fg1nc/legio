package io.fginc.legio.api;

/**
 * Receives the changes of a map: {@link LegioMap#addEntryListener}.
 *
 * <p>Calls come one at a time per registration, never on the caller's thread, in the order the changes
 * were made for each key. Changes of different keys are not ordered. An exception thrown here is logged
 * and the next event comes. Keep the callback short: a listener too far behind loses events.
 */
@FunctionalInterface
public interface MapListener<K, V> {
    void onEvent(MapEvent<K, V> event);

    /**
     * Changes this listener was waiting for were lost, or may have been: read again the entries you
     * track. A member that fails, a listener too slow and, on a client, a connection opened again all
     * end up here. A change whose key or value is not readable text for the codecs counts too.
     *
     * @param partition the partition concerned, -1 when unknown (any key may be)
     * @param count     how many, -1 when unknown (possibly none)
     */
    default void onLost(int partition, long count) {}

    /**
     * The registration ended without {@link MapRegistration#close}: nothing comes after this call. On a
     * client, the server refused the listener when it reconnected, for instance a token withdrawn. A
     * member never calls it.
     */
    default void onEnd(LegioException cause) {}
}
