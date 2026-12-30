package io.fginc.legio.api;

import java.io.IOException;
import java.util.List;

/**
 * Observed-remove set, on a member and through a client. Reads and updates reflect the contacted
 * member's local copy: another member sees a change a little later.
 */
public interface LegioSet<E> {
    /** Returns false when the local copy already holds the element. */
    boolean add(E value) throws IOException, InterruptedException;

    /** Returns false when the local copy does not hold the element. */
    boolean remove(E value) throws IOException, InterruptedException;

    /**
     * Whether the local copy holds the element.
     *
     * @throws UnsupportedCapabilityException if the server lacks {@link Capabilities#SET_CONTAINS}
     */
    default boolean contains(E value) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.SET_CONTAINS, null);
    }

    /**
     * The number of elements in the local copy.
     *
     * @throws UnsupportedCapabilityException if the server lacks {@link Capabilities#SET_SIZE}
     */
    default int size() throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.SET_SIZE, null);
    }

    /** Every element, sorted by its text. */
    List<E> values() throws IOException, InterruptedException;

    /**
     * Calls {@code listener} for every element that appears in or disappears from the local copy after this
     * returns, wherever the change was made. An addition of an element already there gives nothing. Two
     * members can see different events: each one tells what its own copy shows.
     *
     * @param includeValue whether the events carry the element
     * @throws UnsupportedCapabilityException without {@link Capabilities#SET_ITEM_LISTENER}
     */
    default MapRegistration addItemListener(ItemListener<E> listener, boolean includeValue)
            throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.SET_ITEM_LISTENER, null);
    }
}
