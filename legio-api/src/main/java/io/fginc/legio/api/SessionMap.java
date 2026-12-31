package io.fginc.legio.api;

import java.io.IOException;
import java.util.List;

/**
 * Typed view of a CP map in the session that opened it, see {@link Coordination#map}. The map holds
 * text: the {@code map…} operations of the session and other sessions read the same entries.
 */
public interface SessionMap<K, V> {
    /** Null when the key is absent. */
    V get(K key) throws IOException, InterruptedException;

    /** Returns the previous value, or null. */
    V put(K key, V value) throws IOException, InterruptedException;

    /** Returns the removed value, or null. */
    V remove(K key) throws IOException, InterruptedException;

    /** Compares the encoded text. A null {@code expected} is an absent key, a null {@code update} removes it. */
    boolean compareAndSet(K key, V expected, V update) throws IOException, InterruptedException;

    /**
     * Writes {@code value} if the key is absent, in one atomic step. Returns null if this call created the
     * entry, or the value that was already there. If the answer is lost, read the key before calling again.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#CP_MAP_WRITES}
     */
    default V putIfAbsent(K key, V value) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.CP_MAP_WRITES, null);
    }

    /**
     * {@link #put} without the previous value: it is neither read nor sent back.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#CP_MAP_WRITES}
     */
    default void set(K key, V value) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.CP_MAP_WRITES, null);
    }

    /**
     * {@link #remove} without the previous value: it is neither read nor sent back.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#CP_MAP_WRITES}
     */
    default void delete(K key) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.CP_MAP_WRITES, null);
    }

    int size() throws IOException, InterruptedException;

    /** Every key, sorted by its text. */
    List<K> keys() throws IOException, InterruptedException;

    /** One step of {@link Coordination#transact}, which can mix several maps. Null denotes absence or removal. */
    Coordination.Update update(K key, V expected, V value);
}
