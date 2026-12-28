package io.fginc.legio.jcache.internal;

import java.util.Objects;
import java.util.function.Function;
import javax.cache.processor.MutableEntry;

/**
 * The entry an {@link javax.cache.processor.EntryProcessor} sees, and what it did to it. The same
 * rules wherever it runs, on the caller or on the primary of the key.
 *
 * @param <K> key type
 * @param <V> value type
 */
public final class EntryState<K, V> implements MutableEntry<K, V> {

    /** What the processor did to the entry, in the end. */
    public enum Operation {
        /** Nothing seen, nothing changed. */
        NONE,
        /** Read a present value. */
        ACCESS,
        /** Set the value of an absent key. */
        CREATE,
        /** Read the value of an absent key through the cache loader. */
        LOAD,
        /** Set the value of a present key. */
        UPDATE,
        /** Removed a present key. */
        REMOVE
    }

    private final K key;
    private final V original;
    private final Function<K, V> loader;
    private V value;
    private Operation operation = Operation.NONE;

    /**
     * @param key      the entry's key
     * @param original its live value, {@code null} when absent or expired
     * @param loader   reads an absent value through the cache loader; {@code null} without read-through
     */
    public EntryState(K key, V original, Function<K, V> loader) {
        this.key = key;
        this.original = original;
        this.loader = loader;
    }

    @Override
    public K getKey() {
        return key;
    }

    @Override
    public V getValue() {
        if (operation == Operation.NONE) {
            value = original;
        }
        if (value != null) {
            if (operation == Operation.NONE) {
                operation = Operation.ACCESS;
            }
        } else if (loader != null) {
            value = loader.apply(key);
            if (value != null) {
                operation = Operation.LOAD;
            }
        }
        return value;
    }

    @Override
    public boolean exists() {
        return operation == Operation.NONE && original != null || value != null;
    }

    @Override
    public void remove() {
        operation = operation == Operation.CREATE || operation == Operation.LOAD ? Operation.NONE : Operation.REMOVE;
        value = null;
    }

    @Override
    public void setValue(V value) {
        Objects.requireNonNull(value, "value");
        operation = original == null ? Operation.CREATE : Operation.UPDATE;
        this.value = value;
    }

    /** The value set or loaded; {@code null} after a removal. */
    public V value() {
        return value;
    }

    public Operation operation() {
        return operation;
    }

    @Override
    public <T> T unwrap(Class<T> type) {
        throw new IllegalArgumentException("An entry processor's entry unwraps to nothing");
    }
}
