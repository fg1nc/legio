package io.fginc.legio;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** The entry handed to an {@link EntryProcessor} on the primary; remembers what the processor did. */
final class ProcessorEntry<K, V> implements EntryProcessor.Entry<K, V> {

    private final K key;
    private V value;
    private boolean changed;
    /** The time to live of the value set, in milliseconds; {@code -1}: the map's. */
    private long ttl = -1;

    ProcessorEntry(K key, V value) {
        this.key = key;
        this.value = value;
    }

    @Override
    public K key() {
        return key;
    }

    @Override
    public V value() {
        return value;
    }

    @Override
    public boolean exists() {
        return value != null;
    }

    @Override
    public void setValue(V value) {
        this.value = Objects.requireNonNull(value, "value: use remove() to remove the key");
        changed = true;
        ttl = -1;
    }

    @Override
    public void setValue(V value, Duration ttl) {
        Objects.requireNonNull(ttl, "ttl");
        if (ttl.isNegative()) {
            throw new IllegalArgumentException("ttl must not be negative: " + ttl);
        }
        setValue(value);
        this.ttl = ttl.isZero() ? 0 : Math.max(1, TimeUnit.MILLISECONDS.convert(ttl));
    }

    @Override
    public void remove() {
        value = null;
        changed = true;
    }

    /** The time to live of the value set in milliseconds, 0 for none, {@code -1} for the map's. */
    long ttl() {
        return ttl;
    }

    /** Whether the processor set or removed the value. */
    boolean changed() {
        return changed;
    }
}
