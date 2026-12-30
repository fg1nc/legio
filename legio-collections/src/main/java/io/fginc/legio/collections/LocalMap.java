package io.fginc.legio.collections;

import io.fginc.legio.EntryListener;
import io.fginc.legio.EntryPredicate;
import io.fginc.legio.ListenerRegistration;
import io.fginc.legio.TypeChecks;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.spi.Serializer;
import java.time.Duration;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Iterator;
import java.util.Objects;
import java.util.Set;

/**
 * A complete local copy, including on lite members. Writes propagate asynchronously. Concurrent
 * updates to the same key resolve by hybrid timestamp then member UUID. Iterators take a local
 * snapshot. Keys use serialized equality as in LegioMap. Null keys and values are unsupported.
 */
final class LocalMap<K, V> extends AbstractMap<K, V> implements io.fginc.legio.ReplicatedMap<K, V> {
    static final String PREFIX = "map/";

    private final String name;
    private final Replicas replicas;
    private final Serializer serializer;

    LocalMap(String name, Replicas replicas, Serializer serializer) {
        this.name = PREFIX + Objects.requireNonNull(name);
        this.replicas = replicas;
        this.serializer = serializer;
    }

    private byte[] encode(Object o) {
        return serializer.toBytes(Objects.requireNonNull(o));
    }

    @SuppressWarnings("unchecked")
    private V decode(byte[] bytes) {
        return bytes == null ? null : (V) serializer.fromBytes(bytes);
    }

    /// Reads this member's local copy. A remote update may still be in transit. Returns `null` for an
    /// absent key.
    ///
    /// @param key key identifying the mapping
    /// @return the current value, or `null` if absent
    @Override
    public V get(Object key) {
        return decode(replicas.get(name, encode(key)));
    }

    /// Tests whether the key is present in this member's local replica.
    ///
    /// @param key key identifying the mapping
    /// @return whether the key has a mapping
    @Override
    public boolean containsKey(Object key) {
        return replicas.get(name, encode(key)) != null;
    }

    /// Updates the local replica and returns the previous local value, or `null` if absent. Changes
    /// propagate asynchronously. The entry never expires, even if it replaces one that did.
    ///
    /// @param key key identifying the mapping
    /// @param value value to associate with the key
    /// @return the previous value, or `null` for a new key
    @Override
    public V put(K key, V value) {
        return decode(replicas.put(name, encode(key), encode(value), 0));
    }

    /// {@inheritDoc}
    @Override
    public V put(K key, V value, Duration ttl) {
        return decode(replicas.put(name, encode(key), encode(value), TextEntries.ttlMillis(ttl)));
    }

    /// Removes the key locally and returns the previous local value, or `null` if absent. Changes
    /// propagate asynchronously.
    ///
    /// @param key key identifying the mapping
    /// @return the previous value, or `null` if absent
    @Override
    public V remove(Object key) {
        return decode(replicas.put(name, encode(key), null, 0));
    }

    /// Like [#put], but writes only if the local value, if any, is a `type`: the check and the write are
    /// one step on this member. For maps shared by clients that may store values of another type than the
    /// one this caller handles (the server's text routes use `String.class`). Writes of other members
    /// still win by timestamp, as with [#put].
    ///
    /// @param key key identifying the mapping
    /// @param value value to associate with the key
    /// @param type expected runtime class of the previous value
    /// @return the previous value, or `null` if the key was absent
    /// @throws ClassCastException if `value`, or the local value, is not a `type`, or if
    ///                            the local value cannot be read in this JVM; nothing is written
    /// @throws LegioException     if the local value changed 100 times while it was checked
    @Override
    public V putChecked(K key, V value, Class<V> type) {
        return checkedWrite(key, encode(TypeChecks.value(value, type)), type, 0);
    }

    /// {@inheritDoc}
    @Override
    public V putChecked(K key, V value, Class<V> type, Duration ttl) {
        return checkedWrite(key, encode(TypeChecks.value(value, type)), type, TextEntries.ttlMillis(ttl));
    }

    /// Like [#remove], but removes the key only if its local value is a `type`; same check and exceptions
    /// as [#putChecked].
    ///
    /// @param key key identifying the mapping
    /// @param type expected runtime class of the previous value
    /// @return the removed value, or `null` if the key was absent
    @Override
    public V removeChecked(K key, Class<V> type) {
        return checkedWrite(key, null, Objects.requireNonNull(type, "type"), 0);
    }

    private V checkedWrite(K key, byte[] next, Class<V> type, long ttlMillis) {
        byte[] stored = encode(key);
        for (int attempt = 0; attempt < TypeChecks.ATTEMPTS; attempt++) {
            byte[] current = replicas.get(name, stored);
            if (current == null && next == null) return null;
            V previous = current == null ? null : TypeChecks.stored(serializer, current, type);
            if (replicas.putIf(name, stored, current, next, ttlMillis)) return previous;
        }
        throw new LegioException("The local value of a key of replicated map " + name.substring("map/".length())
                + " changed " + TypeChecks.ATTEMPTS + " times while it was checked; nothing was written");
    }

    /// {@inheritDoc}
    @Override
    public ListenerRegistration addEntryListener(EntryListener<K, V> listener, boolean includeValue) {
        return listen(null, null, listener, includeValue);
    }

    /// {@inheritDoc}
    @Override
    public ListenerRegistration addEntryListener(K key, EntryListener<K, V> listener, boolean includeValue) {
        return listen(encode(key), null, listener, includeValue);
    }

    /// {@inheritDoc}
    @Override
    public ListenerRegistration addEntryListener(
            EntryPredicate<? super K, ? super V> predicate, EntryListener<K, V> listener, boolean includeValue) {
        return listen(null, Objects.requireNonNull(predicate, "predicate"), listener, includeValue);
    }

    private ListenerRegistration listen(
            byte[] key,
            EntryPredicate<? super K, ? super V> predicate,
            EntryListener<K, V> listener,
            boolean includeValue) {
        Objects.requireNonNull(listener, "listener");
        String map = name.substring("map/".length());
        return replicas.listen(
                name,
                key,
                includeValue || predicate != null,
                new LocalMapEvents<>(map, serializer, predicate, includeValue, listener));
    }

    /// {@return an entry view whose iterators read a snapshot of the local replica}
    @Override
    public Set<Entry<K, V>> entrySet() {
        return new AbstractSet<>() {
            @Override
            public int size() {
                return replicas.size(name);
            }

            @Override
            public Iterator<Entry<K, V>> iterator() {
                var entries = replicas.entries(name).entrySet().iterator();
                return new Iterator<>() {
                    private K last;

                    @Override
                    public boolean hasNext() {
                        return entries.hasNext();
                    }

                    @Override
                    @SuppressWarnings("unchecked")
                    public Entry<K, V> next() {
                        var e = entries.next();
                        K key = (K) serializer.fromBytes(e.getKey().array());
                        last = key;
                        return new SimpleEntry<>(key, decode(e.getValue())) {
                            @Override
                            public V setValue(V value) {
                                V previous = LocalMap.this.put(key, value);
                                super.setValue(value);
                                return previous;
                            }
                        };
                    }

                    @Override
                    public void remove() {
                        if (last == null) throw new IllegalStateException();
                        LocalMap.this.remove(last);
                        last = null;
                    }
                };
            }
        };
    }
}
