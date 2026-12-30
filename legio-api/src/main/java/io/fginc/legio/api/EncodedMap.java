package io.fginc.legio.api;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

final class EncodedMap<K, V> extends EncodedEntries<K, V> implements LegioMap<K, V> {
    private final LegioMap<String, String> text;

    EncodedMap(LegioMap<String, String> text, Codec<K> keys, Codec<V> values) {
        super(text, keys, values);
        this.text = text;
    }

    public V put(K key, V value, Duration ttl) {
        return decode(text.put(key(key), value(value), ttl));
    }

    public boolean putIfAbsent(K key, V value) {
        return text.putIfAbsent(key(key), value(value));
    }

    public boolean putIfAbsent(K key, V value, Duration ttl) {
        return text.putIfAbsent(key(key), value(value), ttl);
    }

    public V put(K key, V value, Duration ttl, Duration maxIdle) {
        return decode(text.put(key(key), value(value), ttl, maxIdle));
    }

    public boolean putIfAbsent(K key, V value, Duration ttl, Duration maxIdle) {
        return text.putIfAbsent(key(key), value(value), ttl, maxIdle);
    }

    public boolean setTtl(K key, Duration ttl) {
        return text.setTtl(key(key), ttl);
    }

    public boolean replace(K key, V value) {
        return text.replace(key(key), value(value));
    }

    public boolean replace(K key, V expected, V value) {
        return text.replace(key(key), value(expected), value(value));
    }

    public boolean remove(K key, V expected) {
        return text.remove(key(key), value(expected));
    }

    private Set<String> encodeKeys(Set<K> keys) {
        TextEntries.batchSize(keys.size());
        var encoded = new LinkedHashSet<String>();
        for (K k : keys) if (!encoded.add(key(k))) throw new IllegalArgumentException("Duplicate encoded key");
        return encoded;
    }

    private Map<K, V> decodeEntries(Map<String, String> entries) {
        var result = new LinkedHashMap<K, V>();
        entries.forEach((k, v) -> result.put(decodeKey(k), decode(v)));
        return result;
    }

    public Map<K, V> getAll(Set<K> keys) {
        return decodeEntries(text.getAll(encodeKeys(keys)));
    }

    public Map<K, V> removeAll(Set<K> keys) {
        return decodeEntries(text.removeAll(encodeKeys(keys)));
    }

    public void putAll(Map<K, V> entries) {
        TextEntries.batchSize(entries.size());
        var encoded = new LinkedHashMap<String, String>();
        entries.forEach((k, v) -> {
            if (encoded.put(key(k), value(v)) != null) throw new IllegalArgumentException("Duplicate encoded key");
        });
        text.putAll(encoded);
    }

    public MapPage<Map.Entry<K, V>> page(String cursor, int limit) {
        var page = text.page(cursor, limit);
        return new MapPage<>(
                page.items().stream()
                        .map(e -> Map.entry(decodeKey(e.getKey()), decode(e.getValue())))
                        .toList(),
                page.next());
    }

    public MapRegistration addEntryListener(MapListener<K, V> listener, boolean includeValue) {
        return text.addEntryListener(decoding(listener), includeValue);
    }

    public MapRegistration addEntryListener(K key, MapListener<K, V> listener, boolean includeValue) {
        return text.addEntryListener(key(key), decoding(listener), includeValue);
    }

    public MapRegistration addEntryListener(MapPredicate predicate, MapListener<K, V> listener, boolean includeValue) {
        return text.addEntryListener(predicate, decoding(listener), includeValue);
    }

    public long removeAll(MapPredicate predicate) {
        return text.removeAll(predicate);
    }

    public long executeOnEntries(Compute.Processor processor, MapPredicate predicate) {
        return text.executeOnEntries(processor, predicate);
    }

    private MapListener<String, String> decoding(MapListener<K, V> listener) {
        Objects.requireNonNull(listener, "listener");
        return new MapListener<>() {
            @Override
            public void onEvent(MapEvent<String, String> event) {
                MapEvent<K, V> decoded;
                try {
                    decoded = new MapEvent<>(
                            event.type(), decodeKey(event.key()), decode(event.oldValue()), decode(event.newValue()));
                } catch (RuntimeException unreadable) {
                    listener.onLost(-1, 1);
                    return;
                }
                listener.onEvent(decoded);
            }

            @Override
            public void onLost(int partition, long count) {
                listener.onLost(partition, count);
            }

            @Override
            public void onEnd(LegioException cause) {
                listener.onEnd(cause);
            }
        };
    }
}
