package io.fginc.legio.api;

import java.util.Objects;

class EncodedEntries<K, V> implements LegioEntries<K, V> {
    private final LegioEntries<String, String> text;
    private final Codec<K> keys;
    private final Codec<V> values;

    EncodedEntries(LegioEntries<String, String> text, Codec<K> keys, Codec<V> values) {
        this.text = text;
        this.keys = Objects.requireNonNull(keys);
        this.values = Objects.requireNonNull(values);
    }

    final String key(K key) {
        return TextEntries.key(keys.encode(Objects.requireNonNull(key)));
    }

    final String value(V value) {
        return TextEntries.value(values.encode(Objects.requireNonNull(value)));
    }

    final K decodeKey(String text) {
        K key = Objects.requireNonNull(keys.decode(text));
        if (!key(key).equals(text)) throw new IllegalArgumentException("Non-canonical map key");
        return key;
    }

    final V decode(String text) {
        return text == null ? null : Objects.requireNonNull(values.decode(text));
    }

    public String name() {
        return text.name();
    }

    public V get(K key) {
        return decode(text.get(key(key)));
    }

    public boolean containsKey(K key) {
        return text.containsKey(key(key));
    }

    public V put(K key, V value) {
        return decode(text.put(key(key), value(value)));
    }

    public V remove(K key) {
        return decode(text.remove(key(key)));
    }

    public int size() {
        return text.size();
    }

    public void clear() {
        text.clear();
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
