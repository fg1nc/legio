package io.fginc.legio.api;

import java.util.List;
import java.util.Objects;

/** Typed view of a text multimap. Codecs run in the caller's JVM. */
record EncodedMultiMap<K, V>(LegioMultiMap<String, String> text, Codec<K> keys, Codec<V> codec)
        implements LegioMultiMap<K, V> {
    EncodedMultiMap {
        Objects.requireNonNull(keys);
        Objects.requireNonNull(codec);
    }

    private String key(K key) {
        return TextEntries.key(keys.encode(Objects.requireNonNull(key)));
    }

    private String value(V value) {
        return TextEntries.value(codec.encode(Objects.requireNonNull(value)));
    }

    private List<V> decode(List<String> texts) {
        return texts.stream()
                .map(text -> {
                    V value = Objects.requireNonNull(codec.decode(text));
                    // Otherwise remove(key, value) would miss the value it came from.
                    if (!value(value).equals(text)) throw new IllegalArgumentException("Non-canonical value");
                    return value;
                })
                .toList();
    }

    public String name() {
        return text.name();
    }

    public boolean add(K key, V value) {
        return text.add(key(key), value(value));
    }

    public List<V> values(K key) {
        return decode(text.values(key(key)));
    }

    public int count(K key) {
        return text.count(key(key));
    }

    public boolean remove(K key, V value) {
        return text.remove(key(key), value(value));
    }

    public List<V> removeAll(K key) {
        return decode(text.removeAll(key(key)));
    }
}
