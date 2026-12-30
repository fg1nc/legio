package io.fginc.legio.api;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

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
        text.putAll(encodeEntries(entries));
    }

    private Map<String, String> encodeEntries(Map<K, V> entries) {
        TextEntries.batchSize(entries.size());
        var encoded = new LinkedHashMap<String, String>();
        entries.forEach((k, v) -> {
            if (encoded.put(key(k), value(v)) != null) throw new IllegalArgumentException("Duplicate encoded key");
        });
        return encoded;
    }

    public CompletableFuture<V> getAsync(K key) {
        return decoded(text.getAsync(key(key)));
    }

    public CompletableFuture<V> putAsync(K key, V value) {
        return decoded(text.putAsync(key(key), value(value)));
    }

    public CompletableFuture<Void> setAsync(K key, V value) {
        return text.setAsync(key(key), value(value));
    }

    public CompletableFuture<V> removeAsync(K key) {
        return decoded(text.removeAsync(key(key)));
    }

    public CompletableFuture<Boolean> deleteAsync(K key) {
        return text.deleteAsync(key(key));
    }

    public CompletableFuture<Void> putAllAsync(Map<K, V> entries) {
        return text.putAllAsync(encodeEntries(entries));
    }

    /** The decoded result of {@code stored}, or its exception as it is. Cancelling it cancels {@code stored}. */
    private CompletableFuture<V> decoded(CompletableFuture<String> stored) {
        var result = new CompletableFuture<V>() {
            @Override
            public boolean cancel(boolean mayInterrupt) {
                stored.cancel(mayInterrupt);
                return super.cancel(mayInterrupt);
            }
        };
        stored.whenComplete((value, failure) -> {
            if (failure != null) {
                result.completeExceptionally(failure);
                return;
            }
            try {
                result.complete(decode(value));
            } catch (RuntimeException | Error unreadable) {
                result.completeExceptionally(unreadable);
            }
        });
        return result;
    }

    public MapPage<Map.Entry<K, V>> page(String cursor, int limit) {
        var page = text.page(cursor, limit);
        return new MapPage<>(
                page.items().stream()
                        .map(e -> Map.entry(decodeKey(e.getKey()), decode(e.getValue())))
                        .toList(),
                page.next());
    }

    public long removeAll(MapPredicate predicate) {
        return text.removeAll(predicate);
    }

    public long executeOnEntries(Compute.Processor processor, MapPredicate predicate) {
        return text.executeOnEntries(processor, predicate);
    }

    public boolean evict(K key) {
        return text.evict(key(key));
    }

    public void evictAll() {
        text.evictAll();
    }

    public void putTransient(K key, V value) {
        text.putTransient(key(key), value(value));
    }

    public void putTransient(K key, V value, Duration ttl) {
        text.putTransient(key(key), value(value), ttl);
    }

    public void flush() {
        text.flush();
    }

    public int loadAll(Set<K> keys, boolean replaceExisting) {
        return text.loadAll(encodeKeys(keys), replaceExisting);
    }

    public Registration follow(MapPredicate predicate, MapFollower<K, V> follower) {
        Objects.requireNonNull(follower, "follower");
        return text.follow(predicate, new MapFollower<>() {
            @Override
            public void onEntry(int partition, String key, String value) {
                K decodedKey;
                try {
                    decodedKey = decodeKey(key);
                } catch (RuntimeException unreadable) {
                    follower.onUnreadable(partition);
                    return;
                }
                V decoded;
                try {
                    decoded = decode(value);
                } catch (RuntimeException unreadable) {
                    follower.onRemoved(partition, decodedKey); // its earlier value is no longer true
                    follower.onUnreadable(partition);
                    return;
                }
                follower.onEntry(partition, decodedKey, decoded);
            }

            @Override
            public void onRemoved(int partition, String key) {
                K decoded;
                try {
                    decoded = decodeKey(key);
                } catch (RuntimeException neverGiven) {
                    return;
                }
                follower.onRemoved(partition, decoded);
            }

            @Override
            public void onStale(int partition) {
                follower.onStale(partition);
            }

            @Override
            public void onLoaded(int partition, int remaining) {
                follower.onLoaded(partition, remaining);
            }

            @Override
            public void onUnreadable(int partition) {
                follower.onUnreadable(partition);
            }

            @Override
            public void onEnd(LegioException cause) {
                follower.onEnd(cause);
            }
        });
    }
}
