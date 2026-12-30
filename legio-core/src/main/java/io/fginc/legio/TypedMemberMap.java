package io.fginc.legio;

import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Compute;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.MapListener;
import io.fginc.legio.api.MapPage;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.TextEntries;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/** The common operations go through the same codec view as a client's; only the local ones are added. */
record TypedMemberMap<K, V>(
        MemberMap<String, String> text, io.fginc.legio.api.LegioMap<K, V> common, Codec<K> keys, Codec<V> values)
        implements MemberMap<K, V> {

    private String key(K key) {
        return TextEntries.key(keys.encode(Objects.requireNonNull(key)));
    }

    private K decodeKey(String stored) {
        K key = Objects.requireNonNull(keys.decode(stored));
        if (!key(key).equals(stored)) throw new IllegalArgumentException("Non-canonical map key");
        return key;
    }

    private V decode(String stored) {
        return stored == null ? null : Objects.requireNonNull(values.decode(stored));
    }

    @Override
    public Set<K> localKeySet() {
        var local = new LinkedHashSet<K>();
        for (String stored : text.localKeySet()) local.add(decodeKey(stored));
        return Collections.unmodifiableSet(local);
    }

    @Override
    public int partitionOf(K key) {
        return text.partitionOf(key(key));
    }

    @Override
    public Optional<Member> ownerOf(K key) {
        return text.ownerOf(key(key));
    }

    @Override
    public MapStats localStats() {
        return text.localStats();
    }

    @Override
    public ListenerRegistration addLocalEntryListener(EntryListener<K, V> listener, boolean includeValue) {
        Objects.requireNonNull(listener, "listener");
        return text.addLocalEntryListener(
                new EntryListener<>() {
                    @Override
                    public void onEvent(EntryEvent<String, String> event) {
                        listener.onEvent(new EntryEvent<>(
                                event.type(),
                                event.map(),
                                decodeKey(event.key()),
                                decode(event.oldValue()),
                                decode(event.newValue())));
                    }

                    @Override
                    public void onLost(EventsLost lost) {
                        listener.onLost(lost);
                    }
                },
                includeValue);
    }

    @Override
    public String name() {
        return common.name();
    }

    @Override
    public V get(K key) {
        return common.get(key);
    }

    @Override
    public boolean containsKey(K key) {
        return common.containsKey(key);
    }

    @Override
    public V put(K key, V value) {
        return common.put(key, value);
    }

    @Override
    public V put(K key, V value, Duration ttl) {
        return common.put(key, value, ttl);
    }

    @Override
    public V remove(K key) {
        return common.remove(key);
    }

    @Override
    public int size() {
        return common.size();
    }

    @Override
    public void clear() {
        common.clear();
    }

    @Override
    public boolean putIfAbsent(K key, V value) {
        return common.putIfAbsent(key, value);
    }

    @Override
    public boolean putIfAbsent(K key, V value, Duration ttl) {
        return common.putIfAbsent(key, value, ttl);
    }

    @Override
    public V put(K key, V value, Duration ttl, Duration maxIdle) {
        return common.put(key, value, ttl, maxIdle);
    }

    @Override
    public boolean putIfAbsent(K key, V value, Duration ttl, Duration maxIdle) {
        return common.putIfAbsent(key, value, ttl, maxIdle);
    }

    @Override
    public boolean setTtl(K key, Duration ttl) {
        return common.setTtl(key, ttl);
    }

    @Override
    public boolean replace(K key, V value) {
        return common.replace(key, value);
    }

    @Override
    public boolean replace(K key, V expected, V value) {
        return common.replace(key, expected, value);
    }

    @Override
    public boolean remove(K key, V expected) {
        return common.remove(key, expected);
    }

    @Override
    public Map<K, V> getAll(Set<K> keys) {
        return common.getAll(keys);
    }

    @Override
    public void putAll(Map<K, V> entries) {
        common.putAll(entries);
    }

    @Override
    public Map<K, V> removeAll(Set<K> keys) {
        return common.removeAll(keys);
    }

    @Override
    public CompletableFuture<V> getAsync(K key) {
        return common.getAsync(key);
    }

    @Override
    public CompletableFuture<V> putAsync(K key, V value) {
        return common.putAsync(key, value);
    }

    @Override
    public CompletableFuture<Void> setAsync(K key, V value) {
        return common.setAsync(key, value);
    }

    @Override
    public CompletableFuture<V> removeAsync(K key) {
        return common.removeAsync(key);
    }

    @Override
    public CompletableFuture<Boolean> deleteAsync(K key) {
        return common.deleteAsync(key);
    }

    @Override
    public CompletableFuture<Void> putAllAsync(Map<K, V> entries) {
        return common.putAllAsync(entries);
    }

    @Override
    public MapPage<Map.Entry<K, V>> page(String cursor, int limit) {
        return common.page(cursor, limit);
    }

    @Override
    public Registration addEntryListener(MapListener<K, V> listener, boolean includeValue) {
        return common.addEntryListener(listener, includeValue);
    }

    @Override
    public Registration addEntryListener(K key, MapListener<K, V> listener, boolean includeValue) {
        return common.addEntryListener(key, listener, includeValue);
    }

    @Override
    public Registration addEntryListener(MapPredicate predicate, MapListener<K, V> listener, boolean includeValue) {
        return common.addEntryListener(predicate, listener, includeValue);
    }

    @Override
    public long removeAll(MapPredicate predicate) {
        return common.removeAll(predicate);
    }

    @Override
    public long executeOnEntries(Compute.Processor processor, MapPredicate predicate) {
        return common.executeOnEntries(processor, predicate);
    }

    @Override
    public boolean evict(K key) {
        return common.evict(key);
    }

    @Override
    public void evictAll() {
        common.evictAll();
    }

    @Override
    public void putTransient(K key, V value) {
        common.putTransient(key, value);
    }

    @Override
    public void putTransient(K key, V value, Duration ttl) {
        common.putTransient(key, value, ttl);
    }

    @Override
    public void flush() {
        common.flush();
    }

    @Override
    public int loadAll(Set<K> keys, boolean replaceExisting) {
        return common.loadAll(keys, replaceExisting);
    }

    @Override
    public Registration follow(MapPredicate predicate, MapFollower<K, V> follower) {
        return common.follow(predicate, follower);
    }
}
