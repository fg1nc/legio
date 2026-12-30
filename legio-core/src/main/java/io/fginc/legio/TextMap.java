package io.fginc.legio;

import io.fginc.legio.api.Compute;
import io.fginc.legio.api.MapEvent;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.MapListener;
import io.fginc.legio.api.MapPage;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.TextEntries;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/** Both embedded applications and HTTP requests use the same checked operations. */
record TextMap(LegioMap<String, String> entries) implements MemberMap<String, String> {
    @Override
    public String name() {
        return entries.name();
    }

    @Override
    public String get(String key) {
        return entries.getChecked(TextEntries.key(key), String.class);
    }

    @Override
    public boolean containsKey(String key) {
        return entries.containsKey(TextEntries.key(key));
    }

    @Override
    public String put(String key, String value) {
        return entries.putChecked(TextEntries.key(key), TextEntries.value(value), String.class);
    }

    @Override
    public String put(String key, String value, Duration ttl) {
        return entries.putChecked(TextEntries.key(key), TextEntries.value(value), String.class, ttl);
    }

    @Override
    public String remove(String key) {
        return entries.removeChecked(TextEntries.key(key), String.class);
    }

    public int size() {
        return entries.size();
    }

    public void clear() {
        entries.clear();
    }

    public boolean putIfAbsent(String key, String value) {
        return entries.putIfAbsent(TextEntries.key(key), TextEntries.value(value)) == null;
    }

    public boolean putIfAbsent(String key, String value, Duration ttl) {
        var lifetime = Duration.ofMillis(TextEntries.ttlMillis(ttl));
        return entries.putIfAbsent(TextEntries.key(key), TextEntries.value(value), lifetime) == null;
    }

    @Override
    public String put(String key, String value, Duration ttl, Duration maxIdle) {
        return entries.putChecked(TextEntries.key(key), TextEntries.value(value), String.class, ttl, maxIdle);
    }

    @Override
    public boolean putIfAbsent(String key, String value, Duration ttl, Duration maxIdle) {
        return entries.putIfAbsent(TextEntries.key(key), TextEntries.value(value), ttl, maxIdle) == null;
    }

    @Override
    public boolean setTtl(String key, Duration ttl) {
        return entries.setTtl(TextEntries.key(key), ttl);
    }

    public boolean replace(String key, String value) {
        return entries.replaceChecked(TextEntries.key(key), TextEntries.value(value), String.class) != null;
    }

    public boolean replace(String key, String expected, String value) {
        return entries.replace(TextEntries.key(key), TextEntries.value(expected), TextEntries.value(value));
    }

    public boolean remove(String key, String expected) {
        return entries.remove(TextEntries.key(key), TextEntries.value(expected));
    }

    private static void validate(Set<String> keys) {
        TextEntries.batchSize(keys.size());
        keys.forEach(TextEntries::key);
    }

    public Map<String, String> getAll(Set<String> keys) {
        validate(keys);
        var found = entries.getAll(keys);
        found.values().forEach(String.class::cast);
        return found;
    }

    // Native putAll and removeAll overwrite arbitrary member values. Keep the primary's
    // checked compare-and-swap for every mutation, after validating the whole input.
    public void putAll(Map<String, String> values) {
        TextEntries.batchSize(values.size());
        var batch = new LinkedHashMap<>(values);
        validate(batch.keySet());
        batch.values().forEach(TextEntries::value);
        batch.forEach(this::put);
    }

    @Override
    public CompletableFuture<String> getAsync(String key) {
        return entries.getCheckedAsync(TextEntries.key(key), String.class);
    }

    @Override
    public CompletableFuture<String> putAsync(String key, String value) {
        return entries.putCheckedAsync(TextEntries.key(key), TextEntries.value(value), String.class);
    }

    @Override
    public CompletableFuture<Void> setAsync(String key, String value) {
        return entries.setCheckedAsync(TextEntries.key(key), TextEntries.value(value), String.class);
    }

    @Override
    public CompletableFuture<String> removeAsync(String key) {
        return entries.removeCheckedAsync(TextEntries.key(key), String.class);
    }

    @Override
    public CompletableFuture<Boolean> deleteAsync(String key) {
        return entries.deleteCheckedAsync(TextEntries.key(key), String.class);
    }

    @Override
    public CompletableFuture<Void> putAllAsync(Map<String, String> values) {
        TextEntries.batchSize(values.size());
        var batch = new LinkedHashMap<>(values);
        validate(batch.keySet());
        batch.values().forEach(TextEntries::value);
        return entries.putAllCheckedAsync(batch, String.class);
    }

    public Map<String, String> removeAll(Set<String> keys) {
        validate(keys);
        var removed = new LinkedHashMap<String, String>();
        for (String key : keys) {
            String previous = remove(key);
            if (previous != null) removed.put(key, previous);
        }
        return removed;
    }

    public MapPage<Map.Entry<String, String>> page(String cursor, int limit) {
        TextEntries.pageSize(limit);
        var page = entries.page(cursor, limit);
        return new MapPage<>(
                page.items().stream()
                        .map(e -> Map.entry(String.class.cast(e.getKey()), String.class.cast(e.getValue())))
                        .toList(),
                page.next());
    }

    @Override
    public Set<String> localKeySet() {
        var keys = entries.localKeySet();
        for (Object key : keys) String.class.cast(key);
        return keys;
    }

    @Override
    public int partitionOf(String key) {
        return entries.partitionOf(TextEntries.key(key));
    }

    @Override
    public Optional<Member> ownerOf(String key) {
        return entries.ownerOf(TextEntries.key(key));
    }

    @Override
    public MapStats localStats() {
        return entries.localStats();
    }

    @Override
    public ListenerRegistration addLocalEntryListener(EntryListener<String, String> listener, boolean includeValue) {
        return entries.addLocalEntryListener(listener, includeValue);
    }

    @Override
    public Registration addEntryListener(MapListener<String, String> listener, boolean includeValue) {
        return entries.addEntryListener(new Texts(listener), includeValue);
    }

    @Override
    public Registration addEntryListener(String key, MapListener<String, String> listener, boolean includeValue) {
        return entries.addEntryListener(TextEntries.key(key), new Texts(listener), includeValue);
    }

    @Override
    public Registration addEntryListener(
            MapPredicate predicate, MapListener<String, String> listener, boolean includeValue) {
        EntryPredicate<String, String> condition = QuerySupport.require().where(predicate.where());
        return entries.addEntryListener(condition, new Texts(listener), includeValue);
    }

    @Override
    public long removeAll(MapPredicate predicate) {
        return entries.removeText(QuerySupport.require().where(predicate.where()));
    }

    @Override
    public long executeOnEntries(Compute.Processor processor, MapPredicate predicate) {
        EntryPredicate<String, String> condition = QuerySupport.require().where(predicate.where());
        if (processor.value() != null) TextEntries.value(processor.value());
        return entries.executeOnText(
                new JavaEntryProcessors.SilentTextEdit(processor.mutation(), processor.value()), condition);
    }

    @Override
    public boolean evict(String key) {
        return entries.evict(TextEntries.key(key));
    }

    @Override
    public void evictAll() {
        entries.evictAll();
    }

    @Override
    public void putTransient(String key, String value) {
        entries.putTransientChecked(TextEntries.key(key), TextEntries.value(value), String.class);
    }

    @Override
    public void putTransient(String key, String value, Duration ttl) {
        entries.putTransientChecked(TextEntries.key(key), TextEntries.value(value), String.class, ttl);
    }

    @Override
    public void flush() {
        entries.flush();
    }

    @Override
    public int loadAll(Set<String> keys, boolean replaceExisting) {
        validate(keys);
        return (int) entries.loadAll(keys, replaceExisting);
    }

    @Override
    public Registration follow(MapPredicate predicate, MapFollower<String, String> follower) {
        EntryPredicate<String, String> condition = QuerySupport.require().where(predicate.where());
        return entries.followText(condition, follower);
    }

    /** A change of an entry that is not text is reported lost: the map may also hold Java objects. */
    record Texts(MapListener<String, String> listener) implements EntryListener<String, String> {
        Texts {
            Objects.requireNonNull(listener, "listener");
        }

        @Override
        public void onEvent(EntryEvent<String, String> event) {
            EntryEvent<?, ?> raw = event;
            if (!(raw.key() instanceof String key) || !text(raw.oldValue()) || !text(raw.newValue())) {
                listener.onLost(-1, 1);
                return;
            }
            listener.onEvent(new MapEvent<>(
                    MapEvent.Type.valueOf(event.type().name()), key, (String) raw.oldValue(), (String) raw.newValue()));
        }

        private static boolean text(Object value) {
            return value == null || value instanceof String;
        }

        @Override
        public void onLost(EventsLost lost) {
            listener.onLost(lost.partition(), lost.count());
        }
    }
}
