package io.fginc.legio.internal.crypto;

import io.fginc.legio.MapStats;
import io.fginc.legio.Member;
import io.fginc.legio.NearCacheStats;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.spi.ValueCipherProvider.Binding;
import io.fginc.legio.spi.ValueCipherProvider.Codec;
import io.fginc.legio.spi.ValueCipherProvider.Entries;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Client-side encryption of maps: a {@link Maps} that seals values (and protects keys) before they
 * go to the data layer, and opens what comes back. Maps whose {@link Protection} is
 * {@link Protection#NONE} pass through untouched.
 *
 * <p>Every operation keeps its meaning. Plain writes and reads seal and open around the same
 * operation. Conditional operations compare <em>plain</em> values, which the members cannot do since
 * sealed bytes are randomized: {@link MapOperation.ReplaceIf} and {@link MapOperation.RemoveIf}
 * read the stored value, open it and compare here, then swap or remove on the condition that the
 * stored bytes are still exactly the ones read (a compare-and-set on the primary). When another
 * write came in between, they read again. They return {@code false} only after a read that found
 * the key absent or holding another value, so they are as atomic as their plain versions.
 *
 * <p>With {@link Protection#KEYS_AND_VALUES}, the members hold the HMAC of each key: reading the
 * keys a member holds ({@link #localKeys}) is refused, the plain key being inside the sealed
 * values. {@link #entries} opens every value and gives the plain keys back.
 */
public final class EncryptedMaps implements Maps {

    private final Maps maps;
    private final Function<String, Optional<Entries>> policy;
    private final ConcurrentHashMap<String, Optional<Entries>> protections = new ConcurrentHashMap<>();

    /**
     * @param maps   the data layer
     * @param policy the protection of a map, by name; asked once per map
     * @param cipher seals and opens with this JVM's keys
     */
    public EncryptedMaps(Maps maps, Function<String, Protection> policy, Codec cipher) {
        this.maps = Objects.requireNonNull(maps, "maps");
        Objects.requireNonNull(policy, "policy");
        Objects.requireNonNull(cipher, "cipher");
        this.policy = map -> {
            Protection protection = policy.apply(map);
            return protection == Protection.NONE
                    ? Optional.empty()
                    : Optional.of(cipher.entries(map, protection == Protection.KEYS_AND_VALUES));
        };
    }

    private Entries encryption(String map) {
        return protections.computeIfAbsent(map, policy).orElse(null);
    }

    @Override
    public Result invokeConditional(String map, byte[] key, MapOperation operation) {
        if (encryption(map) != null) {
            throw new LegioException("Service operations do not support map encryption: " + map);
        }
        return maps.invokeConditional(map, key, operation);
    }

    @Override
    public Result readPrimary(Consistency level, String map, byte[] key) {
        Entries encryption = encryption(map);
        if (encryption == null) {
            return maps.readPrimary(level, map, key);
        }
        Binding binding = encryption.bind(key);
        byte[] stored = binding.storedKey();
        return opened(binding, maps.readPrimary(level, map, stored));
    }

    @Override
    public Result invoke(Consistency level, String map, byte[] key, MapOperation operation) {
        Entries encryption = encryption(map);
        if (encryption == null) {
            return maps.invoke(level, map, key, operation);
        }
        Binding binding = encryption.bind(key);
        Swap swap = swap(binding, operation);
        if (swap == null) {
            return opened(binding, maps.invoke(level, map, binding.storedKey(), sealed(map, binding, operation)));
        }
        while (true) {
            Result current = maps.readPrimary(level, map, binding.storedKey());
            Result refused = swap.refusal(current);
            if (refused != null) return refused;
            if (maps.invoke(level, map, binding.storedKey(), swap.on(current)).flag()) {
                return new Result(null, true);
            }
        }
    }

    @Override
    public CompletableFuture<Result> invokeAsync(Consistency level, String map, byte[] key, MapOperation operation) {
        Entries encryption = encryption(map);
        if (encryption == null) {
            return maps.invokeAsync(level, map, key, operation);
        }
        Binding binding = encryption.bind(key);
        Swap swap = swap(binding, operation);
        return swap != null
                ? swapAsync(level, map, binding, swap)
                : maps.invokeAsync(level, map, binding.storedKey(), sealed(map, binding, operation))
                        .thenApply(result -> opened(binding, result));
    }

    private CompletableFuture<Result> swapAsync(Consistency level, String map, Binding binding, Swap swap) {
        return maps.readPrimaryAsync(level, map, binding.storedKey()).thenCompose(current -> {
            Result refused = swap.refusal(current);
            if (refused != null) return CompletableFuture.completedFuture(refused);
            return maps.invokeAsync(level, map, binding.storedKey(), swap.on(current))
                    .thenCompose(swapped -> swapped.flag()
                            ? CompletableFuture.completedFuture(new Result(null, true))
                            : swapAsync(level, map, binding, swap));
        });
    }

    @Override
    public CompletableFuture<Result> readPrimaryAsync(Consistency level, String map, byte[] key) {
        Entries encryption = encryption(map);
        if (encryption == null) {
            return maps.readPrimaryAsync(level, map, key);
        }
        Binding binding = encryption.bind(key);
        return maps.readPrimaryAsync(level, map, binding.storedKey()).thenApply(result -> opened(binding, result));
    }

    /** What the members run for an operation that compares nothing. */
    private static MapOperation sealed(String map, Binding binding, MapOperation operation) {
        return switch (operation) {
            case MapOperation.Get _,
                    MapOperation.ContainsKey _,
                    MapOperation.Remove _,
                    MapOperation.Delete _,
                    MapOperation.SetTtl _,
                    MapOperation.Evict _,
                    MapOperation.Load _ -> operation;
            case MapOperation.Put put -> new MapOperation.Put(binding.seal(put.value()), put.ttl(), put.idle());
            case MapOperation.PutIfAbsent put ->
                new MapOperation.PutIfAbsent(binding.seal(put.value()), put.ttl(), put.idle());
            case MapOperation.Set set -> new MapOperation.Set(binding.seal(set.value()), set.ttl(), set.idle());
            case MapOperation.Replace replace -> new MapOperation.Replace(binding.seal(replace.value()));
            case MapOperation.Transient(MapOperation.Set set) -> new MapOperation.Transient(sealed(map, binding, set));
            case MapOperation.Transient(MapOperation.PutIfAbsent put) ->
                new MapOperation.Transient(sealed(map, binding, put));
            case MapOperation.Transient other ->
                throw new IllegalArgumentException(
                        "Not a transient write: " + other.write().label());
            case MapOperation.ReplaceIf _, MapOperation.RemoveIf _ ->
                throw new IllegalArgumentException("Compared here: " + operation.label());
            case MapOperation.Process _ -> throw processorsRefused(map);
            case MapOperation.Extension _ ->
                throw new LegioException("Service operations do not support map encryption: " + map);
        };
    }

    /** Runs on the members only for maps without protection: processors never see sealed values. */
    @Override
    public List<KeyResult> invokeAll(Consistency level, String map, List<byte[]> keys, MapOperation operation) {
        if (encryption(map) != null) {
            if (operation instanceof MapOperation.Get || operation instanceof MapOperation.Remove) {
                // sealed per key: one call each
                List<KeyResult> results = new ArrayList<>(keys.size());
                for (byte[] key : keys) {
                    Result r = invoke(level, map, key, operation);
                    results.add(new KeyResult(key, r.value(), r.flag()));
                }
                return results;
            }
            throw processorsRefused(map);
        }
        return maps.invokeAll(level, map, keys, operation);
    }

    @Override
    public List<KeyResult> invokeOnEntries(Consistency level, String map, MapOperation operation) {
        if (encryption(map) != null) {
            throw processorsRefused(map);
        }
        return maps.invokeOnEntries(level, map, operation);
    }

    /** Runs on the members only for maps without protection: a predicate never sees sealed values. */
    @Override
    public Matched invokeOnMatches(Consistency level, String map, byte[] selection, MapOperation operation) {
        if (encryption(map) != null) {
            throw new LegioException("Map '" + map + "' is encrypted: a predicate runs on the members, which only hold"
                    + " sealed values; not supported. Read the entries here (entrySet), filter them in this JVM and"
                    + " write them one by one.");
        }
        return maps.invokeOnMatches(level, map, selection, operation);
    }

    /** Runs on the members only for maps without protection: a query never sees sealed values. */
    @Override
    public QueryResult query(String map, byte[] query) {
        if (encryption(map) != null) {
            throw new LegioException("Map '" + map + "' is encrypted: a query runs on the members, which only hold"
                    + " sealed values; not supported. Read the entries here (entrySet) and filter them in this JVM.");
        }
        return maps.query(map, query);
    }

    private static LegioException processorsRefused(String map) {
        return new LegioException("Map '" + map + "' is encrypted: an entry processor runs on the members, which"
                + " never hold its key; not supported. Read, change and write the entry in this JVM.");
    }

    /**
     * Replaces the value by {@code sealedNext} ({@code null}: removes the key) if its plain value
     * equals {@code expected}: reads on the primary (never from a near cache), compares here, and
     * swaps on the exact stored bytes, again until the bytes read are still there or the value differs.
     * With {@code memoryOnly}, the new value does not reach the external store.
     */
    private record Swap(Binding binding, byte[] expected, byte[] sealedNext, long ttl, long idle, boolean memoryOnly) {

        /** The answer to give when {@code current} does not hold the expected value; null when it does. */
        Result refusal(Result current) {
            byte[] plain = current.value() == null ? null : binding.open(current.value());
            return plain == null || !Arrays.equals(plain, expected) ? new Result(plain, false) : null;
        }

        /** The write that applies only if the stored bytes are still those of {@code current}. */
        MapOperation on(Result current) {
            MapOperation write = sealedNext == null
                    ? new MapOperation.RemoveIf(current.value())
                    : new MapOperation.ReplaceIf(current.value(), sealedNext, ttl, idle);
            return memoryOnly ? new MapOperation.Transient(write) : write;
        }
    }

    /** Null for an operation that compares nothing. */
    private static Swap swap(Binding binding, MapOperation operation) {
        return switch (operation) {
            case MapOperation.ReplaceIf replace -> swap(binding, replace, false);
            case MapOperation.Transient(MapOperation.ReplaceIf replace) -> swap(binding, replace, true);
            case MapOperation.RemoveIf remove ->
                new Swap(binding, remove.expected(), null, MapOperation.DEFAULT_TTL, MapOperation.DEFAULT_IDLE, false);
            default -> null;
        };
    }

    private static Swap swap(Binding binding, MapOperation.ReplaceIf replace, boolean memoryOnly) {
        return new Swap(
                binding, replace.expected(), binding.seal(replace.value()), replace.ttl(), replace.idle(), memoryOnly);
    }

    @Override
    public long size(String map) {
        return maps.size(map);
    }

    @Override
    public List<KeyValue> entries(String map) {
        return opened(map, maps.entries(map));
    }

    /** The cursor goes through as it is: it names stored keys, protected or not. */
    @Override
    public EntryPage page(String map, Cursor from, int limit) {
        EntryPage page = maps.page(map, from, limit);
        return new EntryPage(opened(map, page.entries()), page.after(), page.next());
    }

    /** Sealed here, each value with its key, like a single {@code set}. */
    @Override
    public void setAll(Consistency level, String map, List<KeyValue> entries) {
        Entries encryption = encryption(map);
        if (encryption == null) {
            maps.setAll(level, map, entries);
            return;
        }
        maps.setAll(level, map, sealed(encryption, entries));
    }

    @Override
    public CompletableFuture<Void> setAllAsync(Consistency level, String map, List<KeyValue> entries) {
        Entries encryption = encryption(map);
        return maps.setAllAsync(level, map, encryption == null ? entries : sealed(encryption, entries));
    }

    private static List<KeyValue> sealed(Entries encryption, List<KeyValue> entries) {
        List<KeyValue> sealed = new ArrayList<>(entries.size());
        for (KeyValue kv : entries) {
            Binding binding = encryption.bind(kv.key());
            sealed.add(new KeyValue(binding.storedKey(), binding.seal(kv.value())));
        }
        return sealed;
    }

    private List<KeyValue> opened(String map, List<KeyValue> entries) {
        Entries encryption = encryption(map);
        if (encryption == null) {
            return entries;
        }
        List<KeyValue> plain = new ArrayList<>(entries.size());
        for (KeyValue kv : entries) {
            var entry = encryption.open(kv.key(), kv.value());
            plain.add(new KeyValue(entry.getKey(), entry.getValue()));
        }
        return plain;
    }

    @Override
    public void clear(String map) {
        maps.clear(map);
    }

    @Override
    public void requireDestruction(String map) {
        maps.requireDestruction(map);
    }

    @Override
    public ObjectCounts objects(String map, byte[] object) {
        return maps.objects(map, object);
    }

    @Override
    public boolean destroy(String map, byte[] object, boolean spread) {
        return maps.destroy(map, object, spread);
    }

    @Override
    public MapStats localStats(String map) {
        return maps.localStats(map);
    }

    @Override
    public MapStats stats(String map) {
        return maps.stats(map);
    }

    /**
     * Opens the events here, with this JVM's keys: the members send sealed values (and, with
     * protected keys, the HMAC of each key). With protected keys, the plain key is read from the
     * sealed value, so the values always travel; they are handed to the sink only when asked for.
     */
    @Override
    public Subscription subscribe(String map, boolean local, boolean includeValues, EventSink sink) {
        Entries encryption = encryption(map);
        if (encryption == null) {
            return maps.subscribe(map, local, includeValues, sink);
        }
        return maps.subscribe(
                map, local, includeValues || encryption.protectsKeys(), opening(encryption, includeValues, sink));
    }

    /** Hands to {@code sink} what it receives, opened. */
    private static EventSink opening(Entries encryption, boolean includeValues, EventSink sink) {
        return new EventSink() {
            @Override
            public void event(Event event) {
                var change = encryption.change(event.key(), event.oldValue(), event.newValue(), includeValues);
                sink.event(new Event(event.type(), change.key(), change.oldValue(), change.newValue()));
            }

            @Override
            public void lost(int partition, long count) {
                sink.lost(partition, count);
            }

            @Override
            public void reset(int partition, long epoch) {
                sink.reset(partition, epoch);
            }
        };
    }

    /** One key is recognised by its stored form; a predicate would only see sealed values, and is refused. */
    @Override
    public Subscription subscribe(String map, EventFilter filter, boolean includeValues, EventSink sink) {
        Entries encryption = encryption(map);
        if (encryption == null) {
            return maps.subscribe(map, filter, includeValues, sink);
        }
        if (!(filter instanceof EventFilter.Key one)) {
            throw new LegioException("Map '" + map + "' is encrypted: the predicate of a listener runs on the members,"
                    + " which only hold sealed values; not supported. Listen to the map, or to one key, and filter"
                    + " in this JVM.");
        }
        return maps.subscribe(
                map,
                new EventFilter.Key(encryption.bind(one.key()).storedKey()),
                includeValues || encryption.protectsKeys(),
                opening(encryption, includeValues, sink));
    }

    /** The members test the predicate, and only hold sealed values. */
    @Override
    public Subscription follow(String map, EventFilter.Matching filter, FollowSink sink) {
        if (encryption(map) != null) {
            throw new LegioException("Map '" + map + "' is encrypted: the predicate runs on the members, which only"
                    + " hold sealed values; it cannot be followed. Listen to the map and filter in this JVM.");
        }
        return maps.follow(map, filter, sink);
    }

    /** The store's keys are already in their stored form (HMAC or serialized key) and its values sealed: nothing to protect. */
    @Override
    public long loadAll(String map) {
        return maps.loadAll(map);
    }

    @Override
    public long loadAll(String map, List<byte[]> keys, boolean replace) {
        Entries encryption = encryption(map);
        return maps.loadAll(
                map,
                encryption == null
                        ? keys
                        : keys.stream()
                                .map(key -> encryption.bind(key).storedKey())
                                .toList(),
                replace);
    }

    /** No value is read on the members: sealed entries are evicted like the others. */
    @Override
    public void evictAll(String map) {
        maps.evictAll(map);
    }

    @Override
    public void flush(String map) {
        maps.flush(map);
    }

    @Override
    public NearCacheStats nearCacheStats(String map) {
        return maps.nearCacheStats(map);
    }

    @Override
    public List<byte[]> localKeys(String map) {
        Entries encryption = encryption(map);
        if (encryption != null && encryption.protectsKeys()) {
            throw new LegioException("Map '" + map + "' encrypts its keys: members hold only their HMAC, so the keys"
                    + " a member holds cannot be listed there; iterate the map (keySet) instead");
        }
        return maps.localKeys(map);
    }

    /** The partition of the key as stored: its HMAC when the map protects its keys. */
    @Override
    public int partitionOf(String map, byte[] key) {
        Entries encryption = encryption(map);
        return maps.partitionOf(
                map, encryption == null ? key : encryption.bind(key).storedKey());
    }

    @Override
    public Member primary(int partition) {
        return maps.primary(partition);
    }

    @Override
    public boolean hasQuorum(String map) {
        return maps.hasQuorum(map);
    }

    private static Result opened(Binding binding, Result result) {
        return result.value() == null ? result : new Result(binding.open(result.value()), result.flag());
    }
}
