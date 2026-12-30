package io.fginc.legio;

import static io.fginc.legio.api.TextEntries.idleMillis;
import static io.fginc.legio.api.TextEntries.ttlMillis;

import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.MapPage;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.node.TrafficMeter;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.spi.Serializer;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * A map whose entries are spread over the members of the cluster, each entry held by one primary
 * member and {@code backupCount} backups.
 *
 * <p>Single-key operations ({@code get}, {@code put}, {@code putIfAbsent}, {@code replace},
 * {@code remove}...) run atomically on the entry's primary. {@code size} and {@code clear} ask
 * every member: they are not atomic. {@code entrySet}, {@code keySet} and {@code values} read the
 * map page by page as they are iterated ({@link #page}): an entry present during the whole
 * iteration is seen exactly once, one written or removed meanwhile may or may not be; only one page
 * is held in this JVM at a time (at most {@value #MAX_PAGE} entries). {@code putAll} sends its entries grouped by member, like
 * {@code set} for each key.
 *
 * <p><b>Lost answers</b>: a single-key operation runs at most once. When its primary is
 * unreachable before the request leaves, it waits for the next primary; when the request left but
 * no answer came within {@code callTimeout}, reads and default {@code set} are sent again: every
 * copy of the partition keeps a receipt of a set, so the attempt sent again, to the same primary
 * or to a backup that took over, is answered as the first one was and writes nothing over a later
 * write. A {@code set} that no copy can tell about any more (receipt forgotten, copy back from disk
 * alone), and every other
 * write ({@code put}, {@code putIfAbsent}, {@code replace}, {@code remove}, {@code compute},
 * {@code merge}, {@code executeOnKey}...) throws an {@link UnknownOutcomeException}: it may have
 * been applied. Read the entry before trying again. A slow or frozen backup
 * does not cause it: without {@link #withConsistency}, the primary waits for its backups at most
 * half of {@code callTimeout}, then answers and replays the copy later.
 *
 * <p>Keys and values are stored as bytes by the configured {@link Serializer} (by default: a
 * compact format for JDK types, collections, records, enums and registered types, Java
 * serialization for other {@link java.io.Serializable} objects; see
 * {@link LegioConfig.Builder#registerType}). Members never deserialize what they store, so a member
 * does not need the application's classes. Two keys are equal when their serialized bytes are
 * equal: use keys whose encoding is deterministic (not a HashSet or HashMap).
 *
 * <p><b>Expiry and size</b> ({@link MapConfig}): an entry may expire after a time to live (per map,
 * or per entry with {@link #put(Object, Object, Duration)}) or after a maximum idle time (per map, or per
 * entry with {@link #put(Object, Object, Duration, Duration)}), and a map may have a maximum size per member.
 * Each write sets both deadlines again, from its arguments or else from the map's settings;
 * {@link #setTtl} moves the first one without writing the value. A time to live beyond the last representable millisecond
 * expires at that millisecond ({@link Long#MAX_VALUE} since the epoch). An expired entry is invisible at once to every operation
 * and purged in the background within seconds. {@link #localStats()} and {@link #stats()} give the
 * map's figures.
 *
 * <p><b>Encryption</b> ({@link MapConfig.Builder#encrypted}): values are sealed in this JVM before
 * they leave it and opened when they come back; the members only store sealed bytes, and, unless
 * keys are left in clear, the HMAC of each key. Every operation here works the same way;
 * conditional ones ({@code replace(k, old, new)}, {@code remove(k, v)}, and so {@code compute} and
 * {@code merge}) compare plain values in this JVM, then swap the exact stored bytes atomically on the
 * primary, again if another write came in between. Entry processors are refused: they would run on
 * the members, which never hold the keys.
 *
 * <p><b>Entry processors</b> ({@link #executeOnKey}, {@link #executeOnKeys},
 * {@link #executeOnEntries}): code that reads and changes an entry on its primary, under the
 * partition lock, in one round trip; see {@link EntryProcessor}.
 *
 * <p><b>Queries</b> ({@link #values(EntryPredicate)}, {@link #keySet(EntryPredicate)},
 * {@link #entrySet(EntryPredicate)}, {@link #project}, {@link #aggregate}): each data member
 * evaluates the query on the partitions it is primary for, in parallel, and sends back only the
 * matches, their projections, or one accumulation per partition; nothing else crosses the network.
 * Install {@code legio-query} on the caller and every data member.
 * Conditions built with {@code io.fginc.legio.query.Predicates} use the map's indexes ({@link MapConfig.Builder#index}).
 * What a query sees: each partition is read once, at one instant, on the member that serves it as
 * active primary (a primary still syncing after a migration is waited for); a partition whose
 * primary changed before it was read is asked again of its new primary, so the result covers every
 * partition exactly once. It is not a snapshot of the whole map: a write made while the query runs
 * may or may not be seen. Members need the classes of the keys, values and query code; encrypted maps
 * refuse queries.
 *
 * <p><b>Split-brain protection</b> ({@link MapConfig.Builder#minClusterSize}): a map may refuse its
 * writes, its reads or both with a {@link QuorumException} on a member that sees fewer data members
 * than its minimum, so that the smaller side of a network split stops serving; {@link #hasQuorum()}
 * tells whether it would.
 *
 * <p><b>Placement</b>: a key's bytes choose its partition, the same in every map. A key that
 * implements {@link AffinityKey} goes where its affinity goes instead, so that related entries of
 * several maps share a primary; {@link #partitionOf} and {@link #ownerOf} tell where a key is.
 */
public final class LegioMap<K, V> extends AbstractMap<K, V> implements ConcurrentMap<K, V> {

    private final String name;
    private final Maps maps;
    private final Serializer serializer;
    /** The classes accepted when reading what an entry processor or a query threw. */
    private final io.fginc.legio.internal.serial.SerialFilter filter;

    private final Consistency consistency;
    private final TrafficMeter meter;
    private final AsyncCalls async;

    /** A map Legio uses for its own data: no entry processor or query of the application runs on it. */
    LegioMap(String name, Maps maps, Serializer serializer) {
        this(
                name,
                maps,
                serializer,
                io.fginc.legio.internal.serial.SerialFilter.DEFAULT,
                null,
                AsyncCalls.untraced(),
                null);
    }

    LegioMap(
            String name,
            Maps maps,
            Serializer serializer,
            io.fginc.legio.internal.serial.SerialFilter filter,
            TrafficMeter meter,
            AsyncCalls async) {
        this(name, maps, serializer, filter, meter, async, null);
    }

    private LegioMap(
            String name,
            Maps maps,
            Serializer serializer,
            io.fginc.legio.internal.serial.SerialFilter filter,
            TrafficMeter meter,
            AsyncCalls async,
            Consistency consistency) {
        this.meter = meter;
        this.async = async;
        this.consistency = consistency;
        this.name = name;
        this.maps = maps;
        this.serializer = serializer;
        this.filter = filter;
    }

    /// A new handle for the same map with a threshold for single-key operations. The original handle and
    /// cluster-wide scans are unchanged. A [LegioException] on a write can mean that only some replicas
    /// stored it. Read before deciding whether to retry.
    ///
    /// @param level response threshold to apply to single-key operations on the new handle
    /// @return a handle to the same map with the requested policy
    public LegioMap<K, V> withConsistency(Consistency level) {
        return new LegioMap<>(name, maps, serializer, filter, meter, async, Objects.requireNonNull(level, "level"));
    }

    /// Returns the cluster-wide name used to open this map.
    ///
    /// @return the cluster-wide map name
    public String name() {
        return name;
    }

    // Time the caller's operation, including type checks and any retries. Private
    // maps opened by the engine do not participate in application measurements.
    private <T> T measure(boolean write, Supplier<T> operation) {
        if (meter == null) return operation.get();
        long start = System.nanoTime();
        boolean failed = true;
        try {
            T result = operation.get();
            failed = false;
            return result;
        } finally {
            meter.record(MapTraffic.http(), write, System.nanoTime() - start, failed);
        }
    }

    /// Reads the value using this map's read policy.
    ///
    /// @param key non-null key to look up
    /// @return the decoded value, or `null` if absent
    @Override
    public V get(Object key) {
        return measure(false, () -> decode(invoke(key, new MapOperation.Get()).value()));
    }

    /// Like [#get(Object)], but returns the value only if it is a `type`. For maps that clients of several
    /// languages or versions share, like [#putChecked(Object, Object, Class)].
    ///
    /// @param key non-null key identifying the mapping
    /// @param type expected runtime class of the stored value
    /// @return the value, or `null` if the key is absent
    /// @throws ClassCastException if the value is not a `type`, or cannot be read in this JVM
    ///                            (its class is missing here, for example)
    public V getChecked(Object key, Class<V> type) {
        return measure(false, () -> {
            Objects.requireNonNull(type, "type");
            byte[] stored = invoke(key, new MapOperation.Get()).value();
            return stored == null ? null : TypeChecks.stored(serializer, stored, type);
        });
    }

    /// Tests whether the map contains a mapping for this key without returning its value.
    ///
    /// @param key non-null key identifying the mapping
    /// @return `true` if a mapping for this key exists
    @Override
    public boolean containsKey(Object key) {
        return measure(false, () -> invoke(key, new MapOperation.ContainsKey()).flag());
    }

    /// Associates a value with a key on its primary using the map's default expiry policy. To set a
    /// lifetime for this write, use [#put(Object, Object, java.time.Duration)].
    ///
    /// @param key non-null key to update
    /// @param value non-null value to store
    /// @return the previous value, or `null` if the key was absent
    @Override
    public V put(K key, V value) {
        return measure(true, () -> {
            Objects.requireNonNull(value, "value");
            return decode(invoke(key, new MapOperation.Put(encode(value), MapOperation.DEFAULT_TTL))
                    .value());
        });
    }

    /// Stores the value, which expires `ttl` after this write ([Duration#ZERO]: never, whatever the map's
    /// default time to live). Returns the previous value.
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @param ttl lifetime from this write, or `Duration.ZERO` to disable time-based expiry
    /// @return the previous value, or `null` for a new key
    public V put(K key, V value, Duration ttl) {
        return measure(true, () -> {
            Objects.requireNonNull(value, "value");
            return decode(invoke(key, new MapOperation.Put(encode(value), ttlMillis(ttl)))
                    .value());
        });
    }

    /// Stores the value with its own lifetime and its own maximum idle time, whatever the map's settings.
    /// The entry expires at the first of the two deadlines. [Duration#ZERO] disables one. `get`,
    /// `getAll`, `containsKey` and every write renew the idle time; iterations, queries and `size` do not.
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @param ttl lifetime from this write, or `Duration.ZERO` to disable time-based expiry
    /// @param maxIdle time without a read nor a write after which the entry expires, or `Duration.ZERO`
    /// @return the previous value, or `null` for a new key
    public V put(K key, V value, Duration ttl, Duration maxIdle) {
        return measure(true, () -> {
            Objects.requireNonNull(value, "value");
            return decode(invoke(key, new MapOperation.Put(encode(value), ttlMillis(ttl), idleMillis(maxIdle)))
                    .value());
        });
    }

    /// Makes the entry expire `ttl` from now, without sending its value ([Duration#ZERO]: no lifetime
    /// any more). One atomic step on the primary. The entry keeps its value and its maximum idle time,
    /// whose count starts again.
    ///
    /// Listeners and the map's [io.fginc.legio.spi.MapStore] do not hear of it: the value is the same.
    /// Near caches drop their copy when the entry expires sooner. If the key is only in the map's store,
    /// it is loaded first, as by `get`. After an [UnknownOutcomeException], calling again is safe.
    ///
    /// @param key non-null key identifying the mapping
    /// @param ttl lifetime from now, or `Duration.ZERO` to disable time-based expiry
    /// @return `true` if the entry was there; `false`, and nothing changes, if it is absent or expired
    public boolean setTtl(K key, Duration ttl) {
        return measure(
                true, () -> invoke(key, new MapOperation.SetTtl(ttlMillis(ttl))).flag());
    }

    /// Like [#put(Object, Object)], but stores the value only if the current one, if any, is a
    /// `type`. For maps that clients of several languages or versions share, where a key may
    /// hold a value of another type than the one this caller handles (the server's text routes use
    /// `String.class`).
    ///
    /// The check and the write are one atomic step on the primary: the write applies only if the
    /// entry still holds the exact bytes that were checked. When another write comes in between, the
    /// new value is checked again, at most 100 times. The value is read on the primary, never in this
    /// JVM's near cache.
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @param type expected runtime class of the stored value
    /// @return the previous value, or `null` if the key was absent
    /// @throws ClassCastException if `value`, or the current value, is not a `type`, or
    ///                            if the current value cannot be read in this JVM (its class is
    ///                            missing here, for example); nothing is written
    /// @throws LegioException     if the entry changed 100 times while it was checked; nothing is
    ///                            written
    public V putChecked(K key, V value, Class<V> type) {
        return measure(true, () -> checkedPut(key, value, type, MapOperation.DEFAULT_TTL, MapOperation.DEFAULT_IDLE));
    }

    /// [#putChecked(Object, Object, Class)] with a time to live, like [#put(Object, Object, Duration)]:
    /// the value expires `ttl` after this write ([Duration#ZERO]: never). Replacing a value with an
    /// explicit time to live needs every member at this version: a member of the previous version refuses
    /// it.
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @param type expected runtime class of the stored value
    /// @param ttl lifetime from this write, or `Duration.ZERO` to disable time-based expiry
    /// @return the previous value after type checking, or `null` for a new key
    public V putChecked(K key, V value, Class<V> type, Duration ttl) {
        return measure(true, () -> checkedPut(key, value, type, ttlMillis(ttl), MapOperation.DEFAULT_IDLE));
    }

    /// [#putChecked(Object, Object, Class)] with a lifetime and a maximum idle time, like
    /// [#put(Object, Object, Duration, Duration)].
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @param type expected runtime class of the stored value
    /// @param ttl lifetime from this write, or `Duration.ZERO` to disable time-based expiry
    /// @param maxIdle time without a read nor a write after which the entry expires, or `Duration.ZERO`
    /// @return the previous value after type checking, or `null` for a new key
    public V putChecked(K key, V value, Class<V> type, Duration ttl, Duration maxIdle) {
        return measure(true, () -> checkedPut(key, value, type, ttlMillis(ttl), idleMillis(maxIdle)));
    }

    private V checkedPut(K key, V value, Class<V> type, long ttl, long idle) {
        Objects.requireNonNull(key, "key");
        byte[] next = encode(TypeChecks.value(value, type));
        for (int attempt = 0; attempt < TypeChecks.ATTEMPTS; attempt++) {
            Maps.Result result = invoke(key, new MapOperation.PutIfAbsent(next, ttl, idle));
            if (result.flag()) return null;
            byte[] current = result.value();
            V previous = TypeChecks.stored(serializer, current, type);
            // Compare the exact bytes checked, even if the serializer is not deterministic.
            if (invoke(key, new MapOperation.ReplaceIf(current, next, ttl, idle))
                    .flag()) return previous;
        }
        throw contended();
    }

    /// Like [#replace(Object, Object)]: stores the value only if the key is present and its current value
    /// is a `type`. Atomic and bounded like [#putChecked(Object, Object, Class)], with the same
    /// exceptions.
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @param type expected runtime class of the stored value
    /// @return the previous value, or `null` if the key was absent (nothing is written)
    public V replaceChecked(K key, V value, Class<V> type) {
        return measure(true, () -> {
            Objects.requireNonNull(key, "key");
            byte[] next = encode(TypeChecks.value(value, type));
            for (int attempt = 0; attempt < TypeChecks.ATTEMPTS; attempt++) {
                byte[] current = readPrimary(key);
                if (current == null) return null;
                V previous = TypeChecks.stored(serializer, current, type);
                if (invoke(key, new MapOperation.ReplaceIf(current, next)).flag()) return previous;
            }
            throw contended();
        });
    }

    /// Like [#remove(Object)]: removes the key only if its current value is a `type`. Atomic and bounded
    /// like [#putChecked(Object, Object, Class)], with the same exceptions.
    ///
    /// @param key non-null key identifying the mapping
    /// @param type expected runtime class of the stored value
    /// @return the removed value, or `null` if the key was absent
    public V removeChecked(K key, Class<V> type) {
        return measure(true, () -> {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(type, "type");
            for (int attempt = 0; attempt < TypeChecks.ATTEMPTS; attempt++) {
                byte[] current = readPrimary(key);
                if (current == null) return null;
                V previous = TypeChecks.stored(serializer, current, type);
                if (invoke(key, new MapOperation.RemoveIf(current)).flag()) return previous;
            }
            throw contended();
        });
    }

    private LegioException contended() {
        return new LegioException("The entry of a key of map " + name + " changed " + TypeChecks.ATTEMPTS
                + " times while it was checked; nothing was written");
    }

    private byte[] readPrimary(Object key) {
        return maps.readPrimary(consistency, name, StoredKeys.encode(serializer, key))
                .value();
    }

    /// Stores the value with the map's time to live; unlike [#put], does not fetch the previous value.
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    public void set(K key, V value) {
        measure(true, () -> {
            Objects.requireNonNull(value, "value");
            invoke(key, new MapOperation.Set(encode(value), MapOperation.DEFAULT_TTL));
            return null;
        });
    }

    /// Stores the value, which expires `ttl` after this write ([Duration#ZERO]: never).
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @param ttl lifetime from this write, or `Duration.ZERO` to disable time-based expiry
    public void set(K key, V value, Duration ttl) {
        measure(true, () -> {
            Objects.requireNonNull(value, "value");
            invoke(key, new MapOperation.Set(encode(value), ttlMillis(ttl)));
            return null;
        });
    }

    /// Like [#put(Object, Object, Duration, Duration)], without fetching the previous value.
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @param ttl lifetime from this write, or `Duration.ZERO` to disable time-based expiry
    /// @param maxIdle time without a read nor a write after which the entry expires, or `Duration.ZERO`
    public void set(K key, V value, Duration ttl, Duration maxIdle) {
        measure(true, () -> {
            Objects.requireNonNull(value, "value");
            invoke(key, new MapOperation.Set(encode(value), ttlMillis(ttl), idleMillis(maxIdle)));
            return null;
        });
    }

    /// Removes the mapping for this key and returns its previous value, or `null` if absent.
    ///
    /// @param key non-null key identifying the mapping
    /// @return the previous value, or `null` if the key was absent
    @Override
    public V remove(Object key) {
        return measure(true, () -> decode(invoke(key, new MapOperation.Remove()).value()));
    }

    /// The values of `keys` that are present, read on their primaries: one request per member holding
    /// some of them, instead of one per key. Each read is atomic on its own, not the whole call. A
    /// near cache is not consulted.
    ///
    /// @param keys non-null keys to read
    /// @return the present keys and their values
    public Map<K, V> getAll(Set<? extends K> keys) {
        return measure(false, () -> batch(keys, new MapOperation.Get()));
    }

    /// Removes `keys`, grouped by member like [#getAll]: one request per member instead of one per key.
    /// Each key is removed like [#remove(Object)], atomic on its own, not the whole call.
    ///
    /// @param keys non-null keys to remove
    /// @return the keys that were present and the values they had
    /// @throws UnknownOutcomeException when a member that received its part did not answer: it may have
    ///                                 removed them; the other members' parts ran
    public Map<K, V> removeAll(Set<? extends K> keys) {
        return measure(true, () -> batch(keys, new MapOperation.Remove()));
    }

    private Map<K, V> batch(Set<? extends K> keys, MapOperation operation) {
        Objects.requireNonNull(keys, "keys");
        if (keys.isEmpty()) {
            return Map.of();
        }
        List<byte[]> stored = new ArrayList<>(keys.size());
        for (K key : keys) {
            stored.add(StoredKeys.encode(serializer, Objects.requireNonNull(key, "key")));
        }
        Map<K, V> values = new LinkedHashMap<>();
        for (Maps.KeyResult r : maps.invokeAll(consistency, name, stored, operation)) {
            if (r.value() != null) {
                values.put(decodeKey(r.key()), decode(r.value()));
            }
        }
        return values;
    }

    /// Removes the key without reading its value, so whatever the value's type, even one whose class is
    /// missing in this JVM. A lost answer throws [UnknownOutcomeException], like [#remove(Object)].
    ///
    /// @param key non-null key identifying the mapping
    /// @return true if the key was present
    public boolean delete(Object key) {
        return measure(true, () -> invoke(key, new MapOperation.Remove()).value() != null);
    }

    /// Inserts the value only if the key is absent on its primary. Returns `null` on insertion or the
    /// existing value otherwise.
    ///
    /// ```java
    /// boolean inserted = orders.putIfAbsent("A-42", "pending") == null;
    /// ```
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @return the existing value, or `null` when this call inserted the mapping
    @Override
    public V putIfAbsent(K key, V value) {
        return measure(true, () -> {
            Objects.requireNonNull(value, "value");
            Maps.Result r = invoke(key, new MapOperation.PutIfAbsent(encode(value), MapOperation.DEFAULT_TTL));
            return r.flag() ? null : decode(r.value());
        });
    }

    /// Stores the value if the key is absent (or expired), expiring `ttl` after this write
    /// ([Duration#ZERO]: never). Returns the existing value, or `null` if it stored.
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @param ttl lifetime from this write, or `Duration.ZERO` to disable time-based expiry
    /// @return the existing value, or `null` when this call inserted the mapping
    public V putIfAbsent(K key, V value, Duration ttl) {
        return measure(true, () -> {
            Objects.requireNonNull(value, "value");
            Maps.Result r = invoke(key, new MapOperation.PutIfAbsent(encode(value), ttlMillis(ttl)));
            return r.flag() ? null : decode(r.value());
        });
    }

    /// Like [#putIfAbsent(Object, Object, Duration)], with a maximum idle time too. An existing entry keeps
    /// its value and both its deadlines, and a refused call does not renew them.
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @param ttl lifetime from this write, or `Duration.ZERO` to disable time-based expiry
    /// @param maxIdle time without a read nor a write after which the entry expires, or `Duration.ZERO`
    /// @return the existing value, or `null` when this call inserted the mapping
    public V putIfAbsent(K key, V value, Duration ttl, Duration maxIdle) {
        return measure(true, () -> {
            Objects.requireNonNull(value, "value");
            Maps.Result r =
                    invoke(key, new MapOperation.PutIfAbsent(encode(value), ttlMillis(ttl), idleMillis(maxIdle)));
            return r.flag() ? null : decode(r.value());
        });
    }

    /// Replaces the value if present; like every write without a time to live, takes the map's default.
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @return the previous value, or `null` when the key was absent
    @Override
    public V replace(K key, V value) {
        return measure(true, () -> {
            Objects.requireNonNull(value, "value");
            Maps.Result r = invoke(key, new MapOperation.Replace(encode(value)));
            return r.flag() ? decode(r.value()) : null;
        });
    }

    /// Replaces the value only if the current one {@linkplain Object#equals equals} `oldValue`, in one
    /// atomic step on the primary. The primary first compares the serialized bytes; when they differ, the
    /// current value is read on the primary (never from the near cache), compared with `equals` in this
    /// JVM, and replaced only if the entry still holds the exact bytes read. A value whose serialized form
    /// is not unique (a `HashSet` inside a `Serializable`, sets in another order) is thus compared as Java
    /// compares it, and `compute` and `merge`, built on this method, end.
    ///
    /// @param key non-null key identifying the mapping
    /// @param oldValue expected value required for replacement
    /// @param newValue non-null value to install when the current value matches
    /// @return whether the expected value matched and the update took effect
    /// @throws LegioException if the entry changed 100 times while it was compared; nothing is written
    @Override
    public boolean replace(K key, V oldValue, V newValue) {
        return measure(true, () -> compareAndSwap(key, oldValue, newValue, MapOperation.DEFAULT_TTL));
    }

    /**
     * {@link #replace(Object, Object, Object)}, the new value expiring {@code ttl} after this write
     * ({@link Duration#ZERO}: never, whatever the map's default time to live). Needs every member at
     * this version: a member of a previous version refuses an explicit time to live.
     *
     * @throws LegioException if the entry changed 100 times while it was compared; nothing is written
     */
    public boolean replace(K key, V oldValue, V newValue, Duration ttl) {
        return measure(true, () -> compareAndSwap(key, oldValue, newValue, ttlMillis(ttl)));
    }

    private boolean compareAndSwap(K key, V oldValue, V newValue, long ttl) {
        Objects.requireNonNull(oldValue, "oldValue");
        Objects.requireNonNull(newValue, "newValue");
        byte[] next = encode(newValue);
        Maps.Result tried = invoke(key, new MapOperation.ReplaceIf(encode(oldValue), next, ttl));
        for (int attempt = 0; attempt < TypeChecks.ATTEMPTS; attempt++) {
            if (tried.flag()) return true;
            // a refused swap gives the value it found
            if (!holds(tried.value(), oldValue)) return false;
            tried = invoke(key, new MapOperation.ReplaceIf(tried.value(), next, ttl));
        }
        if (tried.flag()) return true;
        throw contended();
    }

    /// Removes the key only if its value {@linkplain Object#equals equals} `value`, in one atomic step on
    /// the primary, compared like [#replace(Object, Object, Object)].
    ///
    /// @param key non-null key identifying the mapping
    /// @param value expected value required for removal
    /// @return whether the expected value matched and the update took effect
    /// @throws LegioException if the entry changed 100 times while it was compared; nothing is removed
    @Override
    public boolean remove(Object key, Object value) {
        return measure(true, () -> {
            if (key == null || value == null) {
                return false;
            }
            Maps.Result tried = invoke(key, new MapOperation.RemoveIf(encode(value)));
            for (int attempt = 0; attempt < TypeChecks.ATTEMPTS; attempt++) {
                if (tried.flag()) return true;
                // a refused removal gives the value it found
                if (!holds(tried.value(), value)) return false;
                tried = invoke(key, new MapOperation.RemoveIf(tried.value()));
            }
            if (tried.flag()) return true;
            throw contended();
        });
    }

    /** Whether the stored bytes read as a value equal to {@code expected}; false when absent or unreadable here. */
    private boolean holds(byte[] current, Object expected) {
        if (current == null) return false;
        try {
            return expected.equals(decode(current));
        } catch (RuntimeException unreadable) {
            return false; // its class is missing here, say: not provably equal
        }
    }

    /// Counts entries across partitions, capped at [Integer#MAX_VALUE]. Concurrent updates may change the
    /// count during the scan.
    ///
    /// @return the distributed entry count capped at `Integer.MAX_VALUE`
    @Override
    public int size() {
        return (int) Math.min(Integer.MAX_VALUE, maps.size(name));
    }

    /// Tests whether the distributed [#size()] is zero. This can contact other members.
    ///
    /// @return `true` when the distributed count is zero
    @Override
    public boolean isEmpty() {
        return size() == 0;
    }

    /// Removes every entry from the members' memory. With an external store ([MapConfig.Builder#store]),
    /// the store keeps its entries, writes still queued for it (write-behind) are stored, and a later miss
    /// loads the key again: clear empties the cache.
    @Override
    public void clear() {
        maps.clear(name);
    }

    /// Loads into the map every key its [io.fginc.legio.spi.MapLoader] lists
    /// ([io.fginc.legio.spi.MapLoader#loadAllKeys]), each on its primary, with
    /// [io.fginc.legio.spi.MapLoader#loadAll] per batch; keys the map already holds keep their value. Use it
    /// once after the cluster started, to warm the map up rather than load it miss by miss. The keys are
    /// listed in this JVM, which needs the store's configuration too.
    ///
    /// @return the number of keys the loader listed
    /// @throws LegioException when the map has no store here, or the store failed
    public long loadAll() {
        return maps.loadAll(name);
    }

    /// Loads `keys` from the map's [io.fginc.legio.spi.MapLoader], each on its primary, with
    /// [io.fginc.legio.spi.MapLoader#loadAll] per batch: those the map does not hold, or, with
    /// `replaceExisting`, all of them. A value written during the load, or still queued for the store
    /// (write-behind), is newer than the store and is kept. A key the store lacks keeps the value the map
    /// has, if any. A loaded value takes the map's time to live and is not written back. Replacing a value
    /// gives an `UPDATED` event; loading an absent key gives none, as `get` does.
    ///
    /// ```java
    /// // Prices changed directly in the database: read them again.
    /// prices.loadAll(Set.of("A-42", "A-43"), true);
    /// ```
    ///
    /// @param keys keys to load, any number
    /// @param replaceExisting whether to read again the keys the map holds
    /// @return how many of these keys the map holds in the end
    /// @throws LegioException when the map has no store, or the store failed; other keys may be loaded
    public long loadAll(Set<? extends K> keys, boolean replaceExisting) {
        return measure(true, () -> {
            List<byte[]> stored = new ArrayList<>(keys.size());
            for (K key : keys) {
                stored.add(StoredKeys.encode(serializer, Objects.requireNonNull(key, "key")));
            }
            return stored.isEmpty() ? 0 : maps.loadAll(name, stored, replaceExisting);
        });
    }

    /// Drops an entry from the members' memory without reading its value, and leaves the map's
    /// [io.fginc.legio.spi.MapStore] as it is: a write still queued for it (write-behind) is stored, and
    /// the next read gives the queued value or loads the key again. In a map without a store, the value is gone for
    /// good. Its disk journal, backups and near caches drop it too. Listeners get an `EVICTED` event.
    /// To remove the entry from the store as well, use [#remove(Object)] or [#delete(Object)].
    ///
    /// @param key non-null key identifying the mapping
    /// @return `true` if the map held the entry
    /// @throws UnknownOutcomeException when the answer was lost; calling again is safe
    public boolean evict(K key) {
        return measure(true, () -> invoke(key, new MapOperation.Evict()).flag());
    }

    /// Like [#evict(Object)] for every entry, on their primaries, with one `EVICTED` event each, where
    /// [#clear()] gives none. An entry written meanwhile may stay. Like `clear`, ignores
    /// [#withConsistency(Consistency)].
    ///
    /// @throws LegioException when part of the map did not answer; the other entries may be evicted
    ///                        already, and calling again is safe
    public void evictAll() {
        maps.evictAll(name);
    }

    /// Stores a value in the map only: its [io.fginc.legio.spi.MapStore] is neither read nor written.
    /// Everything else is as with [#set(Object, Object)]: backups, disk journal, events, the map's time to live. A
    /// write of the key still queued (write-behind) is stored all the same. Once the entry is evicted or
    /// expired, a read gives the store's value again. The next ordinary write, an entry processor included,
    /// is stored as usual; [#setTtl(Object, Duration)] keeps the value out of the store.
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to keep in memory
    /// @throws UnknownOutcomeException when the answer was lost: the value may be there
    public void putTransient(K key, V value) {
        putTransient(key, value, MapOperation.DEFAULT_TTL);
    }

    /// [#putTransient(Object, Object)] with a time to live ([Duration#ZERO]: never expires).
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to keep in memory
    /// @param ttl lifetime from this write, or `Duration.ZERO` to disable time-based expiry
    public void putTransient(K key, V value, Duration ttl) {
        putTransient(key, value, ttlMillis(ttl));
    }

    private void putTransient(K key, V value, long ttl) {
        measure(true, () -> {
            Objects.requireNonNull(value, "value");
            return invoke(key, new MapOperation.Transient(new MapOperation.Set(encode(value), ttl)));
        });
    }

    /// [#putTransient(Object, Object)], only over a `type` or nothing, checked in memory without
    /// reading the store. Atomic and bounded like [#putChecked(Object, Object, Class)], with the same
    /// exceptions.
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to keep in memory
    /// @param type expected runtime class of the value in memory
    public void putTransientChecked(K key, V value, Class<V> type) {
        measure(true, () -> checkedTransient(key, value, type, MapOperation.DEFAULT_TTL));
    }

    /// [#putTransientChecked(Object, Object, Class)] with a time to live ([Duration#ZERO]: never expires).
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to keep in memory
    /// @param type expected runtime class of the value in memory
    /// @param ttl lifetime from this write, or `Duration.ZERO` to disable time-based expiry
    public void putTransientChecked(K key, V value, Class<V> type, Duration ttl) {
        measure(true, () -> checkedTransient(key, value, type, ttlMillis(ttl)));
    }

    private Void checkedTransient(K key, V value, Class<V> type, long ttl) {
        Objects.requireNonNull(key, "key");
        byte[] next = encode(TypeChecks.value(value, type));
        for (int attempt = 0; attempt < TypeChecks.ATTEMPTS; attempt++) {
            Maps.Result result = invoke(key, new MapOperation.Transient(new MapOperation.PutIfAbsent(next, ttl)));
            if (result.flag()) return null;
            byte[] current = result.value();
            TypeChecks.stored(serializer, current, type);
            var swap = new MapOperation.Transient(new MapOperation.ReplaceIf(current, next, ttl));
            if (invoke(key, swap).flag()) return null;
        }
        throw contended();
    }

    /// Writes to the map's [io.fginc.legio.spi.MapStore] what is still queued for it, without waiting for
    /// the write delay (write-behind). When this returns, the store has accepted every write of the map
    /// that any member or client saw succeed before the call, or a later value of its key. A write made
    /// during the call may still be queued. Returns at once when nothing is ever queued: no store, or
    /// one written to with each change.
    ///
    /// ```java
    /// orders.flush();              // the database now has every order confirmed before this line
    /// nightlyReport.run(database);
    /// ```
    ///
    /// Lasts as long as the store takes. Several members may write at once, each one for the partitions it
    /// is primary for. If a primary changes meanwhile, the next one, which holds the same queue, goes on. The
    /// store may then get a write twice, and a call that the former primary had under way may end last: the
    /// store holds an older value of its keys until the next primary has written them again.
    ///
    /// The store must put a limit to the time of its own calls: for the partitions of the member that calls
    /// `flush`, they run on the calling thread, which waits until they return.
    ///
    /// @throws LegioException when the store refused a write, or when some partitions could not confirm theirs
    ///                        within `operationTimeout` without progress. Part of the writes may be stored;
    ///                        the others stay queued and are tried again as usual
    public void flush() {
        maps.flush(name);
    }

    /// Calls `listener` for every change of the map: additions, updates, removals, expiries
    /// and evictions, wherever they happen. Returns once every data member registered it; changes
    /// made after that are delivered.
    ///
    /// Each primary numbers the events of its partitions and sends them to this member until
    /// acknowledged: in order per key, at least once, duplicates dropped here. When a primary fails
    /// before sending an event, or the partition changes primary and the new one cannot show that
    /// nothing was missed, the listener's [EntryListener#onLost] is called: an event is never
    /// lost silently. An entry written but lost by a failing primary (not replicated) may still have
    /// been notified.
    ///
    /// On an encrypted map, the values travel sealed and are opened in this JVM, with its keys.
    ///
    /// @param listener callback receiving changes to this map
    /// @param includeValue send the old and new values with each event (more traffic)
    /// @return a registration to close when notifications are no longer needed
    /// @throws LegioException when a data member did not register the listener within `operationTimeout`
    public ListenerRegistration addEntryListener(EntryListener<K, V> listener, boolean includeValue) {
        return listen(listener, sink -> maps.subscribe(name, false, includeValue, sink));
    }

    /// As [#addEntryListener(EntryListener, boolean)] for the changes of one key, present in the map or
    /// not: created, removed and created again, it keeps its listener. The key's primary filters: the
    /// changes of other keys are not sent to this member.
    ///
    /// ```java
    /// try (ListenerRegistration r = orders.addEntryListener("order-7", e -> show(e.newValue()), true)) { ... }
    /// ```
    ///
    /// @param key non-null key whose changes are wanted
    /// @param listener callback receiving the changes; a loss it reports is one of this key's events
    /// @param includeValue send the old and new values with each event (more traffic)
    /// @return a registration to close when notifications are no longer needed
    /// @throws LegioException when a data member did not register the listener within `operationTimeout`
    public ListenerRegistration addEntryListener(K key, EntryListener<K, V> listener, boolean includeValue) {
        Maps.EventFilter filter =
                new Maps.EventFilter.Key(StoredKeys.encode(serializer, Objects.requireNonNull(key, "key")));
        return listen(listener, sink -> maps.subscribe(name, filter, includeValue, sink));
    }

    /// As [#addEntryListener(EntryListener, boolean)] for the entries that match `predicate`, seen as a map
    /// of their own. Each primary tests the value before and after the change and sends only what concerns
    /// that map: an entry that starts to match is `ADDED`, one that matched and still does is `UPDATED`, one
    /// that no longer matches is `REMOVED` (the value that does not match is not sent); a removal, an expiry
    /// or an eviction comes when the old value matched.
    ///
    /// ```java
    /// orders.addEntryListener((id, o) -> o.amount() > 1000, e -> alert(e), true);
    /// ```
    ///
    /// The predicate travels as for a query ([EntryPredicate]) and runs on the primary while it makes the
    /// change: keep it fast, and a pure function of the entry. When it throws, the change is made and
    /// reported to the listener as one event lost.
    ///
    /// @param predicate condition tested by the members on the old and new values
    /// @param listener callback receiving the changes; a loss it reports is one of matching entries, or of
    ///     changes the predicate could not be tested on
    /// @param includeValue send the matching values with each event (more traffic)
    /// @return a registration to close when notifications are no longer needed
    /// @throws LegioException when a data member did not register the listener within `operationTimeout`, or
    ///     cannot run the predicate (its classes are missing there), or the map is encrypted
    public ListenerRegistration addEntryListener(
            EntryPredicate<? super K, ? super V> predicate, EntryListener<K, V> listener, boolean includeValue) {
        Maps.EventFilter filter =
                new Maps.EventFilter.Matching(TaskCodec.encode(Objects.requireNonNull(predicate, "predicate")));
        return listen(listener, sink -> maps.subscribe(name, filter, includeValue, sink));
    }

    /// Calls `listener` for the changes of the keys this member is primary for, when it makes them: no
    /// network, no numbering. A partition that moves to another member takes its events with it. On a lite
    /// member, never called.
    ///
    /// @param listener callback receiving changes to this map
    /// @param includeValue whether to include entry values in the delivered events
    /// @return a registration for events on partitions owned by this member
    public ListenerRegistration addLocalEntryListener(EntryListener<K, V> listener, boolean includeValue) {
        return listen(listener, sink -> maps.subscribe(name, true, includeValue, sink));
    }

    private ListenerRegistration listen(
            EntryListener<K, V> listener, Function<Maps.EventSink, Maps.Subscription> subscribe) {
        Objects.requireNonNull(listener, "listener");
        Maps.Subscription subscription = subscribe.apply(new Maps.EventSink() {
            @Override
            public void event(Maps.Event event) {
                EntryEvent<K, V> decoded;
                try {
                    decoded = new EntryEvent<>(
                            EntryEvent.Type.valueOf(event.type().name()),
                            name,
                            decodeKey(event.key()),
                            decode(event.oldValue()),
                            decode(event.newValue()));
                } catch (RuntimeException unreadable) {
                    // the listener misses it: said as any other loss, then logged with its cause
                    listener.onLost(new EventsLost(name, maps.partitionOf(name, event.key()), 1));
                    throw unreadable;
                }
                listener.onEvent(decoded);
            }

            @Override
            public void lost(int partition, long count) {
                listener.onLost(new EventsLost(name, partition, count));
            }
        });
        return subscription::close;
    }

    /// Gives `follower` the entries that match `predicate`, then every change of them, without a gap in
    /// between: the state of each partition, then its changes, in one ordered stream from its primary. The
    /// primaries test the predicate: other entries are not sent.
    ///
    /// ```java
    /// Registration late = orders.follow((id, o) -> o.late(), follower);
    /// ```
    ///
    /// The predicate travels and runs as for [#addEntryListener(EntryPredicate, EntryListener, boolean)]. An
    /// entry it throws on is left out ([MapFollower#onUnreadable]). A lost event, a new primary, a cleared map
    /// or a cut make the partition stale, then load it again; see [MapFollower].
    ///
    /// @param predicate serializable condition tested by the members, a pure and fast function of the entry
    /// @param follower receives the entries, on another thread than the caller's
    /// @return a registration to close when the entries are no longer needed
    /// @throws LegioException when a data member did not register the follower within `operationTimeout`, or
    ///     cannot run the predicate (its classes are missing there), or the map is encrypted
    public Registration follow(EntryPredicate<? super K, ? super V> predicate, MapFollower<K, V> follower) {
        return follow(predicate, follower, false);
    }

    /** {@link #follow} for text: an entry that is not text is left out. */
    Registration followText(EntryPredicate<? super K, ? super V> predicate, MapFollower<K, V> follower) {
        return follow(predicate, follower, true);
    }

    private Registration follow(
            EntryPredicate<? super K, ? super V> predicate, MapFollower<K, V> follower, boolean text) {
        Objects.requireNonNull(follower, "follower");
        Maps.EventFilter.Matching filter =
                new Maps.EventFilter.Matching(TaskCodec.encode(Objects.requireNonNull(predicate, "predicate")));
        return maps.follow(name, filter, new DecodingFollower<>(serializer, follower, text))::close;
    }

    /// Runs `processor` on the entry of `key`, on its primary, atomically: no other write of the key comes
    /// in between. The processor sees the current value (`null` when absent), may set or remove it, and
    /// its result comes back here. One round trip; the backups get the new value as after a `put`, with
    /// this handle's consistency level.
    ///
    /// @param <R> type of the computed result
    /// @param key non-null key identifying the mapping
    /// @param processor serializable operation executed on each target key's primary
    /// @return the result returned by the processor
    /// @throws RuntimeException the exception the processor threw (a checked one wrapped in a
    ///                          [LegioException]); nothing was written
    /// @throws LegioException   when the map is encrypted, when the processor's classes are missing
    ///                          on the primary, or when no primary answered
    public <R> R executeOnKey(K key, EntryProcessor<K, V, R> processor) {
        Maps.Result r = invoke(key, new MapOperation.Process(encodeProcessor(processor)));
        if (!r.flag()) {
            throw processorFailure(r.value());
        }
        return decode(r.value());
    }

    /// Runs `processor` on each of `keys`, present or not, each one atomically on its
    /// primary as [#executeOnKey] does. One request per member that is primary for some of the
    /// keys, not one per key. Keys whose processor returned `null` are left out of the result.
    ///
    /// The keys are independent: when the processor throws on some, the others still ran and
    /// kept their changes; this method then throws a [LegioException] caused by the first
    /// failure, the others suppressed.
    ///
    /// Each key runs at most once. A member answers its part in at most a quarter of
    /// `callTimeout` and the rest is sent again from where it stopped, so a large batch does
    /// not time out.
    ///
    /// @param <R> type of the computed result
    /// @param keys keys to process, grouped by the members that own them
    /// @param processor serializable operation executed on each target key's primary
    /// @return processor results indexed by the requested keys
    /// @throws UnknownOutcomeException when a member that received its part did not answer: it may
    ///                                 have run it; the other members' parts ran
    public <R> Map<K, R> executeOnKeys(Set<? extends K> keys, EntryProcessor<K, V, R> processor) {
        Objects.requireNonNull(keys, "keys");
        byte[] code = encodeProcessor(processor);
        List<byte[]> stored = new java.util.ArrayList<>(keys.size());
        for (K key : keys) {
            stored.add(StoredKeys.encode(serializer, key));
        }
        return results(maps.invokeAll(consistency, name, stored, new MapOperation.Process(code)));
    }

    /// Runs `processor` on every entry of the map, each one atomically on its primary. Each partition is
    /// run on its primary of the moment, once; an entry removed before its turn is skipped, an entry added
    /// during the run may or may not be processed. Results and failures as [#executeOnKeys].
    ///
    /// @param <R> type of the computed result
    /// @param processor serializable operation executed on each target key's primary
    /// @return processor results indexed by processed key
    public <R> Map<K, R> executeOnEntries(EntryProcessor<K, V, R> processor) {
        byte[] code = encodeProcessor(processor);
        return results(maps.invokeOnEntries(consistency, name, new MapOperation.Process(code)));
    }

    /// Runs `processor` on each entry matching `predicate`, atomically on its primary: only those, and no key
    /// comes here to find them. Conditions of `io.fginc.legio.query.Predicates` use the indexes of the map.
    ///
    /// ```java
    /// orders.executeOnEntries(entry -> {
    ///     entry.setValue(entry.value().closed());
    ///     return null;                              // nothing to send back
    /// }, Predicates.equal("status", "paid"));
    /// ```
    ///
    /// The predicate is tested again under the lock of the partition, right before the processor, on the value
    /// the processor sees. Each entry present during the whole run is handled once, and an entry that starts to
    /// match during the run may or may not be. Atomic per entry, not as a whole.
    ///
    /// Each processor runs at most once. The results are held here, all of them: return `null` when there is
    /// nothing to know, such entries are left out of the result.
    ///
    /// @param <R> type of the computed result
    /// @param processor serializable operation executed on each matching entry's primary
    /// @param predicate serializable test applied to keys and values on their primaries, under the partition lock
    ///     too: a pure and fast function of the entry
    /// @return processor results indexed by processed key
    /// @throws UnknownOutcomeException when the run stopped after it changed, or may have changed, some entries: a
    ///                                 member did not answer, or refused to go on. Nothing is sent again
    /// @throws LegioException          when the processor or the predicate threw on some entries, left unchanged,
    ///                                 the others having run (first cause, the next ones suppressed); or when
    ///                                 nothing was changed, for an encrypted map for example
    public <R> Map<K, R> executeOnEntries(
            EntryProcessor<K, V, R> processor, EntryPredicate<? super K, ? super V> predicate) {
        byte[] code = encodeProcessor(processor);
        Maps.Matched done = onMatches(predicate, false, new MapOperation.Process(code));
        Map<K, R> results = new LinkedHashMap<>();
        for (Maps.KeyResult r : done.results()) {
            results.put(decodeKey(r.key()), decode(r.value()));
        }
        return results;
    }

    /// Removes the entries matching `predicate`, each one atomically on its primary, without bringing any key
    /// here. Conditions of `io.fginc.legio.query.Predicates` use the indexes of the map.
    ///
    /// ```java
    /// long removed = sessions.removeAll((id, s) -> s.closed());
    /// ```
    ///
    /// An entry is removed only if it still matches under the lock of its partition. Listeners, external store
    /// and statistics see each removal as after [#delete]. What only the external store holds is not visited.
    /// Which entries are handled, and the failures: as [#executeOnEntries(EntryProcessor, EntryPredicate)].
    /// After an [UnknownOutcomeException], calling again is safe: it removes what matches then.
    ///
    /// @param predicate serializable test applied to keys and values on their primaries, under the partition lock
    ///     too: a pure and fast function of the entry
    /// @return the number of entries removed
    public long removeAll(EntryPredicate<? super K, ? super V> predicate) {
        return measure(true, () -> onMatches(predicate, false, new MapOperation.Delete()))
                .ran();
    }

    /** {@link #removeAll(EntryPredicate)} for text: a matching entry that is not text stays, and fails the call. */
    long removeText(EntryPredicate<? super K, ? super V> predicate) {
        return measure(true, () -> onMatches(predicate, true, new MapOperation.Delete()))
                .ran();
    }

    /** Same for a processor; returns the number of entries it ran on. */
    long executeOnText(EntryProcessor<K, V, ?> processor, EntryPredicate<? super K, ? super V> predicate) {
        return onMatches(predicate, true, new MapOperation.Process(encodeProcessor(processor)))
                .ran();
    }

    private Maps.Matched onMatches(EntryPredicate<?, ?> predicate, boolean text, MapOperation operation) {
        Objects.requireNonNull(predicate, "predicate");
        byte[] selection = TaskCodec.encode(new JavaSelections.Request(predicate, text));
        Maps.Matched done = maps.invokeOnMatches(consistency, name, selection, operation);
        if (done.failed() == 0) return done;
        List<RuntimeException> failures = done.errors().stream()
                .map(error -> remoteFailure(error, "predicate or processor", "No runtime"))
                .toList();
        String message = "The predicate or the processor failed on " + done.failed() + " entries of " + name
                + ", left unchanged; " + done.ran() + " others ran";
        RuntimeException failed;
        if (text && failures.stream().allMatch(ClassCastException.class::isInstance)) {
            failed = new ClassCastException(message);
            failed.initCause(failures.getFirst());
        } else {
            failed = new LegioException(message, failures.getFirst());
        }
        failures.stream().skip(1).forEach(failed::addSuppressed);
        throw failed;
    }

    /// The values of the entries matching `predicate`, found by each member among the entries it is
    /// primary for. A snapshot, in no particular order; see "Queries" above.
    ///
    /// @param predicate serializable test applied to keys and values on their primaries
    /// @return values of matching entries, with duplicates retained
    /// @throws RuntimeException the exception the predicate threw on a member (a checked one wrapped
    ///                          in a [LegioException])
    /// @throws LegioException   when the map is encrypted, when the query's classes are missing on a
    ///                          member, or when a partition found no primary within `operationTimeout`
    public Collection<V> values(EntryPredicate<? super K, ? super V> predicate) {
        return queries().values(predicate);
    }

    /// The keys of the entries matching `predicate`; like [#values(EntryPredicate)].
    ///
    /// @param predicate serializable test applied to keys and values on their primaries
    /// @return keys of matching entries
    public Set<K> keySet(EntryPredicate<? super K, ? super V> predicate) {
        return queries().keySet(predicate);
    }

    /// The entries matching `predicate`, immutable; like [#values(EntryPredicate)].
    ///
    /// @param predicate serializable test applied to keys and values on their primaries
    /// @return an immutable set of matching entries
    public Set<Map.Entry<K, V>> entrySet(EntryPredicate<? super K, ? super V> predicate) {
        return queries().entrySet(predicate);
    }

    /// `projection` of every entry; like [#project(Projection, EntryPredicate)].
    ///
    /// @param <R> type of the computed result
    /// @param projection serializable function extracting the part of each entry to transfer
    /// @return the projected values collected on this member
    public <R> List<R> project(Projection<? super K, ? super V, ? extends R> projection) {
        return queries().project(projection);
    }

    /// `projection` of each entry matching `predicate`, computed on the member that is primary for the
    /// entry: only the projected values travel. In no particular order; see "Queries" above. Failures as
    /// [#values(EntryPredicate)].
    ///
    /// @param <R> type of the computed result
    /// @param projection serializable function extracting the part of each entry to transfer
    /// @param predicate serializable test applied to keys and values on their primaries
    /// @return the projected values collected on this member
    public <R> List<R> project(
            Projection<? super K, ? super V, ? extends R> projection, EntryPredicate<? super K, ? super V> predicate) {
        return queries().project(projection, predicate);
    }

    /// `aggregator` over every entry; like [#aggregate(Aggregator, EntryPredicate)].
    ///
    /// @param <R> type of the computed result
    /// @param aggregator operation used to combine partial results across members
    /// @return the final merged result
    public <R> R aggregate(Aggregator<? super K, ? super V, ?, R> aggregator) {
        return queries().aggregate(aggregator);
    }

    /// `aggregator` over the entries matching `predicate`: each member accumulates each partition it is
    /// primary for, this JVM combines one accumulation per partition and finishes. See "Queries" above;
    /// failures as [#values(EntryPredicate)].
    ///
    /// @param <R> type of the computed result
    /// @param aggregator operation used to combine partial results across members
    /// @param predicate serializable test applied to keys and values on their primaries
    /// @return the final merged result
    public <R> R aggregate(
            Aggregator<? super K, ? super V, ?, R> aggregator, EntryPredicate<? super K, ? super V> predicate) {
        return queries().aggregate(aggregator, predicate);
    }

    private MapQueries.Client<K, V> queries() {
        return QuerySupport.require().client(serializer, this::sendQuery);
    }

    private List<byte[]> sendQuery(java.io.Serializable request) {
        Maps.QueryResult result = maps.query(name, TaskCodec.encode(request));
        if (result.error() != null) {
            throw remoteFailure(
                    result.error().length == 0 ? null : result.error(),
                    "query",
                    "Install legio-query on all data members");
        }
        return result.items();
    }

    private static byte[] encodeProcessor(EntryProcessor<?, ?, ?> processor) {
        return TaskCodec.encode(Objects.requireNonNull(processor, "processor"));
    }

    private <R> Map<K, R> results(List<Maps.KeyResult> results) {
        Map<K, R> values = new LinkedHashMap<>();
        List<RuntimeException> failures = new java.util.ArrayList<>();
        for (Maps.KeyResult r : results) {
            if (!r.flag()) {
                failures.add(processorFailure(r.value()));
            } else if (r.value() != null) {
                values.put(decodeKey(r.key()), decode(r.value()));
            }
        }
        if (!failures.isEmpty()) {
            LegioException failed = new LegioException(
                    "The entry processor failed on " + failures.size() + " of " + results.size() + " entries of "
                            + name,
                    failures.getFirst());
            failures.stream().skip(1).limit(MAX_SUPPRESSED).forEach(failed::addSuppressed);
            throw failed;
        }
        return values;
    }

    /** Failures kept as suppressed exceptions, beyond the first one. */
    private static final int MAX_SUPPRESSED = 10;

    /** The exception a processor threw on the primary, as sent back. */
    private RuntimeException processorFailure(byte[] error) {
        return remoteFailure(error, "entry processor", "The primary has no entry processor runtime");
    }

    /** The exception user code threw on a member, as sent back; {@code null}: the member had no runtime. */
    private RuntimeException remoteFailure(byte[] error, String what, String noRuntime) {
        if (error == null) {
            return new LegioException(noRuntime);
        }
        Object decoded;
        try {
            decoded = TaskCodec.decode(error, filter);
        } catch (Exception | LinkageError e) {
            return new LegioException("The " + what + " failed with an exception unknown here", e);
        }
        return decoded instanceof RuntimeException runtime
                ? runtime
                : new LegioException("The " + what + " failed: " + decoded, (Throwable) decoded);
    }

    /// This member's figures for the map: entries it holds, operations it executed as primary.
    ///
    /// @return map statistics observed on this member
    public MapStats localStats() {
        return maps.localStats(name);
    }

    /// This JVM's near cache figures for the map: hits, misses, invalidations; all zero when the map has
    /// no near cache ([MapConfig.Builder#nearCache]). No network call.
    ///
    /// @return local read cache statistics for this map
    public NearCacheStats nearCacheStats() {
        return maps.nearCacheStats(name);
    }

    /// The map's figures summed over every data member: one call to each.
    ///
    /// @return statistics collected for this map across members
    public MapStats stats() {
        return maps.stats(name);
    }

    /**
     * Entries the iterators of {@link #entrySet()} read in their first page; each next page is four
     * times larger, up to {@link #MAX_PAGE}: a loop that stops early reads little, a full pass makes
     * few round trips.
     */
    static final int FIRST_ITERATION_PAGE = 100;

    /** Largest page {@link #page} and {@link #describePage} give. */
    public static final int MAX_PAGE = 10_000;

    /// Sets every entry of `entries`, grouped by partition and by member: one request per member and per
    /// send of about 1 MiB of keys and values, instead of one per key. Each key is written like [#set]:
    /// atomic on its own, not the whole call; no previous value is read. A lost answer triggers a retry
    /// without a level ([#withConsistency]). Every copy of a partition remembers which keys the batch
    /// already wrote, even after a later update or removal, and even once a backup took over. If no copy
    /// can tell any more, or with a level on any lost answer, the call throws [UnknownOutcomeException]:
    /// part of the entries may be set.
    ///
    /// @param entries mappings to write, grouped by destination member
    @Override
    public void putAll(Map<? extends K, ? extends V> entries) {
        measure(true, () -> {
            List<Maps.KeyValue> encoded = encodeAll(entries);
            if (!encoded.isEmpty()) {
                maps.setAll(consistency, name, encoded);
            }
            return null;
        });
    }

    private List<Maps.KeyValue> encodeAll(Map<? extends K, ? extends V> entries) {
        List<Maps.KeyValue> encoded = new ArrayList<>(entries.size());
        entries.forEach((k, v) -> encoded.add(new Maps.KeyValue(
                StoredKeys.encode(serializer, Objects.requireNonNull(k, "key")),
                encode(Objects.requireNonNull(v, "value")))));
        return encoded;
    }

    /// [#get] without waiting. The operation goes out at once and holds no thread while the members
    /// work; it returns what the synchronous call returns and its future fails with what that call
    /// throws. An invalid argument, or one that cannot be serialized, throws here.
    ///
    /// The application's callbacks never run on a thread of the network: they may wait. At most
    /// [io.fginc.legio.api.LegioMap#MAX_ASYNC] operations are in progress on a member, over all its maps
    /// and handles: beyond, the future fails at once with a
    /// [java.util.concurrent.RejectedExecutionException] and nothing is sent. The timeouts are those of
    /// the synchronous calls. Cancelling prevents only an operation that has not started: one already
    /// sent goes on and keeps its place until it ends.
    ///
    /// Operations in progress at the same time have no order between them, even on the same key: chain
    /// the second one to the future of the first.
    ///
    /// @param key non-null key to look up
    /// @return the decoded value, or `null` if absent
    public CompletableFuture<V> getAsync(K key) {
        byte[] stored = encodeKey(key);
        return async(
                "Get", false, () -> invokeAsync(stored, new MapOperation.Get()).thenApply(r -> decode(r.value())));
    }

    /// [#put(Object, Object)] without waiting, like [#getAsync].
    ///
    /// @param key non-null key to update
    /// @param value non-null value to store
    /// @return the previous value, or `null` if the key was absent
    public CompletableFuture<V> putAsync(K key, V value) {
        byte[] stored = encodeKey(key);
        var put = new MapOperation.Put(encode(Objects.requireNonNull(value, "value")), MapOperation.DEFAULT_TTL);
        return async("Put", true, () -> invokeAsync(stored, put).thenApply(r -> decode(r.value())));
    }

    /// [#set(Object, Object)] without waiting, like [#getAsync].
    ///
    /// @param key non-null key identifying the mapping
    /// @param value non-null value to store
    /// @return a future that completes once the value is stored
    public CompletableFuture<Void> setAsync(K key, V value) {
        byte[] stored = encodeKey(key);
        var set = new MapOperation.Set(encode(Objects.requireNonNull(value, "value")), MapOperation.DEFAULT_TTL);
        return async("Set", true, () -> invokeAsync(stored, set).thenApply(r -> null));
    }

    /// [#remove(Object)] without waiting, like [#getAsync].
    ///
    /// @param key non-null key identifying the mapping
    /// @return the previous value, or `null` if the key was absent
    public CompletableFuture<V> removeAsync(K key) {
        byte[] stored = encodeKey(key);
        return async(
                "Remove",
                true,
                () -> invokeAsync(stored, new MapOperation.Remove()).thenApply(r -> decode(r.value())));
    }

    /// [#delete(Object)] without waiting, like [#getAsync].
    ///
    /// @param key non-null key identifying the mapping
    /// @return true if the key was present
    public CompletableFuture<Boolean> deleteAsync(K key) {
        byte[] stored = encodeKey(key);
        return async(
                "Remove",
                true,
                () -> invokeAsync(stored, new MapOperation.Remove()).thenApply(r -> r.value() != null));
    }

    /// [#putAll(Map)] without waiting, like [#getAsync]: one operation in progress, whatever its size. When
    /// the future fails, part of the entries may be set.
    ///
    /// @param entries mappings to write, grouped by destination member
    /// @return a future that completes once every entry is stored
    public CompletableFuture<Void> putAllAsync(Map<? extends K, ? extends V> entries) {
        List<Maps.KeyValue> encoded = encodeAll(entries);
        return async("PutAll", true, () -> maps.setAllAsync(consistency, name, encoded));
    }

    CompletableFuture<V> getCheckedAsync(K key, Class<V> type) {
        byte[] stored = encodeKey(key);
        return async(
                "Get",
                false,
                () -> invokeAsync(stored, new MapOperation.Get())
                        .thenApply(r -> r.value() == null ? null : TypeChecks.stored(serializer, r.value(), type)));
    }

    CompletableFuture<V> putCheckedAsync(K key, V value, Class<V> type) {
        byte[] stored = encodeKey(key);
        byte[] next = encode(TypeChecks.value(value, type));
        return async("Put", true, () -> checkedPutAsync(stored, next, type, 1));
    }

    CompletableFuture<V> removeCheckedAsync(K key, Class<V> type) {
        byte[] stored = encodeKey(key);
        return async("Remove", true, () -> checkedRemoveAsync(stored, type, 1));
    }

    CompletableFuture<Void> setCheckedAsync(K key, V value, Class<V> type) {
        byte[] stored = encodeKey(key);
        byte[] next = encode(TypeChecks.value(value, type));
        return async("Set", true, () -> checkedPutAsync(stored, next, type, 1).thenApply(previous -> null));
    }

    CompletableFuture<Boolean> deleteCheckedAsync(K key, Class<V> type) {
        byte[] stored = encodeKey(key);
        return async("Remove", true, () -> checkedRemoveAsync(stored, type, 1).thenApply(previous -> previous != null));
    }

    /** One entry after the other, up to the first that fails; each one is measured as a write. */
    CompletableFuture<Void> putAllCheckedAsync(Map<K, V> entries, Class<V> type) {
        entries.values().forEach(value -> TypeChecks.value(value, type));
        List<Maps.KeyValue> encoded = encodeAll(entries);
        boolean http = MapTraffic.http();
        return async.submit("PutAll", () -> {
            CompletableFuture<V> last = CompletableFuture.completedFuture(null);
            for (Maps.KeyValue entry : encoded) {
                last = last.thenCompose(previous ->
                        measureAsync(http, true, () -> checkedPutAsync(entry.key(), entry.value(), type, 1)));
            }
            return last.thenApply(previous -> null);
        });
    }

    private CompletableFuture<V> checkedPutAsync(byte[] key, byte[] next, Class<V> type, int attempt) {
        if (attempt > TypeChecks.ATTEMPTS) throw contended();
        var insert = new MapOperation.PutIfAbsent(next, MapOperation.DEFAULT_TTL);
        return invokeAsync(key, insert).thenCompose(result -> {
            if (result.flag()) return CompletableFuture.completedFuture(null);
            byte[] current = result.value();
            V previous = TypeChecks.stored(serializer, current, type);
            return invokeAsync(key, new MapOperation.ReplaceIf(current, next))
                    .thenCompose(replaced -> replaced.flag()
                            ? CompletableFuture.completedFuture(previous)
                            : checkedPutAsync(key, next, type, attempt + 1));
        });
    }

    private CompletableFuture<V> checkedRemoveAsync(byte[] key, Class<V> type, int attempt) {
        if (attempt > TypeChecks.ATTEMPTS) throw contended();
        return maps.readPrimaryAsync(consistency, name, key).thenCompose(read -> {
            byte[] current = read.value();
            if (current == null) return CompletableFuture.completedFuture(null);
            V previous = TypeChecks.stored(serializer, current, type);
            return invokeAsync(key, new MapOperation.RemoveIf(current))
                    .thenCompose(removed -> removed.flag()
                            ? CompletableFuture.completedFuture(previous)
                            : checkedRemoveAsync(key, type, attempt + 1));
        });
    }

    private CompletableFuture<Maps.Result> invokeAsync(byte[] key, MapOperation operation) {
        return maps.invokeAsync(consistency, name, key, operation);
    }

    private <T> CompletableFuture<T> async(String operation, boolean write, Supplier<CompletableFuture<T>> call) {
        boolean http = MapTraffic.http();
        return async.submit(operation, () -> measureAsync(http, write, call));
    }

    private <T> CompletableFuture<T> measureAsync(boolean http, boolean write, Supplier<CompletableFuture<T>> call) {
        if (meter == null) return call.get();
        long start = System.nanoTime();
        return AsyncCalls.attempt(call)
                .whenComplete(
                        (result, failure) -> meter.record(http, write, System.nanoTime() - start, failure != null));
    }

    private byte[] encodeKey(Object key) {
        return StoredKeys.encode(serializer, Objects.requireNonNull(key, "key"));
    }

    /// A view read page by page from the members as it is iterated ([#page]); removing through its
    /// iterator removes from the cluster. `size()` is [#size()].
    ///
    /// @return a live view whose iterator fetches entries page by page
    @Override
    public Set<Map.Entry<K, V>> entrySet() {
        return new AbstractSet<>() {
            @Override
            public int size() {
                return LegioMap.this.size();
            }

            @Override
            public boolean isEmpty() {
                return LegioMap.this.isEmpty();
            }

            @Override
            public Iterator<Map.Entry<K, V>> iterator() {
                return new Iterator<>() {
                    private Iterator<Maps.KeyValue> page = Collections.emptyIterator();
                    private Maps.Cursor next = Maps.Cursor.START;
                    private int pageSize = FIRST_ITERATION_PAGE;
                    private K last;
                    private boolean removable;

                    @Override
                    public boolean hasNext() {
                        while (!page.hasNext() && next != null) {
                            Maps.EntryPage read = maps.page(name, next, pageSize);
                            pageSize = Math.min(MAX_PAGE, pageSize * 4);
                            page = read.entries().iterator();
                            next = read.next();
                        }
                        return page.hasNext();
                    }

                    @Override
                    public Map.Entry<K, V> next() {
                        if (!hasNext()) {
                            throw new java.util.NoSuchElementException();
                        }
                        Maps.KeyValue kv = page.next();
                        last = decodeKey(kv.key());
                        removable = true;
                        return new SimpleImmutableEntry<>(last, decode(kv.value()));
                    }

                    @Override
                    public void remove() {
                        if (!removable) {
                            throw new IllegalStateException();
                        }
                        LegioMap.this.remove(last);
                        removable = false;
                    }
                };
            }
        };
    }

    /// Up to `limit` entries from `cursor` (`null`: from the start), read on the primaries of the moment:
    /// entries in partition order, then in the order of their stored key bytes, not in the order of the
    /// keys. Pass [MapPage#next()] to read on. Only the page is held in this JVM, and each member sends at
    /// most `limit` entries, so a whole map can be read without its size in memory. Like the iterators of
    /// [#entrySet()], an entry present from the first page to the last is returned exactly once. A page
    /// may hold fewer than `limit` entries and still have a next one: it stops before a partition that
    /// cannot be read yet (its primary moved, or lacks entries it could not store); only a `null`
    /// [MapPage#next()] means the end.
    ///
    /// @param cursor continuation returned by the previous page, or `null` for the first page
    /// @param limit at most [#MAX_PAGE]
    /// @return a page of entries and its continuation, if more entries may follow
    /// @throws IllegalArgumentException if the cursor is invalid or the limit is outside 1 through
    ///     [#MAX_PAGE]
    public MapPage<Map.Entry<K, V>> page(String cursor, int limit) {
        Maps.EntryPage read = readPage(cursor, limit);
        List<Map.Entry<K, V>> items = new ArrayList<>(read.entries().size());
        for (Maps.KeyValue kv : read.entries()) {
            items.add(new SimpleImmutableEntry<>(decodeKey(kv.key()), decode(kv.value())));
        }
        return new MapPage<>(items, encodeCursor(read.next()));
    }

    /// Up to `limit` entries as text ([#describeEntries()]) that `filter` keeps, from `cursor` (`null`:
    /// from the start), in the order of [#page]. Reads on until `limit` entries matched or the map ends;
    /// [MapPage#next()] starts right after the last entry returned, so no entry is skipped nor given
    /// twice. Only one page of entries is held at a time, but a filter that matches little may read far
    /// into the map.
    ///
    /// @param cursor continuation returned by the previous page, or `null` for the first page
    /// @param limit at most [#MAX_PAGE]
    /// @param filter criterion used to restrict the descriptions returned
    /// @return a page of printable entry descriptions and its continuation
    /// @throws IllegalArgumentException if the cursor is invalid or the limit is outside 1 through
    ///     [#MAX_PAGE]
    public MapPage<EntryDescription> describePage(
            String cursor, int limit, java.util.function.Predicate<? super EntryDescription> filter) {
        Objects.requireNonNull(filter, "filter");
        checkLimit(limit);
        List<EntryDescription> items = new ArrayList<>();
        Maps.Cursor at = decodeCursor(cursor);
        while (at != null && items.size() < limit) {
            Maps.EntryPage read = maps.page(name, at, Math.max(limit - items.size(), Math.min(limit, 100)));
            Maps.Cursor after = read.next();
            List<Maps.KeyValue> entries = read.entries();
            for (int i = 0; i < entries.size(); i++) {
                EntryDescription d =
                        describe(entries.get(i).key(), entries.get(i).value());
                if (!filter.test(d)) continue;
                items.add(d);
                if (items.size() == limit) {
                    // the next page starts right after this entry, in its partition
                    if (i < entries.size() - 1) {
                        after = read.after().get(i);
                    }
                    break;
                }
            }
            at = after;
        }
        return new MapPage<>(items, encodeCursor(at));
    }

    /// Up to `limit` entries that `filter` keeps, from `cursor` (`null`: from the start), in the order of
    /// [#page]. Like [#describePage], it reads on until `limit` entries matched or the map ends, and
    /// [MapPage#next()] starts right after the last entry returned. Unlike [#entrySet(EntryPredicate)],
    /// `filter` runs in this JVM on each entry read, without indexes, and only one page of entries is
    /// held at a time: a query over a map larger than this JVM's memory stays within it.
    ///
    /// @param cursor continuation returned by the previous page, or `null` for the first page
    /// @param limit at most [#MAX_PAGE]
    /// @param filter test applied here to each entry read
    /// @return a page of matching entries and its continuation
    /// @throws IllegalArgumentException if the cursor is invalid or the limit is outside 1 through
    ///     [#MAX_PAGE]
    /// @throws RuntimeException the exception `filter` threw (a checked one wrapped in a [LegioException])
    public MapPage<Map.Entry<K, V>> page(String cursor, int limit, EntryPredicate<? super K, ? super V> filter) {
        Objects.requireNonNull(filter, "filter");
        checkLimit(limit);
        List<Map.Entry<K, V>> items = new ArrayList<>();
        Maps.Cursor at = decodeCursor(cursor);
        while (at != null && items.size() < limit) {
            Maps.EntryPage read = maps.page(name, at, Math.max(limit - items.size(), Math.min(limit, 100)));
            Maps.Cursor after = read.next();
            List<Maps.KeyValue> entries = read.entries();
            for (int i = 0; i < entries.size(); i++) {
                K key = decodeKey(entries.get(i).key());
                V value = decode(entries.get(i).value());
                boolean kept;
                try {
                    kept = filter.test(key, value);
                } catch (RuntimeException e) {
                    throw e;
                } catch (Exception e) {
                    throw new LegioException("Filter failed on map " + name, e);
                }
                if (!kept) continue;
                items.add(new SimpleImmutableEntry<>(key, value));
                if (items.size() == limit) {
                    if (i < entries.size() - 1) after = read.after().get(i);
                    break;
                }
            }
            at = after;
        }
        return new MapPage<>(items, encodeCursor(at));
    }

    private Maps.EntryPage readPage(String cursor, int limit) {
        checkLimit(limit);
        Maps.Cursor from = decodeCursor(cursor);
        return maps.page(name, from, limit);
    }

    private static void checkLimit(int limit) {
        if (limit < 1 || limit > MAX_PAGE) {
            throw new IllegalArgumentException("limit must be between 1 and " + MAX_PAGE + ": " + limit);
        }
    }

    // The high bit distinguishes this format from legacy cursors starting with a partition.
    private static final byte CURSOR_VERSION = (byte) 0x81;

    /** {@code null} for {@code null}: the end. */
    private String encodeCursor(Maps.Cursor cursor) {
        if (cursor == null) return null;
        byte[] after = cursor.after();
        ByteBuffer bytes = ByteBuffer.allocate(10 + 2 * name.length() + (after == null ? 0 : after.length));
        bytes.put(CURSOR_VERSION).putInt(name.length());
        for (int i = 0; i < name.length(); i++) bytes.putChar(name.charAt(i));
        bytes.putInt(cursor.partition()).put((byte) (after == null ? 0 : 1));
        if (after != null) bytes.put(after);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes.array());
    }

    /** {@link Maps.Cursor#START} for {@code null}. */
    private Maps.Cursor decodeCursor(String cursor) {
        if (cursor == null) return Maps.Cursor.START;
        ByteBuffer bytes;
        try {
            bytes = ByteBuffer.wrap(Base64.getUrlDecoder().decode(cursor));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Not a cursor of map " + name + ": " + cursor, e);
        }
        if (bytes.remaining() < 10 + 2 * name.length()
                || bytes.get() != CURSOR_VERSION
                || bytes.getInt() != name.length()) {
            throw invalidCursor(cursor);
        }
        for (int i = 0; i < name.length(); i++) {
            if (bytes.getChar() != name.charAt(i)) throw invalidCursor(cursor);
        }
        int partition = bytes.getInt();
        byte flag = bytes.get();
        if (partition < 0 || (flag != 0 && flag != 1) || (flag == 0 && bytes.hasRemaining())) {
            throw invalidCursor(cursor);
        }
        return new Maps.Cursor(
                partition, flag == 0 ? null : Arrays.copyOfRange(bytes.array(), bytes.position(), bytes.limit()));
    }

    private IllegalArgumentException invalidCursor(String cursor) {
        return new IllegalArgumentException("Not a cursor of map " + name + ": " + cursor);
    }

    /// Every entry as text, for tools that show maps they did not write (the web console of
    /// `legio-server`): keys and values are rendered by [Serializer#describe], which, by default, needs
    /// neither the application's classes nor runs its code. A value encrypted with keys this JVM does not
    /// hold is reported as such. The whole map, read page by page, in the order of [#page]; reading it
    /// changes no statistics and no idle time. Prefer [#describePage] for a large map.
    ///
    /// @return entry descriptions collected in this JVM
    public List<EntryDescription> describeEntries() {
        List<EntryDescription> all = new ArrayList<>();
        for (Maps.KeyValue kv : maps.entries(name)) {
            all.add(describe(kv.key(), kv.value()));
        }
        return all;
    }

    /// The entry of `key` as text, like [#describeEntries()]; empty when absent. Read on the key's primary
    /// like [#get]: it counts as a hit or a miss and refreshes the entry's idle time. The key of an
    /// encrypted map is found only where the map's keys are configured.
    ///
    /// @param key non-null key identifying the mapping
    /// @return the entry description, or empty if the key is absent
    public Optional<EntryDescription> describe(Object key) {
        Objects.requireNonNull(key, "key");
        byte[] storedKey = StoredKeys.encode(serializer, key);
        byte[] value = maps.invoke(consistency, name, storedKey, new MapOperation.Get())
                .value();
        return value == null ? Optional.empty() : Optional.of(describe(storedKey, value));
    }

    private EntryDescription describe(byte[] key, byte[] value) {
        boolean encrypted = value.length > 0 && value[0] == DefaultSerializer.SEALED;
        String keyText;
        String error = null;
        if (DefaultSerializer.sealedWithProtectedKey(value)) {
            keyText = HexFormat.of().formatHex(key); // an HMAC: random bytes, never a key to decode
        } else {
            try {
                keyText = StoredKeys.describe(serializer, key);
            } catch (RuntimeException e) {
                keyText = HexFormat.of().formatHex(key);
                if (!encrypted) {
                    error = "key: " + e.getMessage();
                }
            }
        }
        String valueText = "";
        if (!encrypted) {
            try {
                valueText = serializer.describe(value);
            } catch (RuntimeException e) {
                error = error == null ? "value: " + e.getMessage() : error + "; value: " + e.getMessage();
            }
        }
        return new EntryDescription(keyText, valueText, key.length, value.length, encrypted, error);
    }

    /// Whether this member sees enough data members for the map's [MapConfig#minClusterSize()] (always
    /// true without one): when false, the operations it protects throw [QuorumException] here. Read from
    /// this member's current view, without any network call; the answer may change at the next view
    /// change.
    ///
    /// @return whether the current membership view meets the configured threshold
    public boolean hasQuorum() {
        return maps.hasQuorum(name);
    }

    /// The partition of `key`, from 0 to `partitionCount - 1`: the same on every member and in every map
    /// for keys with equal {@link AffinityKey#affinityKey() affinities}, and for a key equal to such an
    /// affinity (unless the map protects its keys: see [AffinityKey]). Computed here, without any network
    /// call; the key need not be in the map.
    ///
    /// @param key non-null key identifying the mapping
    /// @return the logical partition selected by the key
    public int partitionOf(K key) {
        return maps.partitionOf(name, StoredKeys.encode(serializer, key));
    }

    /// The member that is primary for `key` now, as this member sees the cluster: where [#executeOnKey]
    /// and [ClusterExecutor#submitToKeyOwner] run. Empty when the cluster has no data member, or this
    /// member has not joined yet. Placement changes when members come and go: use it as a hint, not a
    /// lock.
    ///
    /// @param key non-null key identifying the mapping
    /// @return the current primary, or empty if no owner is known
    public Optional<Member> ownerOf(K key) {
        return Optional.ofNullable(maps.primary(partitionOf(key)));
    }

    /// The keys of the entries this member is primary for, read from its own memory without any network
    /// call: a snapshot, not a view. Empty on a lite member. The sets of all data members together hold
    /// every key once, as long as no partition moves meanwhile. Code that runs next to the data (a
    /// [ClusterExecutor#broadcast] task) reads these keys with `get` locally.
    ///
    /// @return the keys whose primary is this member
    /// @throws LegioException when the map is encrypted with its keys: members only hold their HMAC
    public Set<K> localKeySet() {
        Set<K> keys = new LinkedHashSet<>();
        for (byte[] key : maps.localKeys(name)) {
            keys.add(decodeKey(key));
        }
        return Collections.unmodifiableSet(keys);
    }

    private Maps.Result invoke(Object key, MapOperation operation) {
        Objects.requireNonNull(key, "key");
        return maps.invoke(consistency, name, StoredKeys.encode(serializer, key), operation);
    }

    private byte[] encode(Object value) {
        return serializer.toBytes(value);
    }

    @SuppressWarnings("unchecked")
    private K decodeKey(byte[] stored) {
        return (K) StoredKeys.decode(serializer, stored);
    }

    @SuppressWarnings("unchecked")
    private <T> T decode(byte[] bytes) {
        return bytes == null ? null : (T) serializer.fromBytes(bytes);
    }
}
