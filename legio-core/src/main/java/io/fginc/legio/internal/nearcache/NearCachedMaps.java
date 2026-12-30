package io.fginc.legio.internal.nearcache;

import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStats;
import io.fginc.legio.Member;
import io.fginc.legio.NearCacheConfig;
import io.fginc.legio.NearCacheStats;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.NearCacheProvider;
import io.fginc.legio.spi.NearCacheProvider.Cache;
import io.fginc.legio.spi.NearCacheProvider.Keys;
import io.fginc.legio.spi.NearCacheProvider.Read;
import io.fginc.legio.spi.NearCacheProvider.Write;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Near caches in front of the data layer: a {@link Maps} that answers single-key reads of the maps
 * configured with a {@link NearCacheConfig} from this JVM's memory when it can, and passes
 * everything else through. It sits below the encryption layer: it keeps what the members store,
 * sealed values and protected keys, never plain text.
 *
 * <p>Only {@code Get} and {@code ContainsKey} at the default level or {@link Consistency#ONE} use the
 * cache. {@code QUORUM} and {@code ALL} reads, {@link #readPrimary}, queries, scans and statistics go
 * to the members.
 * Every write through this JVM drops its key here, before it leaves and when it returns, whatever
 * its outcome; entry processors on many entries and {@code clear} drop the whole cache of the map.
 *
 * <p>A map whose split-brain protection covers reads ({@link MapConfig#quorumOn()}) answers from
 * the cache only while this JVM sees its {@link MapConfig#minClusterSize()}: without it, the cache
 * of the map is dropped and the read goes to the data layer, which refuses it with a
 * {@link io.fginc.legio.QuorumException} like any other read.
 */
public final class NearCachedMaps implements Maps {

    private final Maps maps;
    private final Function<String, MapConfig> policy;
    private final Clock clock;
    private final NearCacheProvider provider;

    private record Local(Cache cache, boolean quorumReads) {}

    private static final Local DISABLED = new Local(null, false);
    private final ConcurrentHashMap<String, Local> caches = new ConcurrentHashMap<>();
    private volatile boolean closed;

    /**
     * @param maps   the data layer
     * @param policy the settings of a map, by name, {@code null} for a map that never has a cache;
     *               asked once per map: its {@link MapConfig#nearCache()} and split-brain protection
     * @param clock  ages the cached entries
     */
    public NearCachedMaps(Maps maps, Function<String, MapConfig> policy, Clock clock) {
        this(maps, policy, clock, provider());
    }

    public static NearCacheProvider provider() {
        try {
            return NearCacheProvider.load();
        } catch (IllegalStateException e) {
            throw new LegioException(e.getMessage(), e);
        }
    }

    public NearCachedMaps(Maps maps, Function<String, MapConfig> policy, Clock clock, NearCacheProvider provider) {
        this.provider = Objects.requireNonNull(provider);
        this.maps = Objects.requireNonNull(maps, "maps");
        this.policy = Objects.requireNonNull(policy, "policy");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    private Local local(String map) {
        return closed ? DISABLED : caches.computeIfAbsent(map, this::create);
    }

    private Local create(String map) {
        MapConfig settings = policy.apply(map);
        if (settings == null || settings.nearCache() == null) {
            return DISABLED;
        }
        NearCacheConfig c = settings.nearCache();
        var options = new NearCacheProvider.Settings(
                c.maxSize(), c.evictionPolicy(), c.timeToLive(), c.maxIdle(), c.cacheMisses(), c.invalidateOnChange());
        Cache cache = Objects.requireNonNull(provider.create(map, options, new Source(maps, map), clock));
        return new Local(
                cache, settings.minClusterSize() > 0 && settings.quorumOn().reads());
    }

    private record Source(Maps maps, String map) implements NearCacheProvider.Source {
        @Override
        public int partitionOf(byte[] key) {
            return maps.partitionOf(map, key);
        }

        @Override
        public AutoCloseable subscribe(NearCacheProvider.Invalidations sink) {
            return maps.subscribe(map, false, false, new Maps.EventSink() {
                @Override
                public void event(Maps.Event event) {
                    sink.invalidate(event.key());
                }

                @Override
                public void expiresSooner(byte[] key) {
                    sink.invalidate(key);
                }

                @Override
                public void lost(int partition, long count) {
                    sink.reset(partition, 0);
                }

                @Override
                public void reset(int partition, long epoch) {
                    sink.reset(partition, epoch);
                }
            });
        }
    }

    @Override
    public Result invoke(Consistency level, String map, byte[] key, MapOperation operation) {
        Local local = local(map);
        Cache cache = local.cache();
        if (cache == null) {
            return maps.invoke(level, map, key, operation);
        }
        if (operation instanceof MapOperation.Get || operation instanceof MapOperation.ContainsKey) {
            if (!readsHere(level, map, local)) {
                return maps.invoke(level, map, key, operation);
            }
            return result(cache.read(
                    key,
                    operation instanceof MapOperation.ContainsKey,
                    () -> read(maps.invoke(level, map, key, operation))));
        }
        try (var _ = cache.writing(visit -> visit.accept(key))) {
            return maps.invoke(level, map, key, operation);
        }
    }

    @Override
    public CompletableFuture<Result> invokeAsync(Consistency level, String map, byte[] key, MapOperation operation) {
        Local local = local(map);
        Cache cache = local.cache();
        if (cache == null) {
            return maps.invokeAsync(level, map, key, operation);
        }
        if (operation instanceof MapOperation.Get || operation instanceof MapOperation.ContainsKey) {
            if (!readsHere(level, map, local)) {
                return maps.invokeAsync(level, map, key, operation);
            }
            return cache.readAsync(
                            key,
                            operation instanceof MapOperation.ContainsKey,
                            () -> maps.invokeAsync(level, map, key, operation).thenApply(NearCachedMaps::read))
                    .thenApply(NearCachedMaps::result);
        }
        return within(cache.writing(visit -> visit.accept(key)), () -> maps.invokeAsync(level, map, key, operation));
    }

    /** Whether the cache may answer this read. */
    private boolean readsHere(Consistency level, String map, Local local) {
        if (level != null && level != Consistency.ONE) {
            return false;
        }
        if (local.quorumReads() && !maps.hasQuorum(map)) {
            local.cache().resetAll(); // nothing served from here until the members are seen again
            return false; // the data layer refuses it: QuorumException
        }
        return true;
    }

    private static Read read(Result primary) {
        return new Read(primary.value(), primary.flag(), primary.epoch(), primary.cacheMillis());
    }

    private static Result result(Read read) {
        return new Result(read.value(), read.present(), read.epoch(), read.cacheMillis());
    }

    /** Closes {@code scope} when the write ends, before anyone learns that it did. */
    private static <T> CompletableFuture<T> within(Write scope, Supplier<CompletableFuture<T>> write) {
        if (scope == null) return write.get();
        CompletableFuture<T> written;
        try {
            written = write.get();
        } catch (RuntimeException | Error failure) {
            scope.close();
            throw failure;
        }
        return written.whenComplete((result, failure) -> scope.close());
    }

    private Write writing(String map, Keys keys) {
        Cache cache = local(map).cache();
        return cache == null ? null : cache.writing(keys);
    }

    private Write writingAll(String map) {
        Cache cache = local(map).cache();
        return cache == null ? null : cache.writingAll();
    }

    /** Goes to the members: a value cached here may be outdated, or a miss already filled elsewhere. */
    @Override
    public Result readPrimary(Consistency level, String map, byte[] key) {
        return maps.readPrimary(level, map, key);
    }

    @Override
    public CompletableFuture<Result> readPrimaryAsync(Consistency level, String map, byte[] key) {
        return maps.readPrimaryAsync(level, map, key);
    }

    @Override
    public Result invokeConditional(String map, byte[] key, MapOperation operation) {
        try (var _ = writing(map, visit -> visit.accept(key))) {
            return maps.invokeConditional(map, key, operation);
        }
    }

    @Override
    public List<KeyResult> invokeAll(Consistency level, String map, List<byte[]> keys, MapOperation operation) {
        try (var _ = writing(map, keys::forEach)) {
            return maps.invokeAll(level, map, keys, operation);
        }
    }

    @Override
    public void setAll(Consistency level, String map, List<KeyValue> entries) {
        try (var _ = writing(map, visit -> entries.forEach(kv -> visit.accept(kv.key())))) {
            maps.setAll(level, map, entries);
        }
    }

    @Override
    public CompletableFuture<Void> setAllAsync(Consistency level, String map, List<KeyValue> entries) {
        return within(
                writing(map, visit -> entries.forEach(kv -> visit.accept(kv.key()))),
                () -> maps.setAllAsync(level, map, entries));
    }

    @Override
    public List<KeyResult> invokeOnEntries(Consistency level, String map, MapOperation operation) {
        try (var _ = writingAll(map)) {
            return maps.invokeOnEntries(level, map, operation);
        }
    }

    @Override
    public Matched invokeOnMatches(Consistency level, String map, byte[] selection, MapOperation operation) {
        try (var _ = writingAll(map)) {
            return maps.invokeOnMatches(level, map, selection, operation);
        }
    }

    @Override
    public void clear(String map) {
        try (var _ = writingAll(map)) {
            maps.clear(map);
        }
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
        try (var _ = writingAll(map)) {
            return maps.destroy(map, object, spread);
        }
    }

    /**
     * Loads the map's external store; the misses this JVM remembered may now be present (a load
     * publishes no event, so other JVMs keep theirs until their time to live).
     */
    @Override
    public long loadAll(String map) {
        try {
            return maps.loadAll(map);
        } finally {
            Cache cache = local(map).cache();
            if (cache != null) {
                cache.resetAll();
            }
        }
    }

    /** Drops these keys here too; a load over an existing value publishes an event for the other JVMs. */
    @Override
    public long loadAll(String map, List<byte[]> keys, boolean replace) {
        try (var _ = writing(map, keys::forEach)) {
            return maps.loadAll(map, keys, replace);
        }
    }

    @Override
    public void evictAll(String map) {
        try (var _ = writingAll(map)) {
            maps.evictAll(map);
        }
    }

    @Override
    public NearCacheStats nearCacheStats(String map) {
        // Observing a map must not allocate a near cache or subscribe to invalidations.
        Cache cache = caches.getOrDefault(map, DISABLED).cache();
        if (cache == null) return NearCacheStats.EMPTY;
        var s = cache.stats();
        return new NearCacheStats(
                s.entries(),
                s.bytes(),
                s.hits(),
                s.misses(),
                s.invalidations(),
                s.partitionResets(),
                s.evictions(),
                s.expirations());
    }

    /** Stops caching: reads go to the members. The subscriptions end with the node. */
    public void close() {
        closed = true;
        caches.values().stream().map(Local::cache).filter(Objects::nonNull).forEach(Cache::close);
    }

    // --- passed through -------------------------------------------------------------------------

    @Override
    public void flush(String map) {
        maps.flush(map);
    }

    @Override
    public Subscription subscribe(String map, boolean local, boolean includeValues, EventSink sink) {
        return maps.subscribe(map, local, includeValues, sink);
    }

    @Override
    public Subscription subscribe(String map, EventFilter filter, boolean includeValues, EventSink sink) {
        return maps.subscribe(map, filter, includeValues, sink);
    }

    @Override
    public Subscription follow(String map, EventFilter.Matching filter, FollowSink sink) {
        return maps.follow(map, filter, sink);
    }

    @Override
    public QueryResult query(String map, byte[] query) {
        return maps.query(map, query);
    }

    @Override
    public long size(String map) {
        return maps.size(map);
    }

    @Override
    public List<KeyValue> entries(String map) {
        return maps.entries(map);
    }

    @Override
    public EntryPage page(String map, Cursor from, int limit) {
        return maps.page(map, from, limit);
    }

    @Override
    public MapStats localStats(String map) {
        return maps.localStats(map);
    }

    @Override
    public MapStats stats(String map) {
        return maps.stats(map);
    }

    @Override
    public List<byte[]> localKeys(String map) {
        return maps.localKeys(map);
    }

    @Override
    public int partitionOf(String map, byte[] key) {
        return maps.partitionOf(map, key);
    }

    @Override
    public Member primary(int partition) {
        return maps.primary(partition);
    }

    @Override
    public boolean hasQuorum(String map) {
        return maps.hasQuorum(map);
    }
}
