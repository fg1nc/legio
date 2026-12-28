package io.fginc.legio.spring.boot.cache;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.UnknownOutcomeException;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;
import org.springframework.cache.support.AbstractValueAdaptingCache;
import org.springframework.cache.support.NullValue;

/**
 * A Spring cache kept in a {@link LegioMap}: every instance of the application that names the
 * cache reads and writes the same entries, held by the members of the cluster with their backup
 * copies. Get it from a {@link LegioCacheManager}.
 *
 * <p><b>Writes</b>: {@code put} uses {@link LegioMap#set}, which Legio may send again when an answer
 * is lost, and gives each entry the cache's time to live. {@code putIfAbsent} and {@code evict} read
 * the entry, or ask again, when the outcome of their write is unknown.
 *
 * <p><b>One computation for the cluster</b>: {@link #get(Object, Callable)}, behind
 * {@code @Cacheable(sync = true)}, computes a missing value once for all the instances. In this JVM,
 * concurrent callers of a key wait for the first one. Across the cluster, the caller that records its
 * claim on the key in a companion map ({@code putIfAbsent}) computes the value. The others poll until
 * the value is written. A claim whose member left the cluster, by a crash or a shutdown, is dropped at
 * once and another instance computes. A claim expires after {@code legio.cache.sync-timeout}, so a
 * computation that outlasts it may run twice. When the computation throws, every caller waiting in
 * this JVM gets the exception and callers on other instances compute again.
 *
 * <p><b>Values</b> are stored by Legio's serializer: records, enums and JDK types as they are, other
 * {@link java.io.Serializable} objects through Java serialization, whose classes must be allowed on
 * the reading JVMs ({@code legio.java-serialization-allow}). Two keys are the same entry when their
 * serialized forms are equal; Spring's {@code SimpleKey} is.
 */
public final class LegioCache extends AbstractValueAdaptingCache {

    /** How many times an operation whose outcome stayed unknown is asked again. */
    private static final int ATTEMPTS = 3;

    private static final long FIRST_PAUSE_MILLIS = 2;
    private static final long LONGEST_PAUSE_MILLIS = 50;

    private final String name;
    private final LegioNode node;
    private final LegioMap<Object, Object> map;
    private final LegioMap<Object, String> claims;
    private final Duration timeToLive;
    private final Duration syncTimeout;
    private final ConcurrentMap<Object, CompletableFuture<Object>> loading = new ConcurrentHashMap<>();
    private final LongAdder hits = new LongAdder();
    private final LongAdder misses = new LongAdder();
    private final LongAdder puts = new LongAdder();
    private final LongAdder removals = new LongAdder();
    private final LongAdder loads = new LongAdder();

    LegioCache(
            String name,
            LegioNode node,
            String mapName,
            LegioCacheSettings settings,
            boolean allowNullValues,
            Duration syncTimeout) {
        super(allowNullValues);
        this.name = Objects.requireNonNull(name, "name");
        this.node = Objects.requireNonNull(node, "node");
        this.map = node.memberMap(mapName);
        this.claims = node.memberMap(LegioCacheProperties.SYNC_PREFIX + mapName);
        this.timeToLive = settings.entryTimeToLive();
        this.syncTimeout = Objects.requireNonNull(syncTimeout, "syncTimeout");
    }

    /**
     * What this instance of the cache counted since it was created, in this JVM.
     *
     * @param hits reads that found a value
     * @param misses reads that found none
     * @param puts values written, computed ones included
     * @param removals entries removed by {@code evict}
     * @param loads values computed here by {@code get(key, loader)} or {@code retrieve(key, loader)}
     */
    public record Stats(long hits, long misses, long puts, long removals, long loads) {}

    @Override
    public String getName() {
        return name;
    }

    /** The map holding the entries. */
    @Override
    public LegioMap<Object, Object> getNativeCache() {
        return map;
    }

    /** The time to live of each entry written, or {@code null} when the map's own applies. */
    public Duration timeToLive() {
        return timeToLive;
    }

    /** The counters of this JVM. */
    public Stats stats() {
        return new Stats(hits.sum(), misses.sum(), puts.sum(), removals.sum(), loads.sum());
    }

    @Override
    protected Object lookup(Object key) {
        Object stored = map.get(key);
        (stored == null ? misses : hits).increment();
        return stored;
    }

    @Override
    protected Object toStoreValue(Object userValue) {
        Object stored = super.toStoreValue(userValue);
        return stored == NullValue.INSTANCE ? new StoredNull() : stored;
    }

    @Override
    protected Object fromStoreValue(Object storeValue) {
        return storeValue instanceof StoredNull ? null : super.fromStoreValue(storeValue);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T get(Object key, Callable<T> valueLoader) {
        Object stored = lookup(key);
        if (stored == null) {
            stored = load(key, valueLoader);
        }
        return (T) fromStoreValue(stored);
    }

    @Override
    public CompletableFuture<?> retrieve(Object key) {
        return async(() -> {
            Object stored = lookup(key);
            if (stored == null) return null;
            return isAllowNullValues() ? toValueWrapper(stored) : fromStoreValue(stored);
        });
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> CompletableFuture<T> retrieve(Object key, Supplier<CompletableFuture<T>> valueLoader) {
        return async(() -> {
            Object stored = lookup(key);
            if (stored == null) {
                try {
                    stored = load(key, () -> valueLoader.get().join());
                } catch (ValueRetrievalException e) {
                    // The future fails as the loader's future did.
                    if (e.getCause() instanceof CompletionException loaderFailure) throw loaderFailure;
                    throw e;
                }
            }
            return (T) fromStoreValue(stored);
        });
    }

    @Override
    public void put(Object key, Object value) {
        write(key, toStoreValue(value));
    }

    @Override
    public ValueWrapper putIfAbsent(Object key, Object value) {
        Object stored = toStoreValue(value);
        for (int attempt = 1; ; attempt++) {
            try {
                Object existing =
                        timeToLive == null ? map.putIfAbsent(key, stored) : map.putIfAbsent(key, stored, timeToLive);
                if (existing == null) puts.increment();
                return toValueWrapper(existing);
            } catch (UnknownOutcomeException unknown) {
                // The write may have been applied: read the entry before asking again.
                Object current = map.get(key);
                if (current != null) return current.equals(stored) ? null : toValueWrapper(current);
                if (attempt == ATTEMPTS) throw unknown;
            }
        }
    }

    @Override
    public void evict(Object key) {
        evictIfPresent(key);
    }

    /**
     * Removes the entry. When the outcome of the removal is unknown it is asked again: removing an
     * entry twice leaves the cache as once, and at worst removes a value written meanwhile.
     */
    @Override
    public boolean evictIfPresent(Object key) {
        for (int attempt = 1; ; attempt++) {
            try {
                boolean removed = map.delete(key);
                if (removed) removals.increment();
                return removed;
            } catch (UnknownOutcomeException unknown) {
                if (attempt == ATTEMPTS) throw unknown;
            }
        }
    }

    /** Removes every entry, from every member; not atomic: a value written meanwhile may stay. */
    @Override
    public void clear() {
        map.clear();
    }

    /** Stores {@code stored} with the cache's time to live; {@code set} may be sent again safely. */
    private void write(Object key, Object stored) {
        for (int attempt = 1; ; attempt++) {
            try {
                if (timeToLive == null) {
                    map.set(key, stored);
                } else {
                    map.set(key, stored, timeToLive);
                }
                puts.increment();
                return;
            } catch (UnknownOutcomeException unknown) {
                if (attempt == ATTEMPTS) throw unknown;
            }
        }
    }

    /** The stored value of {@code key}, computed once for this JVM and once for the cluster. */
    private Object load(Object key, Callable<?> loader) {
        CompletableFuture<Object> mine = new CompletableFuture<>();
        CompletableFuture<Object> running = loading.putIfAbsent(key, mine);
        if (running != null) {
            return awaitLocal(running, key, loader);
        }
        try {
            Object stored = loadInCluster(key, loader);
            mine.complete(stored);
            return stored;
        } catch (RuntimeException | Error e) {
            mine.completeExceptionally(e);
            throw e;
        } finally {
            loading.remove(key, mine);
        }
    }

    private static Object awaitLocal(CompletableFuture<Object> running, Object key, Callable<?> loader) {
        try {
            return running.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ValueRetrievalException(key, loader, e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException failure) throw failure;
            if (e.getCause() instanceof Error error) throw error;
            throw new ValueRetrievalException(key, loader, e.getCause());
        }
    }

    private Object loadInCluster(Object key, Callable<?> loader) {
        String claim = node.localMember().uuid() + " " + UUID.randomUUID();
        long pause = FIRST_PAUSE_MILLIS;
        while (true) {
            String holder = claim(key, claim);
            if (holder == null) {
                try {
                    // Written by the previous holder just before it released its claim?
                    Object present = map.get(key);
                    if (present != null) return present;
                    Object stored = toStoreValue(compute(key, loader));
                    write(key, stored);
                    return stored;
                } finally {
                    release(key, claim);
                }
            }
            Object present = map.get(key);
            if (present != null) return present;
            if (!inCluster(holder)) {
                drop(key, holder);
                continue;
            }
            try {
                Thread.sleep(pause);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ValueRetrievalException(key, loader, e);
            }
            pause = Math.min(pause * 2, LONGEST_PAUSE_MILLIS);
        }
    }

    private Object compute(Object key, Callable<?> loader) {
        loads.increment();
        try {
            return loader.call();
        } catch (Exception e) {
            throw new ValueRetrievalException(key, loader, e);
        }
    }

    /**
     * Records {@code mine} as the claim on {@code key} unless another one is there.
     *
     * @return {@code null} when the claim is {@code mine}, else the other claim
     */
    private String claim(Object key, String mine) {
        for (int attempt = 1; ; attempt++) {
            try {
                String holder = claims.putIfAbsent(key, mine, syncTimeout);
                return holder == null || holder.equals(mine) ? null : holder;
            } catch (UnknownOutcomeException unknown) {
                // The claim is unique to this call: asking again tells whether it was stored.
                if (attempt == ATTEMPTS) throw unknown;
            }
        }
    }

    private void release(Object key, String mine) {
        for (int attempt = 1; attempt <= ATTEMPTS; attempt++) {
            try {
                claims.remove(key, mine);
                return;
            } catch (UnknownOutcomeException unknown) {
                // removing it again is harmless: the claim is unique to this call
            } catch (RuntimeException stopped) {
                // This node may have left: the claim expires, or the others drop it.
                return;
            }
        }
    }

    private void drop(Object key, String holder) {
        try {
            claims.remove(key, holder);
        } catch (UnknownOutcomeException unknown) {
            // The next claim attempt tells whether it is gone.
        }
    }

    private boolean inCluster(String holder) {
        String member = holder.substring(0, holder.indexOf(' '));
        return node.members().stream().anyMatch(m -> m.uuid().equals(member));
    }

    private static <T> CompletableFuture<T> async(Callable<T> task) {
        CompletableFuture<T> result = new CompletableFuture<>();
        Thread.ofVirtual().name("legio-cache").start(() -> {
            try {
                result.complete(task.call());
            } catch (Throwable t) {
                result.completeExceptionally(t);
            }
        });
        return result;
    }

    @Override
    public String toString() {
        return "LegioCache[" + name + " in map " + map.name() + "]";
    }
}
