package io.fginc.legio.jcache;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.jcache.internal.EntryState;
import io.fginc.legio.jcache.internal.ExpiryRule;
import io.fginc.legio.jcache.internal.InvokeResult;
import io.fginc.legio.jcache.internal.PrimaryInvoke;
import java.io.Closeable;
import java.io.InvalidClassException;
import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.cache.Cache;
import javax.cache.CacheException;
import javax.cache.CacheManager;
import javax.cache.configuration.CacheEntryListenerConfiguration;
import javax.cache.configuration.CompleteConfiguration;
import javax.cache.configuration.Configuration;
import javax.cache.configuration.MutableConfiguration;
import javax.cache.expiry.EternalExpiryPolicy;
import javax.cache.expiry.ExpiryPolicy;
import javax.cache.integration.CacheLoader;
import javax.cache.integration.CacheLoaderException;
import javax.cache.integration.CacheWriter;
import javax.cache.integration.CacheWriterException;
import javax.cache.integration.CompletionListener;
import javax.cache.processor.EntryProcessor;
import javax.cache.processor.EntryProcessorException;
import javax.cache.processor.EntryProcessorResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A JCache {@link Cache} whose entries live in the Legio map {@code jcache:<name>}: every member
 * that creates a cache of that name, through its own {@link LegioCacheManager}, sees the same
 * entries.
 *
 * <pre>{@code
 * CacheManager manager = Caching.getCachingProvider().getCacheManager();
 * Cache<String, Price> prices = manager.createCache("prices", new MutableConfiguration<String, Price>()
 *         .setTypes(String.class, Price.class)
 *         .setExpiryPolicyFactory(CreatedExpiryPolicy.factoryOf(Duration.FIVE_MINUTES)));
 * prices.put("EUR", price);
 * LegioMap<String, CachedValue<Price>> map = prices.unwrap(LegioMap.class);
 * }</pre>
 *
 * <p><b>Where the work happens.</b> In the JVM that calls: the expiry policy, the cache loader and
 * writer, the filters and listeners run here and need not be serializable. Each operation reads
 * and writes the map with Legio's atomic single-key operations ({@code putIfAbsent},
 * {@code replace(key, old, new)}, {@code remove(key, old)}), so two members changing the same key
 * never lose a write. {@link #invoke} runs the entry processor on the primary of the key, in one
 * atomic step, when the cache has no writer, its expiry policy is one of the standard ones and the
 * processor and its arguments are serializable; otherwise it runs here and commits with a
 * compare-and-set, running again if another write came in between.
 *
 * <p><b>Values.</b> Stored by value, through the node's serializer; the members need their
 * classes, like for any Legio map, and Java-serialized ones must be allowed
 * ({@code LEGIO_JAVA_SERIALIZATION_ALLOW}).
 *
 * <p><b>Expiry.</b> Each entry carries when it expires; the map entry gets the same time to live,
 * so the members drop it and its listeners hear of it. The clocks of the members should agree.
 *
 * <p><b>Failures.</b> A Legio failure comes out as a {@link CacheException} with the Legio one as
 * its cause. A write whose answer was lost (a member failed at that moment) gives an
 * {@link UnknownOutcomeException} cause: the write may have been applied; read before trying
 * again. A plain {@code put} or {@code putAll} with an eternal, modified or touched expiry policy
 * is a Legio {@code set} or {@code putAll}, which Legio sends again by itself and never applies
 * twice.
 *
 * <p><b>Listeners.</b> They hear every change of the map, whichever member made it. A synchronous
 * listener is called before the operation of this cache object that caused the event returns;
 * the operations of other cache objects do not wait for it. Expiries are heard when a member
 * drops the entry, shortly after it expired.
 *
 * <p><b>Statistics</b> count the operations of this cache object only.
 *
 * @param <K> key type
 * @param <V> value type
 */
public final class LegioCache<K, V> implements Cache<K, V> {

    private static final Logger LOG = LoggerFactory.getLogger(LegioCache.class);

    /** How long {@link #close} waits for a loader call of a background {@link #loadAll} to answer. */
    private static final Duration LOAD_STOP_TIMEOUT = Duration.ofSeconds(10);

    /** Writes of the same key in a row before an operation gives up. */
    private static final int ATTEMPTS = 100;

    private final LegioCacheManager manager;
    private final String name;
    private final LegioMap<K, CachedValue<V>> map;
    private final MutableConfiguration<K, V> configuration;
    private final Expiry expiry;
    private final CacheLoader<K, V> loader;
    private final CacheWriter<? super K, ? super V> writer;
    private final Statistics statistics = new Statistics();
    private final Management management = new Management(this);
    private final Listeners<K, V> listeners;
    private final AtomicBoolean warnedLocalInvoke = new AtomicBoolean();
    /** The background {@link #loadAll} still running; {@link #close} waits for them before it closes the loader. */
    private final Set<Thread> loads = ConcurrentHashMap.newKeySet();

    private volatile boolean closed;

    LegioCache(LegioCacheManager manager, String name, LegioMap<K, CachedValue<V>> map, Configuration<K, V> given) {
        this.manager = manager;
        this.name = name;
        this.map = map;
        this.configuration = copy(given);
        ExpiryPolicy policy = configuration.getExpiryPolicyFactory() == null
                ? new EternalExpiryPolicy()
                : configuration.getExpiryPolicyFactory().create();
        this.expiry = new Expiry(policy);
        this.loader = configuration.getCacheLoaderFactory() == null
                ? null
                : configuration.getCacheLoaderFactory().create();
        this.writer = configuration.isWriteThrough() && configuration.getCacheWriterFactory() != null
                ? configuration.getCacheWriterFactory().create()
                : null;
        this.listeners = new Listeners<>(this, map);
        for (CacheEntryListenerConfiguration<K, V> listener : configuration.getCacheEntryListenerConfigurations()) {
            listeners.add(listener);
        }
        statistics.enabled(configuration.isStatisticsEnabled());
    }

    @SuppressWarnings("unchecked")
    private static <K, V> MutableConfiguration<K, V> copy(Configuration<K, V> given) {
        if (given instanceof CompleteConfiguration<K, V> complete) {
            return new MutableConfiguration<>(complete);
        }
        MutableConfiguration<K, V> copy = new MutableConfiguration<>();
        copy.setStoreByValue(given.isStoreByValue());
        copy.setTypes(given.getKeyType(), given.getValueType());
        return copy;
    }

    // ---- reads

    @Override
    public V get(K key) {
        checkOpen();
        Objects.requireNonNull(key, "key");
        long start = statistics.start();
        try {
            long now = now();
            CachedValue<V> current = read(key);
            if (live(current, now)) {
                statistics.hits(1);
                touch(key, current, now);
                return current.value();
            }
            statistics.misses(1);
            if (!readThrough()) return null;
            V loaded = load(key);
            return loaded == null ? null : storeLoaded(key, loaded);
        } finally {
            statistics.getTime(start);
        }
    }

    @Override
    public Map<K, V> getAll(Set<? extends K> keys) {
        checkOpen();
        requireNoNull(keys);
        long start = statistics.start();
        try {
            Map<K, V> found = new HashMap<>();
            List<K> missing = new ArrayList<>();
            Map<K, CachedValue<V>> stored = legio(() -> map.getAll(keys)); // one request per member
            for (K key : keys) {
                long now = now();
                CachedValue<V> current = stored.get(key);
                if (live(current, now)) {
                    statistics.hits(1);
                    touch(key, current, now);
                    found.put(key, current.value());
                } else {
                    statistics.misses(1);
                    missing.add(key);
                }
            }
            if (readThrough() && !missing.isEmpty()) {
                loadAll(missing).forEach((key, value) -> {
                    if (key != null && value != null) {
                        V kept = storeLoaded(key, value);
                        if (kept != null) found.put(key, kept);
                    }
                });
            }
            return found;
        } finally {
            statistics.getTime(start);
        }
    }

    /** Whether the key has a live value; not a read for the statistics nor the expiry policy. */
    @Override
    public boolean containsKey(K key) {
        checkOpen();
        Objects.requireNonNull(key, "key");
        return live(read(key), now());
    }

    @Override
    public void loadAll(Set<? extends K> keys, boolean replaceExistingValues, CompletionListener completionListener) {
        checkOpen();
        requireNoNull(keys);
        if (loader == null) {
            if (completionListener != null) completionListener.onCompletion();
            return;
        }
        List<K> wanted = List.copyOf(keys);
        Thread load = Thread.ofVirtual().name("legio-jcache-load-" + name).unstarted(() -> {
            try {
                // a close stops the load at its next step: the closed loader is not called, nothing more is written
                List<K> toLoad = new ArrayList<>();
                long now = now();
                for (K key : wanted) {
                    checkOpen();
                    if (replaceExistingValues || !live(read(key), now)) toLoad.add(key);
                }
                if (!toLoad.isEmpty()) {
                    checkOpen();
                    loadAll(toLoad).forEach((key, value) -> {
                        checkOpen();
                        if (key != null && value != null) upsert(key, value, replaceExistingValues, true);
                    });
                }
                if (completionListener != null) completionListener.onCompletion();
            } catch (Exception e) {
                if (completionListener != null) completionListener.onException(e);
                else if (closed) LOG.debug("Cache {}: loadAll stopped, the cache is closed", name, e);
                else LOG.warn("Cache {}: loadAll failed", name, e);
            } finally {
                loads.remove(Thread.currentThread());
            }
        });
        synchronized (this) {
            checkOpen();
            loads.add(load);
            load.start();
        }
    }

    // ---- writes

    @Override
    public void put(K key, V value) {
        checkOpen();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        long start = statistics.start();
        write(key, value);
        ExpiryRule rule = expiry.rule();
        if (rule != null && rule.symmetric() && !listeners.synchronous()) {
            // the same expiry whether it creates or updates: a plain set, which Legio may send again
            long now = now();
            long at = ExpiryRule.at(rule.creation(), now);
            legio(() -> {
                map.set(key, new CachedValue<>(value, at, version(), now), ExpiryRule.ttl(at, now));
                return null;
            });
            statistics.puts(1);
        } else {
            upsert(key, value, true);
        }
        statistics.putTime(start);
    }

    @Override
    public V getAndPut(K key, V value) {
        checkOpen();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        long start = statistics.start();
        write(key, value);
        CachedValue<V> previous;
        ExpiryRule rule = expiry.rule();
        long now = now();
        if (rule != null && rule.symmetric()) {
            long at = ExpiryRule.at(rule.creation(), now);
            CachedValue<V> next = new CachedValue<>(value, at, version(), now);
            previous = legio(() -> map.put(key, next, ExpiryRule.ttl(at, now)));
            statistics.puts(1);
            listeners.awaitWrite(next.version());
            if (!live(previous, now)) previous = null;
        } else {
            previous = upsert(key, value, true);
        }
        if (previous == null) statistics.misses(1);
        else statistics.hits(1);
        statistics.getTime(start);
        statistics.putTime(start);
        return previous == null ? null : previous.value();
    }

    @Override
    public void putAll(Map<? extends K, ? extends V> entries) {
        checkOpen();
        Objects.requireNonNull(entries, "entries");
        for (Map.Entry<? extends K, ? extends V> e : entries.entrySet()) {
            Objects.requireNonNull(e.getKey(), "key");
            Objects.requireNonNull(e.getValue(), "value");
        }
        long start = statistics.start();
        Map<K, V> toStore = new LinkedHashMap<>(entries);
        CacheWriterException failed = null;
        if (writer != null && !toStore.isEmpty()) {
            List<Cache.Entry<? extends K, ? extends V>> batch = new ArrayList<>();
            toStore.forEach((k, v) -> batch.add(new LegioCacheEntry<>(k, v)));
            try {
                writeAll(batch);
            } catch (Exception e) {
                failed = e instanceof CacheWriterException w
                        ? w
                        : new CacheWriterException("Exception in CacheWriter", e);
                // what is left in the batch was not written
                for (Cache.Entry<? extends K, ? extends V> left : batch) toStore.remove(left.getKey());
            }
        }
        ExpiryRule rule = expiry.rule();
        if (rule != null && rule.creation() == ExpiryRule.ETERNAL && rule.symmetric() && !listeners.synchronous()) {
            long now = now();
            Map<K, CachedValue<V>> batch = new LinkedHashMap<>();
            toStore.forEach((k, v) -> batch.put(k, new CachedValue<>(v, CachedValue.NEVER, version(), now)));
            legio(() -> {
                map.putAll(batch);
                return null;
            });
            statistics.puts(batch.size());
        } else {
            toStore.forEach((k, v) -> upsert(k, v, true));
        }
        statistics.putTime(start);
        if (failed != null) throw failed;
    }

    @Override
    public boolean putIfAbsent(K key, V value) {
        checkOpen();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        long start = statistics.start();
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            long now = now();
            CachedValue<V> current = read(key);
            if (live(current, now)) {
                statistics.hits(1);
                statistics.getTime(start);
                return false;
            }
            long at = expiry.creation(now);
            if (at > now) {
                // takes the key first, then writes through: a loser writes nothing to the store
                CachedValue<V> next = new CachedValue<>(value, at, version(), now);
                if (!swap(key, current, next, now)) continue;
                try {
                    write(key, value);
                } catch (RuntimeException e) {
                    swap(key, next, current, now); // the cache stays as the store: unchanged
                    throw e;
                }
                listeners.awaitWrite(next.version());
                statistics.puts(1);
            } else {
                write(key, value);
            }
            statistics.misses(1);
            statistics.putTime(start);
            return true;
        }
        throw contended(key);
    }

    @Override
    public boolean remove(K key) {
        checkOpen();
        Objects.requireNonNull(key, "key");
        long start = statistics.start();
        delete(key);
        long now = now();
        CachedValue<V> previous = legio(() -> map.remove(key));
        boolean removed = live(previous, now);
        if (removed) {
            statistics.removals(1);
            listeners.awaitRemoval(previous.version());
        }
        statistics.removeTime(start);
        return removed;
    }

    @Override
    public boolean remove(K key, V oldValue) {
        checkOpen();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(oldValue, "oldValue");
        long start = statistics.start();
        boolean deleted = false;
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            long now = now();
            CachedValue<V> current = read(key);
            if (!live(current, now)) {
                statistics.misses(1);
                statistics.getTime(start);
                return false;
            }
            if (!current.value().equals(oldValue)) {
                touch(key, current, now);
                statistics.hits(1);
                statistics.getTime(start);
                return false;
            }
            if (!deleted) {
                delete(key);
                deleted = true;
            }
            if (swap(key, current, null, now)) {
                statistics.hits(1);
                statistics.removals(1);
                listeners.awaitRemoval(current.version());
                statistics.getTime(start);
                statistics.removeTime(start);
                return true;
            }
        }
        throw contended(key);
    }

    @Override
    public V getAndRemove(K key) {
        checkOpen();
        Objects.requireNonNull(key, "key");
        long start = statistics.start();
        delete(key);
        long now = now();
        CachedValue<V> previous = legio(() -> map.remove(key));
        if (live(previous, now)) {
            statistics.hits(1);
            statistics.removals(1);
            listeners.awaitRemoval(previous.version());
        } else {
            statistics.misses(1);
            previous = null;
        }
        statistics.getTime(start);
        statistics.removeTime(start);
        return previous == null ? null : previous.value();
    }

    @Override
    public boolean replace(K key, V oldValue, V newValue) {
        checkOpen();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(oldValue, "oldValue");
        Objects.requireNonNull(newValue, "newValue");
        long start = statistics.start();
        boolean written = false;
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            long now = now();
            CachedValue<V> current = read(key);
            if (!live(current, now)) {
                statistics.misses(1);
                statistics.getTime(start);
                return false;
            }
            if (!current.value().equals(oldValue)) {
                touch(key, current, now);
                statistics.hits(1);
                statistics.getTime(start);
                return false;
            }
            if (!written) {
                write(key, newValue);
                written = true;
            }
            CachedValue<V> next = new CachedValue<>(newValue, expiry.update(now, current.expiresAt()), version(), now);
            if (swap(key, current, next, now)) {
                listeners.awaitWrite(next.version());
                statistics.hits(1);
                statistics.puts(1);
                statistics.getTime(start);
                statistics.putTime(start);
                return true;
            }
        }
        throw contended(key);
    }

    @Override
    public boolean replace(K key, V value) {
        return getAndReplaceEntry(key, value) != null;
    }

    @Override
    public V getAndReplace(K key, V value) {
        CachedValue<V> previous = getAndReplaceEntry(key, value);
        return previous == null ? null : previous.value();
    }

    private CachedValue<V> getAndReplaceEntry(K key, V value) {
        checkOpen();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        long start = statistics.start();
        boolean written = false;
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            long now = now();
            CachedValue<V> current = read(key);
            if (!live(current, now)) {
                statistics.misses(1);
                statistics.getTime(start);
                return null;
            }
            if (!written) {
                write(key, value);
                written = true;
            }
            CachedValue<V> next = new CachedValue<>(value, expiry.update(now, current.expiresAt()), version(), now);
            if (swap(key, current, next, now)) {
                listeners.awaitWrite(next.version());
                statistics.hits(1);
                statistics.puts(1);
                statistics.getTime(start);
                statistics.putTime(start);
                return current;
            }
        }
        throw contended(key);
    }

    @Override
    public void removeAll(Set<? extends K> keys) {
        checkOpen();
        requireNoNull(keys);
        removeKeys(new ArrayList<>(keys));
    }

    /** Removes every entry, one by one: the cache writer and the listeners hear of each. */
    @Override
    public void removeAll() {
        checkOpen();
        List<K> keys = new ArrayList<>();
        legio(() -> {
            for (Map.Entry<K, CachedValue<V>> e : map.entrySet()) keys.add(e.getKey());
            return null;
        });
        removeKeys(keys);
    }

    private void removeKeys(List<K> keys) {
        long start = statistics.start();
        Set<K> toRemove = new HashSet<>(keys);
        CacheWriterException failed = null;
        if (writer != null && !toRemove.isEmpty()) {
            List<Object> batch = new ArrayList<>(toRemove);
            try {
                writer.deleteAll(batch);
            } catch (Exception e) {
                failed = e instanceof CacheWriterException w
                        ? w
                        : new CacheWriterException("Exception in CacheWriter", e);
                // what is left in the batch was not deleted
                toRemove.removeAll(batch);
            }
        }
        Map<K, CachedValue<V>> removed = legio(() -> map.removeAll(toRemove)); // one request per member
        long now = now();
        for (CachedValue<V> previous : removed.values()) {
            if (live(previous, now)) {
                statistics.removals(1);
                listeners.awaitRemoval(previous.version());
            }
        }
        statistics.removeTime(start);
        if (failed != null) throw failed;
    }

    /** Empties the cache at once: no cache writer, no listener, no statistics. */
    @Override
    public void clear() {
        checkOpen();
        legio(() -> {
            map.clear();
            return null;
        });
    }

    // ---- entry processors

    @Override
    public <T> T invoke(K key, EntryProcessor<K, V, T> processor, Object... arguments) {
        checkOpen();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(processor, "processor");
        if (writer == null && expiry.rule() != null && serializable(processor, arguments)) {
            try {
                return invokeOnPrimary(key, processor, arguments);
            } catch (CacheException e) {
                if (!classMissing(e)) throw e;
                if (warnedLocalInvoke.compareAndSet(false, true)) {
                    LOG.warn(
                            "Cache {}: the primary cannot read the entry processor {} ({}); it runs in the"
                                    + " calling JVM, committed by compare-and-set",
                            name,
                            processor.getClass().getName(),
                            e.getCause() == null ? e.getMessage() : e.getCause().getMessage());
                }
            }
        }
        return invokeHere(key, processor, arguments);
    }

    private static boolean serializable(Object processor, Object[] arguments) {
        if (!(processor instanceof Serializable)) return false;
        if (arguments == null) return true;
        for (Object a : arguments) {
            if (a != null && !(a instanceof Serializable)) return false;
        }
        return true;
    }

    /**
     * Whether the primary could not read the processor: it never ran. Legio then throws "The entry
     * processor failed" with the deserialization error as cause; any other failure, a value the
     * primary or this JVM could not read included, may come after the processor ran.
     */
    private static boolean classMissing(CacheException e) {
        return e.getCause() instanceof LegioException legio
                && !(legio instanceof UnknownOutcomeException)
                && legio.getMessage() != null
                && legio.getMessage().startsWith("The entry processor failed")
                && (legio.getCause() instanceof InvalidClassException
                        || legio.getCause() instanceof ClassNotFoundException
                        || legio.getCause() instanceof NoClassDefFoundError);
    }

    @SuppressWarnings("unchecked")
    private <T> T invokeOnPrimary(K key, EntryProcessor<K, V, T> processor, Object[] arguments) {
        long start = statistics.start();
        long version = version();
        boolean preloaded = false;
        V preloadedValue = null;
        InvokeResult result;
        while (true) {
            PrimaryInvoke<K, V> task = new PrimaryInvoke<>(
                    processor, arguments, expiry.rule(), version, readThrough(), preloaded, preloadedValue);
            result = legio(() -> map.executeOnKey(key, task));
            if (!result.needLoad()) break;
            preloadedValue = load(key);
            preloaded = true;
        }
        if (result.hit()) statistics.hits(1);
        else statistics.misses(1);
        statistics.getTime(start);
        if (result.failure() != null) {
            Throwable failure = result.failure().rebuild(manager.getClassLoader());
            if (failure instanceof RuntimeException e) throw e;
            if (failure instanceof Error e) throw e;
            throw new EntryProcessorException(failure);
        }
        switch (result.op()) {
            case CREATE, UPDATE -> {
                if (result.writtenVersion() != 0) {
                    statistics.puts(1);
                    statistics.putTime(start);
                }
            }
            case REMOVE -> {
                if (result.removedVersion() != 0) {
                    statistics.removals(1);
                    statistics.removeTime(start);
                }
            }
            default -> {}
        }
        if (result.writtenVersion() != 0) listeners.awaitWrite(result.writtenVersion());
        if (result.removedVersion() != 0) listeners.awaitRemoval(result.removedVersion());
        return (T) result.result();
    }

    private <T> T invokeHere(K key, EntryProcessor<K, V, T> processor, Object[] arguments) {
        long start = statistics.start();
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            long now = now();
            CachedValue<V> current = read(key);
            boolean hit = live(current, now);
            Function<K, V> reader = readThrough() ? this::load : null;
            EntryState<K, V> entry = new EntryState<>(key, hit ? current.value() : null, reader);
            T result;
            try {
                result = processor.process(entry, arguments);
            } catch (CacheException e) {
                throw e;
            } catch (Exception e) {
                throw new EntryProcessorException(e);
            }
            CachedValue<V> next = null;
            switch (entry.operation()) {
                case NONE -> {}
                case ACCESS -> touch(key, current, now);
                case CREATE, LOAD -> {
                    if (entry.operation() == EntryState.Operation.CREATE) write(key, entry.value());
                    long at = expiry.creation(now);
                    if (at > now) {
                        next = new CachedValue<>(entry.value(), at, version(), now);
                        if (!swap(key, current, next, now)) continue;
                    }
                }
                case UPDATE -> {
                    write(key, entry.value());
                    next = new CachedValue<>(entry.value(), expiry.update(now, current.expiresAt()), version(), now);
                    if (!swap(key, current, next, now)) continue;
                }
                case REMOVE -> {
                    delete(key);
                    if (hit && !swap(key, current, null, now)) continue;
                }
            }
            if (hit) statistics.hits(1);
            else statistics.misses(1);
            statistics.getTime(start);
            switch (entry.operation()) {
                case CREATE, UPDATE -> {
                    if (next != null) {
                        statistics.puts(1);
                        statistics.putTime(start);
                    }
                }
                case REMOVE -> {
                    if (hit) {
                        statistics.removals(1);
                        statistics.removeTime(start);
                        listeners.awaitRemoval(current.version());
                    }
                }
                default -> {}
            }
            if (next != null) listeners.awaitWrite(next.version());
            return result;
        }
        throw contended(key);
    }

    @Override
    public <T> Map<K, EntryProcessorResult<T>> invokeAll(
            Set<? extends K> keys, EntryProcessor<K, V, T> processor, Object... arguments) {
        checkOpen();
        requireNoNull(keys);
        Objects.requireNonNull(processor, "processor");
        Map<K, EntryProcessorResult<T>> results = new HashMap<>();
        for (K key : keys) {
            try {
                T result = invoke(key, processor, arguments);
                if (result != null) results.put(key, () -> result);
            } catch (Exception e) {
                EntryProcessorException failure =
                        e instanceof EntryProcessorException p ? p : new EntryProcessorException(e);
                results.put(key, () -> {
                    throw failure;
                });
            }
        }
        return results;
    }

    // ---- iteration

    /**
     * Iterates over the live entries, read page by page from the members; each one is a read for
     * the statistics and the expiry policy. Removing through the iterator removes from the cache.
     */
    @Override
    public Iterator<Cache.Entry<K, V>> iterator() {
        checkOpen();
        long now = now();
        Iterator<Map.Entry<K, CachedValue<V>>> stored =
                legio(() -> map.entrySet().iterator());
        return new Iterator<>() {
            private Map.Entry<K, CachedValue<V>> next;
            private K lastKey;
            private CachedValue<V> lastValue;

            @Override
            public boolean hasNext() {
                while (next == null && legio(stored::hasNext)) {
                    Map.Entry<K, CachedValue<V>> e = legio(stored::next);
                    if (e.getValue() != null && e.getValue().liveAt(now)) next = e;
                }
                return next != null;
            }

            @Override
            public Cache.Entry<K, V> next() {
                if (!hasNext()) throw new NoSuchElementException();
                lastKey = next.getKey();
                lastValue = touch(lastKey, next.getValue(), now());
                next = null;
                statistics.hits(1);
                return new LegioCacheEntry<>(lastKey, lastValue.value());
            }

            @Override
            public void remove() {
                if (lastKey == null) throw new IllegalStateException("next() first");
                checkOpen();
                long start = statistics.start();
                delete(lastKey);
                K key = lastKey;
                CachedValue<V> value = lastValue;
                lastKey = null;
                lastValue = null;
                if (legio(() -> map.remove(key, value))) {
                    statistics.removals(1);
                    statistics.removeTime(start);
                    listeners.awaitRemoval(value.version());
                }
            }
        };
    }

    // ---- listeners

    @Override
    public void registerCacheEntryListener(CacheEntryListenerConfiguration<K, V> listener) {
        checkOpen();
        Objects.requireNonNull(listener, "listener");
        synchronized (configuration) {
            for (CacheEntryListenerConfiguration<K, V> known : configuration.getCacheEntryListenerConfigurations()) {
                if (known.equals(listener)) {
                    throw new IllegalArgumentException("Listener already registered: " + listener);
                }
            }
            configuration.addCacheEntryListenerConfiguration(listener);
            listeners.add(listener);
        }
    }

    @Override
    public void deregisterCacheEntryListener(CacheEntryListenerConfiguration<K, V> listener) {
        checkOpen();
        Objects.requireNonNull(listener, "listener");
        synchronized (configuration) {
            configuration.removeCacheEntryListenerConfiguration(listener);
            listeners.remove(listener);
        }
    }

    // ---- the cache itself

    @Override
    public String getName() {
        return name;
    }

    @Override
    public CacheManager getCacheManager() {
        return manager;
    }

    @Override
    public <C extends Configuration<K, V>> C getConfiguration(Class<C> type) {
        if (type.isInstance(configuration)) return type.cast(configuration);
        throw new IllegalArgumentException("The configuration of a Legio cache is not a " + type.getName());
    }

    /**
     * Unwraps to this cache, to its Legio map ({@code LegioMap<K, CachedValue<V>>}) or to the Legio
     * node it runs on.
     */
    @Override
    public <T> T unwrap(Class<T> type) {
        if (type.isInstance(this)) return type.cast(this);
        if (type == LegioMap.class) return type.cast(map);
        if (type == LegioNode.class) return type.cast(manager.legio());
        throw new IllegalArgumentException("A Legio cache does not unwrap to " + type.getName());
    }

    /**
     * Closes this cache object; its entries stay in the cluster ({@link CacheManager#destroyCache} drops them).
     * A background {@link #loadAll} still running stops at its next step, and the close waits for it, up to
     * 10 seconds, before closing the loader. A load calling close does not wait for itself. Loads
     * returning after close cannot start a map write.
     */
    @Override
    public void close() {
        if (closed) return;
        synchronized (this) {
            if (closed) return;
            closed = true;
        }
        manager.released(this);
        awaitLoads();
        listeners.close();
        closeQuietly(loader);
        closeQuietly(writer);
        closeQuietly(expiry.policy());
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    CompleteConfiguration<K, V> configuration() {
        return configuration;
    }

    Statistics statistics() {
        return statistics;
    }

    Management management() {
        return management;
    }

    LegioMap<K, CachedValue<V>> map() {
        return map;
    }

    void statisticsEnabled(boolean on) {
        configuration.setStatisticsEnabled(on);
        statistics.enabled(on);
    }

    void managementEnabled(boolean on) {
        configuration.setManagementEnabled(on);
    }

    // ---- helpers

    private void checkOpen() {
        if (closed) throw new IllegalStateException("Cache " + name + " is closed");
    }

    private boolean readThrough() {
        return configuration.isReadThrough() && loader != null;
    }

    private static long now() {
        return System.currentTimeMillis();
    }

    private static long version() {
        long v;
        do {
            v = ThreadLocalRandom.current().nextLong();
        } while (v == 0);
        return v;
    }

    private static boolean live(CachedValue<?> value, long now) {
        return value != null && value.liveAt(now);
    }

    private static void requireNoNull(Collection<?> keys) {
        Objects.requireNonNull(keys, "keys");
        for (Object key : keys) Objects.requireNonNull(key, "key");
    }

    private CachedValue<V> read(K key) {
        return legio(() -> map.get(key));
    }

    /** Runs a Legio operation; its failure becomes a {@link CacheException}. */
    private static <T> T legio(Supplier<T> operation) {
        try {
            return operation.get();
        } catch (LegioException e) {
            throw new CacheException(e.getMessage(), e);
        }
    }

    private CacheException contended(K key) {
        return new CacheException(
                "Cache " + name + ": key " + key + " changed " + ATTEMPTS + " times while it was written");
    }

    /**
     * Stores {@code next} where the map holds {@code current} ({@code null}: nothing), or removes
     * the entry when {@code next} is {@code null}; false when the entry changed meanwhile.
     */
    private boolean swap(K key, CachedValue<V> current, CachedValue<V> next, long now) {
        if (next == null) return current == null || legio(() -> map.remove(key, current));
        java.time.Duration ttl = ExpiryRule.ttl(next.expiresAt(), now);
        if (current == null) return legio(() -> map.putIfAbsent(key, next, ttl)) == null;
        return legio(() -> map.replace(key, current, next, ttl));
    }

    /** Applies the expiry policy's access duration to a value just read; returns what the map holds. */
    private CachedValue<V> touch(K key, CachedValue<V> current, long now) {
        long at = expiry.access(now, current.expiresAt());
        if (at == current.expiresAt()) return current;
        CachedValue<V> touched = current.withExpiresAt(at);
        try {
            return swap(key, current, touched, now) ? touched : current;
        } catch (CacheException e) {
            LOG.debug("The expiry of a read entry was not updated");
            return current;
        }
    }

    /**
     * Writes {@code value}, as a creation or an update by the expiry policy, without the cache
     * writer; returns the live value it replaced. With {@code replace} false, leaves a live value.
     */
    private CachedValue<V> upsert(K key, V value, boolean replace) {
        return upsert(key, value, replace, false);
    }

    private CachedValue<V> upsert(K key, V value, boolean replace, boolean loaded) {
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            long now = now();
            CachedValue<V> current = read(key);
            boolean live = live(current, now);
            if (live && !replace) return current;
            long at = live ? expiry.update(now, current.expiresAt()) : expiry.creation(now);
            if (!live && at <= now) return null; // expired at once: not stored
            CachedValue<V> next = new CachedValue<>(value, at, version(), now);
            boolean written = loaded
                    ? manager.commitLoad(this, () -> swap(key, current, next, now))
                    : swap(key, current, next, now);
            if (written) {
                if (replace) statistics.puts(1);
                listeners.awaitWrite(next.version());
                return live ? current : null;
            }
        }
        throw contended(key);
    }

    /**
     * Stores a value the loader gave, as a creation, without the cache writer, unless a live value is
     * there by now (written while the loader ran): that one stays. Returns the value the cache
     * holds for the key afterwards, {@code value} or the newer one; {@code null} when {@code value}
     * expired at once.
     */
    private V storeLoaded(K key, V value) {
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            long now = now();
            CachedValue<V> current = read(key);
            if (live(current, now)) return current.value();
            long at = expiry.creation(now);
            if (at <= now) return null;
            CachedValue<V> next = new CachedValue<>(value, at, version(), now);
            if (manager.commitLoad(this, () -> swap(key, current, next, now))) {
                listeners.awaitWrite(next.version());
                return value;
            }
        }
        throw contended(key);
    }

    private V load(K key) {
        try {
            return loader.load(key);
        } catch (CacheLoaderException e) {
            throw e;
        } catch (Exception e) {
            throw new CacheLoaderException("Exception in CacheLoader", e);
        }
    }

    private Map<K, V> loadAll(List<K> keys) {
        try {
            Map<K, V> loaded = loader.loadAll(keys);
            return loaded == null ? Map.of() : loaded;
        } catch (CacheLoaderException e) {
            throw e;
        } catch (Exception e) {
            throw new CacheLoaderException("Exception in CacheLoader", e);
        }
    }

    private void write(K key, V value) {
        if (writer == null) return;
        try {
            writer.write(new LegioCacheEntry<>(key, value));
        } catch (CacheWriterException e) {
            throw e;
        } catch (Exception e) {
            throw new CacheWriterException("Exception in CacheWriter", e);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void writeAll(List<Cache.Entry<? extends K, ? extends V>> batch) throws Exception {
        ((CacheWriter) writer).writeAll((Collection) batch);
    }

    private void delete(K key) {
        if (writer == null) return;
        try {
            writer.delete(key);
        } catch (CacheWriterException e) {
            throw e;
        } catch (Exception e) {
            throw new CacheWriterException("Exception in CacheWriter", e);
        }
    }

    private void awaitLoads() {
        long deadline = System.nanoTime() + LOAD_STOP_TIMEOUT.toNanos();
        for (Thread load : loads) {
            // a loader or a completion listener may close the cache from the load itself
            if (load == Thread.currentThread()) continue;
            try {
                if (!load.join(Duration.ofNanos(Math.max(1, deadline - System.nanoTime())))) {
                    LOG.warn(
                            "Cache {}: a loadAll still runs {} s after the close; its loader is closed under it",
                            name,
                            LOAD_STOP_TIMEOUT.toSeconds());
                    return;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private void closeQuietly(Object resource) {
        if (resource instanceof Closeable closeable) {
            try {
                closeable.close();
            } catch (Exception e) {
                LOG.warn("Cache {}: closing {} failed", name, resource, e);
            }
        }
    }

    @Override
    public String toString() {
        return "LegioCache[" + name + " on " + manager.getURI() + "]";
    }
}
