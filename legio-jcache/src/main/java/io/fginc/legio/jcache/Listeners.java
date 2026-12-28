package io.fginc.legio.jcache;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.EntryListener;
import io.fginc.legio.EventsLost;
import io.fginc.legio.LegioMap;
import io.fginc.legio.ListenerRegistration;
import java.io.Closeable;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.cache.CacheException;
import javax.cache.configuration.CacheEntryListenerConfiguration;
import javax.cache.event.CacheEntryCreatedListener;
import javax.cache.event.CacheEntryEvent;
import javax.cache.event.CacheEntryEventFilter;
import javax.cache.event.CacheEntryExpiredListener;
import javax.cache.event.CacheEntryListener;
import javax.cache.event.CacheEntryListenerException;
import javax.cache.event.CacheEntryRemovedListener;
import javax.cache.event.CacheEntryUpdatedListener;
import javax.cache.event.EventType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The listeners of one {@link LegioCache} object. One Legio listener on the map, opened with the
 * first registration, turns the map's events into JCache events:
 *
 * <ul>
 *   <li>a value stored for an absent key: created;</li>
 *   <li>a new value (a new version): updated, or expired then created when the old value had
 *       expired before the write;</li>
 *   <li>the same version with another expiry (a read that touched it): nothing;</li>
 *   <li>a removal: removed; an expiry: expired; an eviction: nothing.</li>
 * </ul>
 *
 * <p>Synchronous listeners run on the Legio listener's thread; the operation of this cache object
 * that caused the event waits until they ran ({@link #awaitWrite}, {@link #awaitRemoval}), and gets
 * what they threw. Asynchronous ones run one event at a time on their own virtual thread.
 */
final class Listeners<K, V> implements EntryListener<K, CachedValue<V>> {

    private static final Logger LOG = LoggerFactory.getLogger(Listeners.class);

    /** How long an operation waits for its synchronous listeners. */
    private static final long WAIT_SECONDS = 10;

    /** Dispatched events nobody waited for yet, kept for an operation that asks just after. */
    private static final int RECENT = 65_536;

    private static final Throwable DONE = new Throwable("done", null, false, false) {};

    private record Token(long version, boolean removal) {}

    private record Registration<K, V>(
            CacheEntryListenerConfiguration<K, V> configuration,
            CacheEntryListener<? super K, ? super V> listener,
            CacheEntryEventFilter<? super K, ? super V> filter,
            ExecutorService executor) {

        boolean synchronous() {
            return executor == null;
        }
    }

    private final LegioCache<K, V> cache;
    private final LegioMap<K, CachedValue<V>> map;
    private final List<Registration<K, V>> registrations = new CopyOnWriteArrayList<>();
    private final Object lock = new Object();
    private final Map<Token, CompletableFuture<Void>> pending = new HashMap<>();
    private final Map<Token, Throwable> recent = new LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Token, Throwable> eldest) {
            return size() > RECENT;
        }
    };
    private ListenerRegistration subscription;
    private volatile boolean synchronous;

    Listeners(LegioCache<K, V> cache, LegioMap<K, CachedValue<V>> map) {
        this.cache = cache;
        this.map = map;
    }

    void add(CacheEntryListenerConfiguration<K, V> configuration) {
        CacheEntryListener<? super K, ? super V> listener =
                configuration.getCacheEntryListenerFactory().create();
        CacheEntryEventFilter<? super K, ? super V> filter = configuration.getCacheEntryEventFilterFactory() == null
                ? null
                : configuration.getCacheEntryEventFilterFactory().create();
        ExecutorService executor = configuration.isSynchronous()
                ? null
                : Executors.newSingleThreadExecutor(Thread.ofVirtual()
                        .name("legio-jcache-listener-" + cache.getName())
                        .factory());
        synchronized (lock) {
            if (subscription == null) {
                try {
                    subscription = map.addEntryListener(this, true);
                } catch (RuntimeException e) {
                    if (executor != null) executor.shutdownNow();
                    throw new CacheException("Cannot listen to cache " + cache.getName(), e);
                }
            }
            registrations.add(new Registration<>(configuration, listener, filter, executor));
            synchronous = registrations.stream().anyMatch(Registration::synchronous);
        }
    }

    void remove(CacheEntryListenerConfiguration<K, V> configuration) {
        synchronized (lock) {
            for (Registration<K, V> r : registrations) {
                if (r.configuration().equals(configuration)) {
                    registrations.remove(r);
                    stop(r);
                }
            }
            synchronous = registrations.stream().anyMatch(Registration::synchronous);
        }
    }

    /** Whether an operation of this cache object waits for its listeners. */
    boolean synchronous() {
        return synchronous;
    }

    void close() {
        ListenerRegistration closing;
        synchronized (lock) {
            closing = subscription;
            subscription = null;
            for (Registration<K, V> r : registrations) stop(r);
            registrations.clear();
            synchronous = false;
            pending.values().forEach(f -> f.complete(null));
            pending.clear();
        }
        if (closing != null) closing.close();
    }

    private void stop(Registration<K, V> r) {
        if (r.executor() != null) r.executor().shutdown();
        if (r.listener() instanceof Closeable closeable) {
            try {
                closeable.close();
            } catch (Exception e) {
                LOG.warn("Cache {}: closing listener {} failed", cache.getName(), r.listener(), e);
            }
        }
    }

    /** Waits until the synchronous listeners heard of the write of {@code version}. */
    void awaitWrite(long version) {
        await(new Token(version, false));
    }

    /** Waits until the synchronous listeners heard of the removal of {@code version}. */
    void awaitRemoval(long version) {
        await(new Token(version, true));
    }

    private void await(Token token) {
        if (!synchronous) return;
        CompletableFuture<Void> done;
        synchronized (lock) {
            Throwable failure = recent.remove(token);
            if (failure != null) {
                rethrow(failure);
                return;
            }
            done = pending.computeIfAbsent(token, t -> new CompletableFuture<>());
        }
        try {
            done.get(WAIT_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            rethrow(e.getCause());
        } catch (TimeoutException e) {
            synchronized (lock) {
                pending.remove(token);
            }
            LOG.warn(
                    "Cache {}: the event of a change did not reach the synchronous listeners within {} s",
                    cache.getName(),
                    WAIT_SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CacheException("Interrupted while the listeners ran", e);
        }
    }

    private static void rethrow(Throwable failure) {
        if (failure == DONE) return;
        if (failure instanceof Error e) throw e;
        if (failure instanceof CacheEntryListenerException e) throw e;
        throw new CacheEntryListenerException(failure);
    }

    private void resolve(Token token, Throwable failure) {
        CompletableFuture<Void> waiting;
        synchronized (lock) {
            waiting = pending.remove(token);
            if (waiting == null) {
                recent.put(token, failure == null ? DONE : failure);
                return;
            }
        }
        if (failure == null) waiting.complete(null);
        else waiting.completeExceptionally(failure);
    }

    @Override
    public void onEvent(EntryEvent<K, CachedValue<V>> event) {
        K key = event.key();
        CachedValue<V> before = event.oldValue();
        CachedValue<V> after = event.newValue();
        switch (event.type()) {
            case ADDED -> {
                if (after == null) return;
                Throwable failure = dispatch(EventType.CREATED, key, after.value(), null, false);
                resolve(new Token(after.version(), false), failure);
            }
            case UPDATED -> {
                if (after == null) return;
                if (before != null && before.version() == after.version()) return; // a read touched it
                Throwable failure;
                if (before == null) {
                    failure = dispatch(EventType.CREATED, key, after.value(), null, false);
                } else if (!before.liveAt(after.writtenAt())) {
                    Throwable expired = dispatch(EventType.EXPIRED, key, before.value(), before.value(), true);
                    Throwable created = dispatch(EventType.CREATED, key, after.value(), null, false);
                    failure = expired != null ? expired : created;
                } else {
                    failure = dispatch(EventType.UPDATED, key, after.value(), before.value(), true);
                }
                resolve(new Token(after.version(), false), failure);
            }
            case REMOVED -> {
                if (before == null) return;
                Throwable failure = dispatch(EventType.REMOVED, key, before.value(), before.value(), true);
                resolve(new Token(before.version(), true), failure);
            }
            case EXPIRED -> {
                if (before != null) dispatch(EventType.EXPIRED, key, before.value(), before.value(), true);
            }
            case EVICTED -> {}
        }
    }

    @Override
    public void onLost(EventsLost lost) {
        LOG.warn("Cache {}: listeners missed events ({})", cache.getName(), lost);
    }

    /** Gives the event to each listener that wants it; returns what a synchronous one threw. */
    private Throwable dispatch(EventType type, K key, V value, V oldValue, boolean oldValueAvailable) {
        CacheEvent<K, V> event = new CacheEvent<>(cache, type, key, value, oldValue, oldValueAvailable);
        Throwable failure = null;
        for (Registration<K, V> r : registrations) {
            if (!wants(r.listener(), type)) continue;
            if (r.synchronous()) {
                try {
                    deliver(r, event);
                } catch (Throwable t) {
                    if (failure == null) failure = t;
                }
            } else {
                try {
                    r.executor().execute(() -> {
                        try {
                            deliver(r, event);
                        } catch (Throwable t) {
                            LOG.warn("Cache {}: listener {} failed on {}", cache.getName(), r.listener(), event, t);
                        }
                    });
                } catch (java.util.concurrent.RejectedExecutionException closed) {
                    // deregistered meanwhile
                }
            }
        }
        return failure;
    }

    private static boolean wants(CacheEntryListener<?, ?> listener, EventType type) {
        return switch (type) {
            case CREATED -> listener instanceof CacheEntryCreatedListener;
            case UPDATED -> listener instanceof CacheEntryUpdatedListener;
            case REMOVED -> listener instanceof CacheEntryRemovedListener;
            case EXPIRED -> listener instanceof CacheEntryExpiredListener;
        };
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static <K, V> void deliver(Registration<K, V> r, CacheEvent<K, V> event) {
        if (r.filter() != null && !((CacheEntryEventFilter) r.filter()).evaluate(event)) return;
        List<CacheEntryEvent<? extends K, ? extends V>> one = List.of(event);
        Iterable raw = one;
        switch (event.getEventType()) {
            case CREATED -> ((CacheEntryCreatedListener) r.listener()).onCreated(raw);
            case UPDATED -> ((CacheEntryUpdatedListener) r.listener()).onUpdated(raw);
            case REMOVED -> ((CacheEntryRemovedListener) r.listener()).onRemoved(raw);
            case EXPIRED -> ((CacheEntryExpiredListener) r.listener()).onExpired(raw);
        }
    }
}
