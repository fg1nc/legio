package io.fginc.legio.nearcache;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EvictionPolicy;
import io.fginc.legio.spi.NearCacheProvider.*;
import java.time.Duration;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

/**
 * The near cache of one map in this JVM: serialized keys to the serialized values read from their
 * primaries, as the data layer returns them (sealed for an encrypted map).
 *
 * <p><b>Reading.</b> A key not cached gets a <em>reservation</em> before its read leaves; the value
 * read is kept only if the reservation is still in place when it comes back. Every invalidation
 * removes what the key holds, reservation included: an invalidation that overtakes the read's
 * answer (a write just after the read, announced before the answer arrived) is never undone.
 *
 * <p><b>Invalidating.</b> The map-wide subscription drops each key a primary changes, and every
 * entry of a partition whose stream shows a gap, a lost write or a clear ({@link Invalidations}).
 * Writes through this JVM drop their key before they leave and when they return. The subscription
 * starts at the first read; until it is registered by every data member, reads go to the
 * primaries and nothing is cached.
 *
 * <p><b>Segments.</b> The entries are kept by partition, each partition behind its own lock: reads of
 * different partitions do not wait for one another, and forgetting a partition costs only what it
 * holds. Within a partition, entries are kept in access order. {@code maxSize} counts the whole map:
 * past it, LRU evicts the eldest entry of the partition just filled, another policy chooses among
 * its {@value #SAMPLE} eldest; a partition left with only the new entry takes one from the next
 * partition that has some. The order is therefore kept per partition, not across the map.
 */
final class NearCache implements Cache, Invalidations {

    private static final System.Logger LOG = System.getLogger(NearCache.class.getName());

    /** Entries a policy other than LRU compares to choose the one to evict. */
    static final int SAMPLE = 16;

    /** Delay before subscribing again after a failure. */
    static final Duration RETRY = Duration.ofSeconds(10);

    /** Heap counted per entry beyond its bytes: map node, slot, key and arrays. */
    private static final int OVERHEAD = 96;

    private final String map;
    private final Settings config;
    private final Source source;
    private final Clock clock;
    private final long ttl;
    private final long maxIdle;

    /** The entries of each partition that has had some. */
    private final ConcurrentHashMap<Integer, Segment> segments = new ConcurrentHashMap<>();

    /** Filled entries over every segment; changed under the lock of the segment concerned. */
    private final AtomicInteger size = new AtomicInteger();

    private final AtomicLong bytes = new AtomicLong();
    private final LongAdder hits = new LongAdder();
    private final LongAdder misses = new LongAdder();
    private final LongAdder invalidations = new LongAdder();
    private final LongAdder resets = new LongAdder();
    private final LongAdder evictions = new LongAdder();
    private final LongAdder expirations = new LongAdder();

    private final Object subscribing = new Object();
    private volatile AutoCloseable subscription;
    private volatile long retryAt;
    private volatile boolean closed;

    NearCache(String map, Settings config, Source source, Clock clock) {
        this.map = map;
        this.config = config;
        this.source = source;
        this.clock = clock;
        this.ttl = millis(config.timeToLive());
        this.maxIdle = millis(config.maxIdle());
    }

    private static long millis(Duration d) {
        return d.isZero() ? 0 : Math.max(1, TimeUnit.MILLISECONDS.convert(d));
    }

    private Segment segment(int partition) {
        Segment segment = segments.get(partition);
        return segment != null ? segment : segments.computeIfAbsent(partition, p -> new Segment());
    }

    /** A {@code Get} or {@code ContainsKey} at the default level or {@code ONE}. */
    @Override
    public Read read(byte[] key, boolean contains, Supplier<Read> load) {
        Key k = new Key(key);
        long now = clock.millis();
        Segment segment = segment(source.partitionOf(key));
        Read cached = cached(segment, k, contains, now);
        if (cached != null) {
            return cached;
        }
        Slot reservation = contains || !subscribed() ? null : segment.reserve(k, now);
        if (reservation == null) {
            return load.get();
        }
        Read result;
        try {
            result = load.get();
        } catch (RuntimeException | Error e) {
            segment.release(k, reservation);
            throw e;
        }
        if (segment.keep(k, reservation, result)) {
            evictBeyondMaxSize(segment);
        }
        return result;
    }

    @Override
    public CompletableFuture<Read> readAsync(byte[] key, boolean contains, Supplier<CompletableFuture<Read>> load) {
        Key k = new Key(key);
        long now = clock.millis();
        Segment segment = segment(source.partitionOf(key));
        Read cached = cached(segment, k, contains, now);
        if (cached != null) {
            return CompletableFuture.completedFuture(cached);
        }
        Slot reservation = contains || !subscribed() ? null : segment.reserve(k, now);
        if (reservation == null) {
            return load.get();
        }
        CompletableFuture<Read> loading;
        try {
            loading = load.get();
        } catch (RuntimeException | Error e) {
            segment.release(k, reservation);
            throw e;
        }
        return loading.whenComplete((result, failure) -> {
            if (failure != null) {
                segment.release(k, reservation);
            } else if (segment.keep(k, reservation, result)) {
                evictBeyondMaxSize(segment);
            }
        });
    }

    /** What the cache answers, counted as a hit; {@code null} for a read that must leave, counted as a miss. */
    private Read cached(Segment segment, Key k, boolean contains, long now) {
        synchronized (segment) {
            Slot s = segment.entries.get(k);
            if (s != null && !s.pending()) {
                if (expired(s, now)) {
                    segment.drop(k);
                    expirations.increment();
                } else {
                    s.lastRead = now;
                    s.hits++;
                    hits.increment();
                    return new Read(contains ? null : s.value, s.value != null, 0, 0);
                }
            }
        }
        misses.increment();
        return null;
    }

    /** Evicts while the map holds more than {@code maxSize}: from {@code filled} first, then the others in turn. */
    private void evictBeyondMaxSize(Segment filled) {
        Iterator<Segment> others = null;
        Segment from = filled;
        while (size.get() > config.maxSize()) {
            if (from.evictOne(from == filled)) {
                continue;
            }
            if (others == null) {
                others = segments.values().iterator();
            }
            if (!others.hasNext()) {
                return; // only reads still out: nothing to evict
            }
            from = others.next();
        }
    }

    private boolean expired(Slot s, long now) {
        return now >= s.expiresAt || (maxIdle > 0 && now - s.lastRead >= maxIdle);
    }

    // A racing read may refill the cache while the primary processes the write.
    // Even a failed call can have committed, so repeat the invalidation on close.
    @Override
    public Write writing(Keys keys) {
        keys.forEach(this::invalidate);
        return () -> keys.forEach(this::invalidate);
    }

    @Override
    public Write writingAll() {
        resetAll();
        return this::resetAll;
    }

    /** The key changed: forgets it, and the value of any read of it still out. */
    @Override
    public void invalidate(byte[] key) {
        Segment segment = segments.get(source.partitionOf(key));
        if (segment == null) {
            return;
        }
        synchronized (segment) {
            Slot s = segment.drop(new Key(key));
            if (s != null && !s.pending()) {
                invalidations.increment();
            }
        }
    }

    /**
     * Forgets every key of the partition, and the reads of them still out; from now on, answers of
     * primaries older than {@code epoch} are not kept.
     */
    @Override
    public void reset(int partition, long epoch) {
        Segment segment = segment(partition);
        synchronized (segment) {
            segment.epoch = Math.max(segment.epoch, epoch);
            segment.clear();
        }
        resets.increment();
    }

    /** Forgets everything: a clear or a change of many entries made through this JVM. */
    @Override
    public void resetAll() {
        resets.increment();
        for (Segment segment : segments.values()) {
            synchronized (segment) {
                segment.clear();
            }
        }
    }

    @Override
    public Stats stats() {
        int entries = size.get();
        return new Stats(
                entries,
                bytes.get() + (long) entries * OVERHEAD,
                hits.sum(),
                misses.sum(),
                invalidations.sum(),
                resets.sum(),
                evictions.sum(),
                expirations.sum());
    }

    /** Whether invalidations reach this JVM; subscribes on first use, again later after a failure. */
    private boolean subscribed() {
        if (!config.invalidateOnChange()) {
            return true;
        }
        if (subscription != null) {
            return true;
        }
        if (closed || clock.millis() < retryAt) {
            return false;
        }
        synchronized (subscribing) {
            if (subscription == null && !closed && clock.millis() >= retryAt) {
                try {
                    subscription = source.subscribe(this);
                } catch (LegioException e) {
                    retryAt = clock.millis() + RETRY.toMillis();
                    LOG.log(
                            System.Logger.Level.WARNING,
                            "Near cache of map '" + map + "' disabled for " + RETRY.toSeconds()
                                    + " s, reads go to the primaries: " + e.getMessage());
                }
            }
            return subscription != null;
        }
    }

    /** Stops caching; the subscription goes with the node. */
    @Override
    public void close() {
        closed = true;
        resetAll();
    }

    /** The entries of one partition, in access order; every field guarded by the segment itself. */
    private final class Segment {
        final LinkedHashMap<Key, Slot> entries = new LinkedHashMap<>(16, 0.75f, true);
        /** The epoch the partition's stream stands in, as the subscription last said. */
        long epoch;
        /** Filled entries. */
        int count;

        /** The place of a read about to leave; {@code null} when another one already holds it. */
        synchronized Slot reserve(Key k, long now) {
            Slot reservation = new Slot(now);
            return entries.putIfAbsent(k, reservation) == null ? reservation : null;
        }

        /** Gives up the place of a read that failed. */
        synchronized void release(Key k, Slot reservation) {
            entries.remove(k, reservation);
        }

        /**
         * Fills the reservation with the value read, if no invalidation came in between and the
         * primary that answered is not older than the one the stream follows; whether it was kept.
         */
        synchronized boolean keep(Key k, Slot reservation, Read result) {
            if (entries.get(k) != reservation) {
                return false; // invalidated while the read was out: the value may be outdated
            }
            byte[] value = result.value();
            if (result.epoch() != 0 && result.epoch() < epoch) {
                // An earlier primary answered (its table lagged): later writes may be announced only
                // by the stream of the current one, already past.
                entries.remove(k);
                return false;
            }
            if (value == null && !config.cacheMisses()) {
                entries.remove(k);
                return false;
            }
            // Start the primary's bound at request time, so neither clock skew nor a slow
            // response extends it. A remembered miss has no entry lifetime.
            long bound = value == null ? Long.MAX_VALUE : result.cacheMillis();
            long age = ttl == 0 ? bound : Math.min(ttl, bound);
            long start = reservation.lastRead;
            reservation.expiresAt = start + Math.min(age, Long.MAX_VALUE - start);
            if (bound <= 0 || expired(reservation, clock.millis())) {
                entries.remove(k);
                return false;
            }
            reservation.value = value;
            reservation.filled = true;
            reservation.bytes = k.bytes.length + (value == null ? 0 : value.length);
            count++;
            size.incrementAndGet();
            bytes.addAndGet(reservation.bytes);
            return true;
        }

        /**
         * Evicts one filled entry as the policy chooses; {@code false} when there is none to take.
         * {@code spareNewest}: the entry just filled stays when it is the segment's only one.
         */
        synchronized boolean evictOne(boolean spareNewest) {
            if (count == 0 || (spareNewest && count == 1)) {
                return false;
            }
            EvictionPolicy policy = config.evictionPolicy();
            Map.Entry<Key, Slot> victim = null;
            int sampled = 0;
            for (Map.Entry<Key, Slot> e : entries.entrySet()) {
                if (e.getValue().pending()) {
                    continue;
                }
                if (victim == null
                        || policy.compare(
                                        e.getValue().access(), victim.getValue().access())
                                < 0) {
                    victim = e;
                }
                if (policy == EvictionPolicy.LRU || ++sampled == SAMPLE) {
                    break;
                }
            }
            drop(victim.getKey());
            evictions.increment();
            return true;
        }

        /** Removes the key's slot; caller holds the segment. */
        Slot drop(Key k) {
            Slot s = entries.remove(k);
            if (s != null && !s.pending()) {
                count--;
                size.decrementAndGet();
                bytes.addAndGet(-s.bytes);
            }
            return s;
        }

        /** Removes every slot; caller holds the segment. */
        void clear() {
            long freed = 0;
            for (Slot s : entries.values()) {
                if (!s.pending()) {
                    freed += s.bytes;
                }
            }
            size.addAndGet(-count);
            bytes.addAndGet(-freed);
            count = 0;
            entries.clear();
        }
    }

    /** A serialized key, compared by content. */
    private static final class Key {
        final byte[] bytes;
        final int hash;

        Key(byte[] bytes) {
            this.bytes = bytes;
            this.hash = Arrays.hashCode(bytes);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Key k && hash == k.hash && Arrays.equals(bytes, k.bytes);
        }

        @Override
        public int hashCode() {
            return hash;
        }
    }

    /** A reservation, then, once filled, a cached value ({@code null}: a remembered miss). Guarded by its segment. */
    private static final class Slot {
        boolean filled;
        byte[] value;
        int bytes;
        /** When the read left, then the time of the latest local hit. */
        long lastRead;
        /** Earlier of the local and primary deadlines, fixed once the read returns. */
        long expiresAt;

        long hits;

        Slot(long cachedAt) {
            this.lastRead = cachedAt;
        }

        boolean pending() {
            return !filled;
        }

        EntryAccess access() {
            return new EntryAccess(lastRead, hits);
        }
    }
}
