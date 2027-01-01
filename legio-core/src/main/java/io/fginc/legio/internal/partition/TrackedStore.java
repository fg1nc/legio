package io.fginc.legio.internal.partition;

import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;

/**
 * A store that keeps the {@link RangeDigests} of each partition up to date, so that the comparison of copies
 * reads no entry while they match, and the {@link KeyOrders} of the maps being read in key order. Every other
 * call goes to the wrapped store unchanged.
 *
 * <p>The digests of a partition exist from its first {@link PartitionScan} on: before it, a write pays
 * nothing. Every change of a partition then goes through {@link #changed} or {@link #forget}, and nothing else
 * touches them. A change made in the wrapped store directly is not seen: {@link #digests} compares the number
 * of entries, and each later scan puts the digests right.
 */
public final class TrackedStore implements PartitionStore {

    private static final System.Logger LOG = System.getLogger(TrackedStore.class.getName());

    private final PartitionStore store;
    /** By partition, under its lock; {@code null}: not known, a scan computes them. */
    private final RangeDigests[] digests;
    /** By partition, under its lock; {@code null}: none is under way. */
    private final PartitionScan[] scans;

    private final AtomicLong corrections = new AtomicLong();
    private final KeyOrders orders;

    public TrackedStore(PartitionStore store, int partitionCount) {
        this.store = store;
        this.orders = new KeyOrders(store);
        this.digests = new RangeDigests[partitionCount];
        this.scans = new PartitionScan[partitionCount];
    }

    /** The keys in order, for the maps being paged. */
    public KeyOrders orders() {
        return orders;
    }

    // ---------------------------------------------------------------- digests, under the partition lock

    /** The {@link RangeDigests#bytes digests} of the partition; {@code null} when a {@link #scan} must compute them. */
    byte[] digests(int partition) {
        RangeDigests known = digests[partition];
        if (known == null) return null;
        long entries = entries(partition);
        if (entries < 0 || entries == known.entries()) return known.bytes();
        corrected(partition);
        digests[partition] = null;
        return null;
    }

    /**
     * Opens a pass over the partition, told of every change until {@link #close}; {@code null} when one is
     * under way.
     */
    PartitionScan scan(int partition, boolean values) {
        if (scans[partition] != null) return null;
        return scans[partition] = new PartitionScan(this, partition, values);
    }

    /** Takes the digests of a scan that read the whole partition, at the instant it ended. */
    void settle(int partition, RangeDigests exact) {
        RangeDigests known = digests[partition];
        if (known != null && !known.matches(exact)) corrected(partition);
        digests[partition] = exact;
    }

    void close(int partition) {
        scans[partition] = null;
    }

    /** Entries of the partition, removal markers included; {@code -1} when the store does not count them. */
    long entries(int partition) {
        long entries = 0;
        for (String map : store.maps(partition)) {
            int removed = store.removedCount(partition, map);
            if (removed < 0) return -1;
            entries += removed + store.liveCount(partition, map);
        }
        return entries;
    }

    /** Times the digests of a partition were not those of its entries. */
    public long corrections() {
        return corrections.get();
    }

    private void corrected(int partition) {
        corrections.incrementAndGet();
        LOG.log(
                System.Logger.Level.WARNING,
                "The digests of partition " + partition + " did not match its entries: computed again");
    }

    private boolean follows(int partition) {
        return digests[partition] != null || scans[partition] != null;
    }

    /** Runs {@code change}, which replaces the entry by {@code now}, and counts it in the digests. */
    private void change(int partition, String map, byte[] key, Versioned now, Runnable change) {
        boolean follows = follows(partition);
        EntryVersion old = follows ? store.version(partition, map, key) : null;
        try {
            change.run();
            orders.changed(partition, map, key, now != null && !now.removed());
        } catch (RuntimeException | Error e) {
            orders.drop(partition, map); // what the store holds now is not known
            if (follows) changed(partition, map, key, old, store.version(partition, map, key));
            throw e;
        }
        if (follows) {
            changed(partition, map, key, old, now == null ? null : EntryVersion.of(new StoredEntry(map, key, now)));
        }
    }

    private void changed(int partition, String map, byte[] key, EntryVersion old, EntryVersion now) {
        if (digests[partition] != null) digests[partition].replace(map, key, old, now);
        if (scans[partition] != null) scans[partition].changed(map, key);
    }

    /** Many entries changed at once: the next comparison computes the digests again. */
    private void forget(int partition) {
        digests[partition] = null;
        if (scans[partition] != null) scans[partition].lost();
    }

    // ---------------------------------------------------------------- the store

    @Override
    public Versioned get(int partition, String map, byte[] key) {
        return store.get(partition, map, key);
    }

    @Override
    public EntryVersion version(int partition, String map, byte[] key) {
        return store.version(partition, map, key);
    }

    @Override
    public void put(int partition, String map, byte[] key, Versioned value) {
        change(partition, map, key, value, () -> store.put(partition, map, key, value));
    }

    @Override
    public void putAfter(int partition, String map, byte[] key, Versioned value, Runnable beforePublish) {
        change(partition, map, key, value, () -> store.putAfter(partition, map, key, value, beforePublish));
    }

    @Override
    public void remove(int partition, String map, byte[] key) {
        change(partition, map, key, null, () -> store.remove(partition, map, key));
    }

    @Override
    public void removeIf(int partition, Predicate<StoredEntry> filter) {
        try {
            store.removeIf(partition, filter);
        } finally {
            forget(partition);
            orders.drop(partition);
        }
    }

    @Override
    public void removeMap(int partition, String map) {
        List<EntryVersion> small = small(partition, map);
        boolean removed = false;
        try {
            store.removeMap(partition, map);
            removed = true;
        } finally {
            orders.drop(partition, map);
            if (small == null || !removed) forget(partition);
            else small.forEach(v -> changed(partition, map, v.key(), v, null));
        }
    }

    /** The entries of a map small enough to take out of the digests one by one; {@code null}: too many. */
    private List<EntryVersion> small(int partition, String map) {
        if (!follows(partition)) return List.of();
        int removed = store.removedCount(partition, map);
        if (removed < 0 || removed + store.liveCount(partition, map) > PartitionScan.STEP) return null;
        List<EntryVersion> entries = new ArrayList<>();
        store.forEachVersion(partition, map, 0, Integer.MAX_VALUE, entries::add);
        return entries;
    }

    @Override
    public void clear(int partition) {
        boolean known = digests[partition] != null;
        boolean cleared = false;
        try {
            store.clear(partition);
            cleared = true;
        } finally {
            orders.drop(partition);
            forget(partition);
            if (known && cleared) digests[partition] = new RangeDigests();
        }
    }

    @Override
    public void forEach(int partition, Consumer<StoredEntry> action) {
        store.forEach(partition, action);
    }

    @Override
    public void forEach(int partition, String map, Consumer<StoredEntry> action) {
        store.forEach(partition, map, action);
    }

    @Override
    public Set<String> maps(int partition) {
        return store.maps(partition);
    }

    @Override
    public void forEachVersion(int partition, Consumer<EntryVersion> action) {
        store.forEachVersion(partition, action);
    }

    @Override
    public long forEachVersion(int partition, String map, long cursor, int limit, Consumer<EntryVersion> action) {
        return store.forEachVersion(partition, map, cursor, limit, action);
    }

    @Override
    public boolean isEmpty(int partition) {
        return store.isEmpty(partition);
    }

    @Override
    public void inBatch(int partition, Runnable writes) {
        store.inBatch(partition, writes);
    }

    @Override
    public CompletableFuture<Void> inGroup(int partition, String map, byte[] key, Runnable writes) {
        return store.inGroup(partition, map, key, writes);
    }

    @Override
    public void touch(int partition, String map, byte[] key, long millis) {
        store.touch(partition, map, key, millis);
    }

    @Override
    public EntryAccess access(int partition, String map, byte[] key) {
        return store.access(partition, map, key);
    }

    @Override
    public int liveCount(int partition, String map) {
        return store.liveCount(partition, map);
    }

    @Override
    public int expiringCount(int partition, String map) {
        return store.expiringCount(partition, map);
    }

    @Override
    public int removedCount(int partition, String map) {
        return store.removedCount(partition, map);
    }

    @Override
    public long liveBytes(int partition, String map) {
        return store.liveBytes(partition, map);
    }

    @Override
    public long estimatedBytes(int partition, String map) {
        return store.estimatedBytes(partition, map);
    }

    @Override
    public List<StoredEntry> sample(int partition, String map, int count, RandomGenerator random) {
        return store.sample(partition, map, count, random);
    }

    @Override
    public String toString() {
        return store.toString();
    }
}
