package io.fginc.legio.internal.partition;

import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;

/**
 * A store that counts the changes of each range of the comparison of copies ({@link
 * MerkleTree#range}), partition by partition: the comparison rehashes only the ranges whose count
 * moved since its last round. Every other call goes to the wrapped store unchanged.
 *
 * <p>It also keeps the {@link KeyOrders} of the maps being read in key order.
 *
 * <p>A count moves after the change it counts, so a reader that takes the counts and then reads the
 * entries never pairs a count with older entries.
 */
public final class TrackedStore implements PartitionStore {

    private final PartitionStore store;
    private final AtomicLongArray[] changes;
    private final KeyOrders orders;

    public TrackedStore(PartitionStore store, int partitionCount) {
        this.store = store;
        this.orders = new KeyOrders(store);
        this.changes = new AtomicLongArray[partitionCount];
        for (int p = 0; p < partitionCount; p++) {
            changes[p] = new AtomicLongArray(MerkleTree.FANOUT);
        }
    }

    /** The keys in order, for the maps being paged. */
    public KeyOrders orders() {
        return orders;
    }

    /** The change count of each range of the partition, by range. */
    long[] changes(int partition) {
        AtomicLongArray counts = changes[partition];
        long[] copy = new long[MerkleTree.FANOUT];
        for (int i = 0; i < copy.length; i++) {
            copy[i] = counts.get(i);
        }
        return copy;
    }

    private void changed(int partition, String map, byte[] key) {
        changes[partition].incrementAndGet(MerkleTree.range(map, key));
    }

    private void changedAll(int partition) {
        for (int i = 0; i < MerkleTree.FANOUT; i++) {
            changes[partition].incrementAndGet(i);
        }
    }

    @Override
    public Versioned get(int partition, String map, byte[] key) {
        return store.get(partition, map, key);
    }

    @Override
    public void put(int partition, String map, byte[] key, Versioned value) {
        try {
            store.put(partition, map, key, value);
            orders.changed(partition, map, key, !value.removed());
        } catch (RuntimeException | Error e) {
            orders.drop(partition, map); // what the store holds now is not known
            throw e;
        } finally {
            changed(partition, map, key);
        }
    }

    @Override
    public void putAfter(int partition, String map, byte[] key, Versioned value, Runnable beforePublish) {
        try {
            store.putAfter(partition, map, key, value, beforePublish);
            orders.changed(partition, map, key, !value.removed());
        } catch (RuntimeException | Error e) {
            orders.drop(partition, map);
            throw e;
        } finally {
            changed(partition, map, key);
        }
    }

    @Override
    public void remove(int partition, String map, byte[] key) {
        try {
            store.remove(partition, map, key);
            orders.changed(partition, map, key, false);
        } catch (RuntimeException | Error e) {
            orders.drop(partition, map);
            throw e;
        } finally {
            changed(partition, map, key);
        }
    }

    @Override
    public void removeIf(int partition, Predicate<StoredEntry> filter) {
        try {
            store.removeIf(partition, e -> {
                boolean removed = filter.test(e);
                if (removed) {
                    changed(partition, e.map(), e.key());
                }
                return removed;
            });
        } finally {
            // Counted again once removed: the first count may come before the removal.
            changedAll(partition);
            orders.drop(partition);
        }
    }

    @Override
    public void removeMap(int partition, String map) {
        try {
            store.removeMap(partition, map);
        } finally {
            orders.drop(partition, map);
            changedAll(partition);
        }
    }

    @Override
    public void clear(int partition) {
        try {
            store.clear(partition);
        } finally {
            orders.drop(partition);
            changedAll(partition);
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
