package io.fginc.legio.sim;

import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoreFullException;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * A store that holds at most {@link #capacity} live entries of the maps it counts (all, or those a
 * predicate names), refusing more as a full store does; the other maps always have room.
 */
final class CappedStore implements PartitionStore {

    private final InMemoryPartitionStore inner;
    private final int partitionCount;
    private final Predicate<String> counted;
    private volatile int capacity;

    CappedStore(int partitionCount, int capacity) {
        this(partitionCount, capacity, map -> true);
    }

    CappedStore(int partitionCount, int capacity, Predicate<String> counted) {
        this.inner = new InMemoryPartitionStore(partitionCount);
        this.partitionCount = partitionCount;
        this.capacity = capacity;
        this.counted = counted;
    }

    void capacity(int capacity) {
        this.capacity = capacity;
    }

    /** Live entries of the counted maps held, all partitions. */
    int live() {
        int[] n = {0};
        for (int p = 0; p < partitionCount; p++) {
            inner.forEach(p, e -> {
                if (!e.value().removed() && counted.test(e.map())) n[0]++;
            });
        }
        return n[0];
    }

    @Override
    public Versioned get(int partition, String map, byte[] key) {
        return inner.get(partition, map, key);
    }

    @Override
    public synchronized void put(int partition, String map, byte[] key, Versioned value) {
        Versioned now = inner.get(partition, map, key);
        boolean adds = counted.test(map) && !value.removed() && (now == null || now.removed());
        if (adds && live() >= capacity) {
            throw new StoreFullException("store full: " + capacity + " entries");
        }
        inner.put(partition, map, key, value);
    }

    @Override
    public void forEach(int partition, Consumer<StoredEntry> action) {
        inner.forEach(partition, action);
    }

    @Override
    public void forEach(int partition, String map, Consumer<StoredEntry> action) {
        inner.forEach(partition, map, action);
    }

    @Override
    public void removeIf(int partition, Predicate<StoredEntry> filter) {
        inner.removeIf(partition, filter);
    }

    @Override
    public void removeMap(int partition, String map) {
        inner.removeMap(partition, map);
    }

    @Override
    public void clear(int partition) {
        inner.clear(partition);
    }

    @Override
    public boolean isEmpty(int partition) {
        return inner.isEmpty(partition);
    }
}
