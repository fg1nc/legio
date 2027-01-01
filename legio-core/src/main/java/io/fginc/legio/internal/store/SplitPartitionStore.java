package io.fginc.legio.internal.store;

import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.OffHeapStore;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;

/**
 * Two stores behind one: the maps {@code isOffHeap} picks go to the {@code offHeap} store, the others
 * to {@code heap}. A map is always in the same store, so each call of one map goes to one store;
 * the calls on a whole partition go to both.
 */
public final class SplitPartitionStore implements PartitionStore, AutoCloseable {

    private final PartitionStore heap;
    private final OffHeapStore offHeap;
    private final Predicate<String> isOffHeap;
    /** The answer of {@code isOffHeap} by map name: map settings never change in a running node. */
    private final ConcurrentHashMap<String, Boolean> placed = new ConcurrentHashMap<>();

    public SplitPartitionStore(PartitionStore heap, OffHeapStore offHeap, Predicate<String> isOffHeap) {
        this.heap = heap;
        this.offHeap = offHeap;
        this.isOffHeap = isOffHeap;
    }

    /** The store that holds {@code map}. */
    private PartitionStore of(String map) {
        return placed.computeIfAbsent(map, isOffHeap::test) ? offHeap : heap;
    }

    @Override
    public Versioned get(int partition, String map, byte[] key) {
        return of(map).get(partition, map, key);
    }

    @Override
    public EntryVersion version(int partition, String map, byte[] key) {
        return of(map).version(partition, map, key);
    }

    @Override
    public void put(int partition, String map, byte[] key, Versioned value) {
        of(map).put(partition, map, key, value);
    }

    @Override
    public void putAfter(int partition, String map, byte[] key, Versioned value, Runnable beforePublish) {
        of(map).putAfter(partition, map, key, value, beforePublish);
    }

    @Override
    public void forEach(int partition, Consumer<StoredEntry> action) {
        heap.forEach(partition, action);
        offHeap.forEach(partition, action);
    }

    @Override
    public void forEach(int partition, String map, Consumer<StoredEntry> action) {
        of(map).forEach(partition, map, action);
    }

    @Override
    public Set<String> maps(int partition) {
        Set<String> names = new TreeSet<>(heap.maps(partition));
        names.addAll(offHeap.maps(partition));
        return names;
    }

    @Override
    public void forEachVersion(int partition, Consumer<EntryVersion> action) {
        heap.forEachVersion(partition, action);
        offHeap.forEachVersion(partition, action);
    }

    @Override
    public long forEachVersion(int partition, String map, long cursor, int limit, Consumer<EntryVersion> action) {
        return of(map).forEachVersion(partition, map, cursor, limit, action);
    }

    @Override
    public void removeIf(int partition, Predicate<StoredEntry> filter) {
        heap.removeIf(partition, filter);
        offHeap.removeIf(partition, filter);
    }

    @Override
    public void removeMap(int partition, String map) {
        of(map).removeMap(partition, map);
    }

    @Override
    public void clear(int partition) {
        heap.clear(partition);
        offHeap.clear(partition);
    }

    @Override
    public boolean isEmpty(int partition) {
        return heap.isEmpty(partition) && offHeap.isEmpty(partition);
    }

    @Override
    public void inBatch(int partition, Runnable writes) {
        heap.inBatch(partition, () -> offHeap.inBatch(partition, writes));
    }

    @Override
    public void remove(int partition, String map, byte[] key) {
        of(map).remove(partition, map, key);
    }

    @Override
    public void touch(int partition, String map, byte[] key, long millis) {
        of(map).touch(partition, map, key, millis);
    }

    @Override
    public EntryAccess access(int partition, String map, byte[] key) {
        return of(map).access(partition, map, key);
    }

    @Override
    public int liveCount(int partition, String map) {
        return of(map).liveCount(partition, map);
    }

    @Override
    public int expiringCount(int partition, String map) {
        return of(map).expiringCount(partition, map);
    }

    @Override
    public int removedCount(int partition, String map) {
        return of(map).removedCount(partition, map);
    }

    @Override
    public long liveBytes(int partition, String map) {
        return of(map).liveBytes(partition, map);
    }

    @Override
    public long estimatedBytes(int partition, String map) {
        return of(map).estimatedBytes(partition, map);
    }

    @Override
    public List<StoredEntry> sample(int partition, String map, int count, RandomGenerator random) {
        return of(map).sample(partition, map, count, random);
    }

    /**
     * Closes the off-heap store, then the heap store when it is closeable; a checked failure of the
     * latter comes back as an {@link IllegalStateException}.
     */
    @Override
    public void close() {
        offHeap.close();
        if (heap instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                throw new IllegalStateException("Cannot close the heap store: " + e.getMessage(), e);
            }
        }
    }
}
