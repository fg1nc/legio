package io.fginc.legio.offheap;

import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.KeyHash;
import io.fginc.legio.spi.OffHeapStore;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoreFullException;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;

/**
 * A {@link PartitionStore} that keeps keys, values, versions, expiry and access records in native
 * memory, outside the Java heap: the garbage collector neither scans nor copies them, so a member can
 * hold gigabytes of entries with a small heap and short pauses, through the Foreign
 * Function &amp; Memory API ({@code java.lang.foreign}).
 *
 * <pre>{@code
 * OffHeapPartitionStore store = new OffHeapPartitionStore(271, 4L << 30); // at most 4 GiB
 * }</pre>
 *
 * <p><b>Layout.</b> Per partition and map, a log of records in chunks of native memory (4 KiB growing
 * to 1 MiB, a chunk of its own for an entry over 256 KiB) and a hash index with open addressing,
 * itself in native memory. Per entry: a 56-byte header, the key and value bytes rounded up to 8, and
 * 21 to 128 bytes of index (slots of 16 bytes, from 1/8 to 3/4 full); the heap keeps only one small object per partition and map.
 *
 * <p><b>Memory.</b> Removing or replacing an entry leaves a dead record; a chunk whose records are
 * all dead is freed at once, and the chunks of a map in a partition are compacted when half of
 * their bytes are dead. Removing a map, clearing a partition (it migrated away) or the last entry
 * of a map in a partition frees its memory at once. Freed chunks and indexes go to a free list of
 * the store (at most an eighth of {@code maxBytes} and 64 MiB) and are reused by the next
 * allocation of their size, without going back to the system: closing a block's arena stops every
 * Java thread for a moment. {@link #close() Closing} the store gives all its memory back. Reads copy the key and value to
 * the heap; comparisons, counts, statistics and access records work on the native memory.
 *
 * <p><b>Limit.</b> {@code maxBytes} bounds the native memory held (chunks and indexes). A write that
 * needs more first compacts the map's chunks; if that is not enough it throws
 * {@link StoreFullException} and leaves the store unchanged. Compaction may go over the limit by one
 * chunk while it moves entries out of the chunks it frees.
 *
 * <p><b>Threads.</b> Each partition has a read-write lock: reads of a partition run in parallel,
 * writes are exclusive. Memory is freed only under the write lock of its partition. A block given
 * back to the system throws on any later access ({@link java.lang.foreign.Arena#ofShared() shared
 * arenas}); a block kept in the free list does not, and may by then hold another table's entries. {@link #forEach} and {@link #forEachVersion}
 * copy the entries under the lock and run the action outside it, so the action may read the store.
 * {@link #forEach} copies {@link #SLICE_BYTES} at a time: an action that keeps nothing never has the
 * partition on the heap. As in the other stores, nothing may change the partition meanwhile.
 */
public final class OffHeapPartitionStore implements OffHeapStore {

    /** Entries {@link #forEach} copies to the heap at once, in bytes of their records. */
    static final long SLICE_BYTES = 1 << 20;

    /** One partition: its lock and its tables by map. */
    private static final class Partition {
        final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
        final Map<String, Table> tables = new HashMap<>();
    }

    private final List<Partition> partitions;
    private final NativeMemory memory;
    private final Names writers = new Names();
    /** Seeded hash of every table's index: keys chosen to collide cannot be computed. */
    private final KeyHash keyHash = KeyHash.random();

    private volatile boolean closed;

    /**
     * @param partitionCount number of partitions of the cluster
     * @param maxBytes       most native bytes the store holds; {@link Long#MAX_VALUE} for no limit
     */
    public OffHeapPartitionStore(int partitionCount, long maxBytes) {
        if (partitionCount <= 0) {
            throw new IllegalArgumentException("partitionCount must be > 0: " + partitionCount);
        }
        this.memory = new NativeMemory(maxBytes);
        List<Partition> list = new ArrayList<>(partitionCount);
        for (int i = 0; i < partitionCount; i++) {
            list.add(new Partition());
        }
        this.partitions = List.copyOf(list);
    }

    /// A store without limit.
    ///
    /// @param partitionCount number of logical partitions to allocate
    public OffHeapPartitionStore(int partitionCount) {
        this(partitionCount, Long.MAX_VALUE);
    }

    /// {@return native bytes held: chunks and indexes, live or not}
    @Override
    public long reservedBytes() {
        return memory.reservedBytes();
    }

    /** Bytes of the freed blocks kept for reuse, not counted in {@link #reservedBytes()}. */
    long freeListBytes() {
        return memory.pooledBytes();
    }

    /** Blocks given back to the system so far: each stopped every Java thread for a moment. */
    long closedBlocks() {
        return memory.closedBlocks();
    }

    /// {@return native bytes the entries take: their records and indexes}
    @Override
    public long usedBytes() {
        return memory.usedBytes();
    }

    /// {@return the limit given at creation; {@link Long#MAX_VALUE} for none}
    @Override
    public long maxBytes() {
        return memory.maxBytes();
    }

    @Override
    public Versioned get(int partition, String map, byte[] key) {
        return read(partition, map, t -> t.get(key), null);
    }

    @Override
    public EntryVersion version(int partition, String map, byte[] key) {
        return read(partition, map, t -> t.version(key), null);
    }

    @Override
    public void put(int partition, String map, byte[] key, Versioned value) {
        putAfter(partition, map, key, value, () -> {});
    }

    @Override
    public void putAfter(int partition, String map, byte[] key, Versioned value, Runnable beforePublish) {
        Partition p = partitions.get(partition);
        Lock lock = p.lock.writeLock();
        lock.lock();
        try {
            open();
            Table table = p.tables.get(map);
            boolean created = table == null;
            if (created) {
                table = new Table(map, memory, writers, keyHash);
            }
            try {
                table.put(key, value, beforePublish);
            } catch (RuntimeException | Error e) {
                if (created) {
                    table.free();
                }
                throw e;
            }
            if (created) {
                p.tables.put(map, table);
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void forEach(int partition, Consumer<StoredEntry> action) {
        for (String map : maps(partition)) {
            forEach(partition, map, action);
        }
    }

    @Override
    public void forEach(int partition, String map, Consumer<StoredEntry> action) {
        long cursor = 0;
        do {
            List<StoredEntry> slice = new ArrayList<>();
            long from = cursor;
            cursor = read(partition, map, t -> t.entries(from, SLICE_BYTES, slice), 0L);
            slice.forEach(action);
        } while (cursor != 0);
    }

    @Override
    public void forEachVersion(int partition, Consumer<EntryVersion> action) {
        List<EntryVersion> versions = new ArrayList<>();
        read(partition, p -> p.tables.values().forEach(t -> t.forEachVersion(versions::add)));
        versions.forEach(action);
    }

    @Override
    public long forEachVersion(int partition, String map, long cursor, int limit, Consumer<EntryVersion> action) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit " + limit);
        }
        List<EntryVersion> versions = new ArrayList<>();
        long next = read(partition, map, t -> t.forEachVersion(cursor, limit, versions::add), 0L);
        versions.forEach(action);
        return next;
    }

    @Override
    public Set<String> maps(int partition) {
        Set<String> names = new TreeSet<>();
        read(partition, p -> names.addAll(p.tables.keySet()));
        return names;
    }

    @Override
    public void removeIf(int partition, Predicate<StoredEntry> filter) {
        write(
                partition,
                p -> p.tables.entrySet().removeIf(e -> {
                    Table table = e.getValue();
                    table.removeIf(filter);
                    return dropIfEmpty(table);
                }));
    }

    @Override
    public void remove(int partition, String map, byte[] key) {
        write(partition, p -> {
            Table table = p.tables.get(map);
            if (table != null) {
                table.remove(key);
                if (dropIfEmpty(table)) {
                    p.tables.remove(map);
                }
            }
        });
    }

    @Override
    public void removeMap(int partition, String map) {
        write(partition, p -> {
            Table table = p.tables.remove(map);
            if (table != null) {
                table.free();
            }
        });
    }

    @Override
    public void clear(int partition) {
        write(partition, OffHeapPartitionStore::freeAll);
    }

    @Override
    public boolean isEmpty(int partition) {
        boolean[] empty = {true};
        read(partition, p -> empty[0] = p.tables.isEmpty());
        return empty[0];
    }

    @Override
    public void touch(int partition, String map, byte[] key, long millis) {
        write(partition, p -> {
            Table table = p.tables.get(map);
            if (table != null) {
                table.touch(key, millis);
            }
        });
    }

    @Override
    public EntryAccess access(int partition, String map, byte[] key) {
        return read(partition, map, t -> t.access(key), EntryAccess.NONE);
    }

    @Override
    public int liveCount(int partition, String map) {
        return read(partition, map, Table::live, 0);
    }

    @Override
    public int expiringCount(int partition, String map) {
        return read(partition, map, Table::expiring, 0);
    }

    @Override
    public int removedCount(int partition, String map) {
        return read(partition, map, Table::removed, 0);
    }

    @Override
    public long liveBytes(int partition, String map) {
        return read(partition, map, Table::dataBytes, 0L);
    }

    /// Native bytes of one map's entries in the partition: records and index.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @return estimated storage occupied by this map in the partition
    @Override
    public long estimatedBytes(int partition, String map) {
        return read(partition, map, Table::usedBytes, 0L);
    }

    @Override
    public List<StoredEntry> sample(int partition, String map, int count, RandomGenerator random) {
        return read(partition, map, t -> t.sample(count, random), List.of());
    }

    /**
     * Frees the native memory of every partition. Later calls throw {@link IllegalStateException}.
     * Idempotent.
     */
    @Override
    public void close() {
        closed = true;
        for (Partition p : partitions) {
            Lock lock = p.lock.writeLock();
            lock.lock();
            try {
                freeAll(p);
            } finally {
                lock.unlock();
            }
        }
        memory.drain();
    }

    @Override
    public String toString() {
        return "OffHeapPartitionStore[" + partitions.size() + " partitions, " + memory.usedBytes() + " bytes used, "
                + memory.reservedBytes() + " reserved, limit " + memory.maxBytes() + "]";
    }

    // ---------------------------------------------------------------- locking

    private <T> T read(int partition, String map, Function<Table, T> reader, T absent) {
        Partition p = partitions.get(partition);
        Lock lock = p.lock.readLock();
        lock.lock();
        try {
            open();
            Table table = p.tables.get(map);
            return table == null ? absent : reader.apply(table);
        } finally {
            lock.unlock();
        }
    }

    private void read(int partition, Consumer<Partition> reader) {
        Partition p = partitions.get(partition);
        Lock lock = p.lock.readLock();
        lock.lock();
        try {
            open();
            reader.accept(p);
        } finally {
            lock.unlock();
        }
    }

    private void write(int partition, Consumer<Partition> writer) {
        Partition p = partitions.get(partition);
        Lock lock = p.lock.writeLock();
        lock.lock();
        try {
            open();
            writer.accept(p);
        } finally {
            lock.unlock();
        }
    }

    private void open() {
        if (closed) {
            throw new IllegalStateException("off-heap store closed");
        }
    }

    private static boolean dropIfEmpty(Table table) {
        if (table.size() > 0) {
            return false;
        }
        table.free();
        return true;
    }

    private static void freeAll(Partition p) {
        p.tables.values().forEach(Table::free);
        p.tables.clear();
    }
}
