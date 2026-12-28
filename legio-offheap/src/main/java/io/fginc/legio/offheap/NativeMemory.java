package io.fginc.legio.offheap;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The native memory of one store, under its limit. Every allocation is a block of its own
 * {@linkplain Arena#ofShared() shared arena}.
 *
 * <p><b>Recycling.</b> Closing a shared arena stops every Java thread for a moment (a handshake), so
 * a freed block whose size is a power of two up to {@link #POOLED_MAX} (every chunk but those of a
 * single large entry, and every index of up to 64 Ki slots) is kept in a free list, up to
 * an eighth of the store's limit and {@link #POOL_LIMIT} in all, and handed out again, zeroed, by the next allocation of its size.
 * Only the other blocks, those past the pool's limit, and the pool itself when an allocation would
 * otherwise go over the store's limit, close their arena; after that any access to them throws
 * instead of reading freed memory. Pooled blocks count against the limit (an allocation that would
 * go over it first gives them back), not in {@link #reservedBytes}: they are free.
 *
 * <p>Thread-safe: the tables of different partitions allocate concurrently.
 */
final class NativeMemory {

    /** Alignment of every block: records and index slots hold aligned longs. */
    static final long ALIGNMENT = Long.BYTES;

    /** One allocation: its arena and the memory it owns. */
    record Block(Arena arena, MemorySegment segment) {
        long size() {
            return segment.byteSize();
        }
    }

    /** Largest block kept for reuse: the largest chunk. */
    static final long POOLED_MAX = Table.MAX_CHUNK;

    /** Most bytes the free list keeps, whatever the store's limit. */
    static final long POOL_LIMIT = 64L << 20;

    private final long maxBytes;
    private final AtomicLong reserved = new AtomicLong();
    private final AtomicLong used = new AtomicLong();

    /** Most bytes of free blocks kept: an eighth of the limit, at most {@link #POOL_LIMIT}. */
    private final long poolBytes;

    /** Free blocks by size, as a power of two: index = log2(size); guarded by itself. */
    private final List<ArrayDeque<Block>> pool = new ArrayList<>(Long.SIZE);

    /** Bytes of the blocks in {@link #pool}; guarded by {@link #pool}. */
    private long pooled;

    /** Blocks closed, for tests and statistics. */
    private final AtomicLong closed = new AtomicLong();

    /** @param maxBytes most bytes allocated at once; {@link Long#MAX_VALUE} for no limit */
    NativeMemory(long maxBytes) {
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxBytes must be > 0: " + maxBytes);
        }
        this.maxBytes = maxBytes;
        this.poolBytes = Math.min(POOL_LIMIT, maxBytes / 8);
        for (int i = 0; i < Long.SIZE; i++) {
            pool.add(new ArrayDeque<>());
        }
    }

    private static boolean poolable(long bytes) {
        return bytes <= POOLED_MAX && Long.bitCount(bytes) == 1;
    }

    /**
     * A zeroed block of {@code bytes}, or {@code null} when it would take the store over its limit
     * or the system has no memory left. {@code overdraft} skips the limit: compaction uses it to
     * move entries out of a block it then frees, so the store goes back under its limit at once.
     */
    Block allocate(long bytes, boolean overdraft) {
        if (poolable(bytes)) {
            Block block = reuse(bytes);
            if (block != null) {
                return block;
            }
        }
        long after = reserved.addAndGet(bytes);
        if (!overdraft && after > maxBytes) {
            reserved.addAndGet(-bytes);
            if (!drain()) {
                return null;
            }
            after = reserved.addAndGet(bytes);
            if (after > maxBytes) {
                reserved.addAndGet(-bytes);
                return null;
            }
        }
        Arena arena = Arena.ofShared();
        try {
            return new Block(arena, arena.allocate(bytes, ALIGNMENT));
        } catch (OutOfMemoryError e) {
            arena.close();
            reserved.addAndGet(-bytes);
            return null;
        }
    }

    /** A pooled block of {@code bytes}, zeroed, or {@code null}. */
    private Block reuse(long bytes) {
        Block block;
        synchronized (pool) {
            block = pool.get(Long.numberOfTrailingZeros(bytes)).pollLast();
            if (block == null) {
                return null;
            }
            pooled -= bytes;
        }
        block.segment().fill((byte) 0);
        return block;
    }

    /** Frees {@code block}: kept for reuse when the pool has room, else its memory goes back to the system. */
    void free(Block block) {
        long size = block.size();
        if (poolable(size)) {
            synchronized (pool) {
                if (pooled + size <= poolBytes) {
                    pool.get(Long.numberOfTrailingZeros(size)).addLast(block);
                    pooled += size;
                    return;
                }
            }
        }
        close(block);
    }

    private void close(Block block) {
        long size = block.size();
        block.arena().close();
        closed.incrementAndGet();
        reserved.addAndGet(-size);
    }

    /** Gives every pooled block back to the system; whether there was any. */
    boolean drain() {
        List<Block> blocks = new ArrayList<>();
        synchronized (pool) {
            for (ArrayDeque<Block> list : pool) {
                blocks.addAll(list);
                list.clear();
            }
            pooled = 0;
        }
        blocks.forEach(this::close);
        return !blocks.isEmpty();
    }

    /** Bytes of the free blocks kept for reuse. */
    long pooledBytes() {
        synchronized (pool) {
            return pooled;
        }
    }

    /** Arenas closed so far: each one stopped every Java thread for a moment. */
    long closedBlocks() {
        return closed.get();
    }

    /** Adds {@code delta} to the bytes the entries and indexes use. */
    void use(long delta) {
        used.addAndGet(delta);
    }

    /** Bytes of the blocks in use, free space in them included; the free list is not counted. */
    long reservedBytes() {
        return reserved.get() - pooledBytes();
    }

    long usedBytes() {
        return used.get();
    }

    long maxBytes() {
        return maxBytes;
    }
}
