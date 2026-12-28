package io.fginc.legio.internal.store;

import io.fginc.legio.spi.BlockStore;
import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * Blocks on the Java heap: nothing survives the node. The default {@link BlockStore}.
 *
 * <p>Keeps the arrays it is given and returns them as they are: callers never modify a block's
 * bytes after writing it, nor the bytes they read.
 */
public final class MemoryBlockStore implements BlockStore {

    private record Block(byte[] header, byte[] data) {
        long bytes() {
            return (long) header.length + data.length;
        }
    }

    private final Map<Integer, Map<String, Block>> partitions = new ConcurrentHashMap<>();
    private final long maxBytes;
    private final AtomicLong used = new AtomicLong();
    private final AtomicLong count = new AtomicLong();

    /** Without size limit. */
    public MemoryBlockStore() {
        this(Long.MAX_VALUE);
    }

    /** @param maxBytes writes that would take the blocks past this many bytes fail */
    public MemoryBlockStore(long maxBytes) {
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxBytes must be positive: " + maxBytes);
        }
        this.maxBytes = maxBytes;
    }

    @Override
    public void write(int partition, String id, byte[] header, byte[] data) throws IOException {
        BlockStore.checkId(id);
        Map<String, Block> blocks = partitions.computeIfAbsent(partition, p -> new ConcurrentHashMap<>());
        Block next = new Block(header.clone(), data);
        Block previous = blocks.get(id);
        long delta = next.bytes() - (previous == null ? 0 : previous.bytes());
        if (used.addAndGet(delta) > maxBytes && delta > 0) {
            used.addAndGet(-delta);
            throw new IOException("Block store full: " + maxBytes + " bytes allowed in memory, " + used.get()
                    + " used: raise LEGIO_FILES_MAX_BYTES (and the heap), or keep blocks on disk with"
                    + " LEGIO_FILES_STORE=disk");
        }
        blocks.put(id, next);
        if (previous == null) {
            count.incrementAndGet();
        }
    }

    @Override
    public byte[] read(int partition, String id) {
        Map<String, Block> blocks = partitions.get(partition);
        Block block = blocks == null ? null : blocks.get(id);
        return block == null ? null : block.data();
    }

    @Override
    public void delete(int partition, String id) {
        Map<String, Block> blocks = partitions.get(partition);
        Block removed = blocks == null ? null : blocks.remove(id);
        if (removed != null) {
            used.addAndGet(-removed.bytes());
            count.decrementAndGet();
        }
    }

    @Override
    public void clear(int partition) {
        Map<String, Block> blocks = partitions.remove(partition);
        if (blocks != null) {
            blocks.values().forEach(b -> {
                used.addAndGet(-b.bytes());
                count.decrementAndGet();
            });
        }
    }

    @Override
    public void headers(int partition, BiConsumer<String, byte[]> action) {
        Map<String, Block> blocks = partitions.get(partition);
        if (blocks != null) {
            blocks.forEach((id, block) -> action.accept(id, block.header().clone()));
        }
    }

    @Override
    public long usedBytes() {
        return used.get();
    }

    @Override
    public long blockCount() {
        return count.get();
    }

    @Override
    public void close() {}

    @Override
    public String toString() {
        return "memory";
    }
}
