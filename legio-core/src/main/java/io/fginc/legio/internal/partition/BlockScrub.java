package io.fginc.legio.internal.partition;

import io.fginc.legio.internal.store.BlockPartitionStore;
import io.fginc.legio.spi.EntryVersion;
import java.util.List;

/**
 * Reads back, slowly, every file block this node keeps, so that a damaged or lost block is found
 * before a reader needs it: the store drops it, and the comparison of copies brings a sound copy
 * back from another member. Each {@link #run} reads about {@code bytesPerRun}, a partition at a
 * time, taking the partition lock for one block at a time.
 */
public final class BlockScrub {

    private final PartitionService partitions;
    private final BlockPartitionStore store;
    private final long bytesPerRun;
    private int cursor;

    public BlockScrub(PartitionService partitions, BlockPartitionStore store, long bytesPerRun) {
        if (bytesPerRun <= 0) {
            throw new IllegalArgumentException("bytesPerRun must be positive: " + bytesPerRun);
        }
        this.partitions = partitions;
        this.store = store;
        this.bytesPerRun = bytesPerRun;
    }

    /** Checks the blocks of the next partitions until about {@code bytesPerRun} were read. Not reentrant. */
    public synchronized void run() {
        long budget = bytesPerRun;
        int count = partitions.partitionCount();
        for (int visited = 0; visited < count && budget > 0; visited++) {
            int p = cursor;
            cursor = (p + 1) % count;
            List<EntryVersion> blocks = partitions.withLock(p, () -> store.blockVersions(p));
            for (EntryVersion v : blocks) {
                partitions.withLock(p, () -> {
                    store.get(p, v.map(), v.key());
                });
                budget -= v.length();
            }
        }
    }
}
