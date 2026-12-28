package io.fginc.legio.batch.internal;

import io.fginc.legio.compute.protocol.BatchStatus.Live;
import java.util.function.LongSupplier;

/// What this member does now for one batch, for the progress and the metrics. Only the thread of the batch
/// writes. Any thread reads.
public final class LiveBatch implements AutoCloseable {
    private final BatchProvider owner;
    private final String id;
    private final LongSupplier nanos;
    private volatile Live live = new Live(0, 0);
    /// Last time something reached the disk, or the start of this attempt.
    private volatile long moved;

    LiveBatch(BatchProvider owner, String id, LongSupplier nanos) {
        this.owner = owner;
        this.id = id;
        this.nanos = nanos;
        moved = nanos.getAsLong();
    }

    /// @param unsaved indices computed since the last segment
    public void computed(long unsaved) {
        live = new Live(unsaved, 0);
    }

    /// One more segment is committed.
    ///
    /// @param unsaved indices computed after it
    public void saved(long count, long failed, long unsaved) {
        owner.saved.addAndGet(count);
        owner.failed.addAndGet(failed);
        computed(unsaved);
        moved = nanos.getAsLong();
    }

    /// {@return `count`, once added to what this member computes again}
    public long redone(long count) {
        owner.redone.addAndGet(count);
        computed(0);
        return count;
    }

    /// More rows are in the output map.
    public void written(long count) {
        live = new Live(0, live.written() + count);
        moved = nanos.getAsLong();
    }

    public Live live() {
        return live;
    }

    long idleNanos() {
        return nanos.getAsLong() - moved;
    }

    @Override
    public void close() {
        owner.stopped(id, this);
    }
}
