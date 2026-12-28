package io.fginc.legio.batch;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;

/// Single-threaded pull cursor. A pause between pages stops new submissions.
/// To cancel a blocked read, interrupt the reading thread.
public final class BatchCursor<T> implements AutoCloseable {
    private final Batch<T> batch;
    private final Batch.Credits credits;
    private final int pageSize;
    private final AdaptiveRun<T> run;
    private boolean closed;
    private long delivered;
    private long errors;

    BatchCursor(Batch<T> batch, Batch.Credits credits, int pageSize, AdaptiveRun<T> run) {
        this.batch = batch;
        this.credits = credits;
        this.pageSize = pageSize;
        this.run = run;
    }

    /// Reads the next immutable page in ascending index order. Failure closes the cursor.
    ///
    /// @return at most the configured page size, empty only at end of input
    /// @throws InterruptedException if interrupted during delivery
    /// @throws ExecutionException if a worker fails
    /// @throws IllegalStateException if already closed
    public List<Batch.Result<T>> nextPage() throws InterruptedException, ExecutionException {
        if (closed) throw new IllegalStateException("Batch cursor closed");
        long left = batch.toExclusive() - batch.fromInclusive() - delivered;
        if (left == 0) return List.of();
        int count = (int) Math.min(left, pageSize);
        var page = new ArrayList<Batch.Result<T>>(count);
        try {
            for (int i = 0; i < count; i++) {
                if (!run.advance(batch, credits, page::add)) throw new IllegalStateException("Incomplete batch");
            }
            var results = List.copyOf(page);
            for (var result : results) if (result instanceof Batch.Failure<?>) errors++;
            delivered += count;
            return results;
        } catch (InterruptedException | ExecutionException | RuntimeException | Error failure) {
            close();
            throw failure;
        }
    }

    /// Identifier shared with worker activity and the Observatory batch counters.
    public String jobId() {
        return run.jobId();
    }

    /// Number of indices returned to this reader, including failed indices.
    public long delivered() {
        return delivered;
    }

    /// Number of individual failures in the pages returned so far.
    public long errors() {
        return errors;
    }

    /// Cancels pending packets and discards buffered results. Safe to repeat.
    @Override
    public void close() {
        if (!closed) {
            closed = true;
            run.close();
        }
    }
}
