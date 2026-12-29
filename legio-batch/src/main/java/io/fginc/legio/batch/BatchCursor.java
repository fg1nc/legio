package io.fginc.legio.batch;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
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
    private double nanosPerIndex;

    /// Estimated active reading time for the remaining indices, excluding pauses between pages.
    /// Empty before a measurable page or after early closure. Zero after the last result.
    /// Each new timed page accounts for half of the estimate. Buffered results can make
    /// individual pages faster. Estimates beyond Duration’s nanosecond conversion saturate.
    public Optional<Duration> estimatedRemaining() {
        long left = batch.toExclusive() - batch.fromInclusive() - delivered;
        if (left == 0) return Optional.of(Duration.ZERO);
        if (closed || nanosPerIndex == 0) return Optional.empty();
        return Optional.of(Duration.ofNanos((long) Math.ceil(left * nanosPerIndex)));
    }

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
        long start = run.nowNanos();
        var page = new ArrayList<Batch.Result<T>>(count);
        try {
            for (int i = 0; i < count; i++) {
                if (!run.advance(batch, credits, page::add)) throw new IllegalStateException("Incomplete batch");
            }
            var results = List.copyOf(page);
            for (var result : results) if (result instanceof Batch.Failure<?>) errors++;
            long elapsed = run.nowNanos() - start;
            if (elapsed > 0) {
                double sample = (double) elapsed / count;
                nanosPerIndex = nanosPerIndex == 0 ? sample : (sample + nanosPerIndex) / 2;
            }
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
