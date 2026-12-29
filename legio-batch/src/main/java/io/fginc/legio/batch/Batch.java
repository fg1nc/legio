package io.fginc.legio.batch;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.ClusterJobs;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Mandatum;
import io.fginc.legio.Member;
import io.fginc.legio.TaskContext;
import io.fginc.legio.batch.internal.BatchProvider;
import io.fginc.legio.compute.protocol.BatchRange;
import io.fginc.legio.operations.DetachedBatches.*;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.function.LongFunction;

/// A computation over a non-empty range of non-negative indices.
/// Each packet carries one copy of the function. Captures must be serializable.
/// As with [Mandatum], a worker loss can replay a packet. Use a deterministic,
/// idempotent function and derive random seeds from the index.
///
/// @param <T> result type supported by the member serializer
/// @param fromInclusive first index
/// @param toExclusive upper bound, excluded
/// @param function computation shared by the indices
public record Batch<T>(long fromInclusive, long toExclusive, Function<T> function) {
    /// Enable on every potential coordinator, with the same fixed CP voters.
    public static final Capability COORDINATION = BatchProvider.SERVICE;

    private static final int PACKET_SIZE = 64;

    /// Rejects negative, empty or reversed ranges.
    public Batch {
        if (fromInclusive < 0 || fromInclusive >= toExclusive) {
            throw new IllegalArgumentException("Expected 0 <= fromInclusive < toExclusive");
        }
        Objects.requireNonNull(function, "function");
    }

    /// A computation available on each worker.
    @FunctionalInterface
    public interface Function<T> extends Serializable {
        /// Returns the value for this index, possibly null.
        T apply(long index) throws Exception;
    }

    /// A function that travels as a reference and opens on the member running a packet.
    interface Bindable<T> extends Function<T> {
        Function<T> bind(LegioNode member) throws InterruptedException;
    }

    /// One outcome per index in a completed run.
    public sealed interface Result<T> extends IndexedResult permits Value, Failure {
        /// Absolute index in the input range.
        long index();
    }

    /// A successful computation, including a null result.
    public record Value<T>(long index, T value) implements Result<T> {
        @Override
        public BatchRow asRow() {
            return new BatchRow(index, Objects.toString(value, null), null, null);
        }
    }

    /// A user exception. The original throwable stays on the worker.
    public record Failure<T>(long index, String type, String message) implements Result<T> {
        @Override
        public BatchRow asRow() {
            return new BatchRow(index, null, type, message);
        }
    }

    /// Delivers results in index order on the calling thread, one packet at a time.
    /// Interrupt the caller to cancel. Already delivered results remain visible.
    /// A consumer exception stops the run before the next submission.
    ///
    /// @param executor the session's cluster executor
    /// @param consumer receives values and individual failures
    /// @throws InterruptedException if interrupted, after requesting cancellation of any active packet
    /// @throws ExecutionException if the worker task fails, including serialization errors
    public void run(ClusterExecutor executor, Consumer<? super Result<T>> consumer)
            throws InterruptedException, ExecutionException {
        Objects.requireNonNull(executor, "executor");
        Objects.requireNonNull(consumer, "consumer");
        for (long start = fromInclusive; start < toExclusive; ) {
            checkInterrupted();
            long end = start + Math.min(PACKET_SIZE, toExclusive - start);
            var pending = executor.submit(new Packet<>(start, end, function));
            List<Result<T>> results;
            try {
                results = pending.get();
            } catch (InterruptedException interrupted) {
                pending.cancel(true);
                throw interrupted;
            }
            for (var result : results) {
                checkInterrupted();
                consumer.accept(result);
            }
            start = end;
        }
    }

    /// Limits for one adaptive run. Each outstanding packet reserves the serialized
    /// request size plus maxReplyBytes until its last result has been consumed.
    /// Transport headers and temporary worker allocations are outside this budget.
    ///
    /// @param maxPackets maximum outstanding packets, including buffered replies
    /// @param maxBytes total payload credit in bytes
    /// @param maxReplyBytes maximum encoded response per packet
    public record Credits(int maxPackets, long maxBytes, int maxReplyBytes) implements Serializable {
        /// At least one request and its response must fit.
        public Credits {
            if (maxPackets < 1 || maxReplyBytes < 1 || maxBytes <= maxReplyBytes) {
                throw new IllegalArgumentException("Expected positive credits and room for a request");
            }
        }
    }

    /// Distributes packets over the compute workers advertised at startup. Each worker
    /// gets one execution slot for this run. Packet sizes adapt independently. Results
    /// are delivered in order. A lost worker or oversized reply fails the run.
    ///
    /// @param node submitting member with compute enabled
    /// @param credits limits for this run
    /// @param consumer receives each outcome on the calling thread
    /// @throws InterruptedException if interrupted, cancelling outstanding work
    /// @throws ExecutionException if a worker fails
    /// @throws IllegalArgumentException if a request and its reply reservation cannot fit
    public void run(LegioNode node, Credits credits, Consumer<? super Result<T>> consumer)
            throws InterruptedException, ExecutionException {
        Objects.requireNonNull(credits, "credits");
        Objects.requireNonNull(consumer, "consumer");
        AdaptiveRun.<T>open(node).run(this, credits, consumer);
    }

    /// Preferred data owner for a contiguous range starting at the requested index.
    /// Other workers may steal any part of the range that has not been submitted.
    ///
    /// @param owner member closest to the data
    /// @param toExclusive first index outside this range
    public record Placement(Member owner, long toExclusive) {
        public Placement {
            Objects.requireNonNull(owner, "owner");
        }
    }

    /// Runs with locality hints evaluated on the caller, once per successive range, ahead of the results.
    /// A free worker takes the next range it owns, then one owned on the same advertised host, then
    /// steals from the first range left. Results remain ordered, so it looks no further ahead than the
    /// credits allow: keep each range within a few packets, and `maxPackets` above the number of workers.
    /// The function must be able to run on every worker.
    ///
    /// @param node submitting member with compute enabled
    /// @param credits outstanding packet and byte limits
    /// @param placement maps the next unassigned index to its preferred range
    /// @param consumer receives each outcome on the calling thread
    /// @throws InterruptedException if interrupted, cancelling outstanding work
    /// @throws ExecutionException if a worker fails
    /// @throws IllegalArgumentException if a range does not advance or a packet exceeds credits
    public void run(
            LegioNode node, Credits credits, LongFunction<Placement> placement, Consumer<? super Result<T>> consumer)
            throws InterruptedException, ExecutionException {
        Objects.requireNonNull(credits, "credits");
        Objects.requireNonNull(consumer, "consumer");
        AdaptiveRun.<T>open(node).placement(placement).run(this, credits, consumer);
    }

    /// Builds a detached job for [ClusterJobs#submitDetached]. The job runs the adaptive
    /// scheduler on a cluster member and returns a [ClusterJobs.MapOutput]. Each absolute
    /// index (Long) maps to a [Result]. Only read the rows after successful publication.
    /// Use a fresh, dedicated application map per logical job and keep its name on retry.
    /// The caller manages access and cleanup of the rows separately from the job.
    ///
    /// @param credits outstanding packet and byte limits
    /// @param outputMap name of the application's result map
    /// @return a definition to which the caller can add readers, controllers and retention
    public JobDefinition detached(Credits credits, String outputMap) {
        Objects.requireNonNull(credits, "credits");
        new ClusterJobs.MapOutput(outputMap, toExclusive - fromInclusive);
        return JobDefinition.of(new Detached<>(fromInclusive, toExclusive, function, credits, outputMap));
    }

    private record Detached<T>(long start, long end, Function<T> function, Credits credits, String outputMap)
            implements Mandatum<ClusterJobs.MapOutput>, BatchRange {
        @Override
        public ClusterJobs.MapOutput call(TaskContext context) throws InterruptedException, ExecutionException {
            var rows = context.<Long, Result<T>>map(outputMap);
            var batch = new Batch<>(start, end, function);
            var run = AdaptiveRun.<T>detached(context.legio());
            run.run(batch, credits, row -> rows.set(row.index(), row));
            return new ClusterJobs.MapOutput(outputMap, end - start);
        }
    }

    /// Detached execution with replicated manifest roots. Enable [#COORDINATION]
    /// on each candidate. Use two fresh, dedicated maps with backups and no eviction.
    /// Keep staging intact until the job finishes, including during recovery.
    ///
    /// @param credits outstanding packet and byte limits
    /// @param outputMap application result map, keyed by absolute index
    /// @param stagingMap immutable segments of results, managed by the caller
    /// @return a definition for [ClusterJobs#submitDetached] returning a [ClusterJobs.MapOutput]
    public JobDefinition coordinated(Credits credits, String outputMap, String stagingMap) {
        Objects.requireNonNull(credits, "credits");
        new ClusterJobs.MapOutput(outputMap, toExclusive - fromInclusive);
        new ClusterJobs.MapOutput(stagingMap, toExclusive - fromInclusive);
        if (outputMap.equals(stagingMap)) throw new IllegalArgumentException("Expected two distinct maps");
        return JobDefinition.of(
                new Coordinated.Identity(),
                new Coordinated<>(fromInclusive, toExclusive, function, credits, outputMap, stagingMap));
    }

    /// Opens a single-reader cursor. No packet is submitted before the first page request.
    /// Use try-with-resources to cancel outstanding packets on early exit.
    ///
    /// @param node submitting member with compute enabled
    /// @param credits outstanding packet and byte limits
    /// @param pageSize maximum results per page, between 1 and 65,536
    /// @return an ordered session-bound cursor
    public BatchCursor<T> cursor(LegioNode node, Credits credits, int pageSize) {
        Objects.requireNonNull(credits, "credits");
        if (pageSize < 1 || pageSize > 65536) throw new IllegalArgumentException("Invalid page size");
        return new BatchCursor<>(this, credits, pageSize, AdaptiveRun.open(node));
    }

    /// Opens an ordered cursor with the same locality and stealing rules as the adaptive run.
    ///
    /// @param node submitting member with compute enabled
    /// @param credits outstanding packet and byte limits
    /// @param pageSize maximum results per page, between 1 and 65,536
    /// @param placement maps the next unassigned index to its preferred range
    /// @return an ordered session-bound cursor
    public BatchCursor<T> cursor(LegioNode node, Credits credits, int pageSize, LongFunction<Placement> placement) {
        Objects.requireNonNull(credits, "credits");
        if (pageSize < 1 || pageSize > 65536) throw new IllegalArgumentException("Invalid page size");
        return new BatchCursor<>(
                this, credits, pageSize, AdaptiveRun.<T>open(node).placement(placement));
    }

    /// The value of an index, or an IllegalStateException that names the index and its error.
    static <T> Value<T> computed(Result<T> result) {
        return switch (result) {
            case Value<T> value -> value;
            case Failure<T> failure ->
                throw new IllegalStateException(
                        "Batch index " + failure.index() + " failed: " + failure.type() + ": " + failure.message());
        };
    }

    static void checkInterrupted() throws InterruptedException {
        if (Thread.interrupted()) throw new InterruptedException();
    }

    record Packet<T>(long start, long end, Function<T> function) implements Mandatum<List<Result<T>>> {
        @Override
        public List<Result<T>> call(TaskContext context) throws InterruptedException {
            return evaluate(context.legio());
        }

        List<Result<T>> evaluate(LegioNode member) throws InterruptedException {
            // Opening fails the packet. Only the computation itself can fail an index.
            var function = this.function instanceof Bindable<T> reference ? reference.bind(member) : this.function;
            var results = new ArrayList<Result<T>>();
            for (long index = start; index < end; index++) {
                checkInterrupted();
                try {
                    results.add(new Value<>(index, function.apply(index)));
                } catch (InterruptedException interrupted) {
                    throw interrupted;
                } catch (Exception failure) {
                    results.add(new Failure<>(index, failure.getClass().getName(), failure.getMessage()));
                }
            }
            return results;
        }
    }
}
