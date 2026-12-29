package io.fginc.legio.batch;

import io.fginc.legio.LegioNode;
import java.util.BitSet;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;

/// One-shot coordinator-local barrier for a non-empty range of batch indices.
/// Attach the next phase once with `barrier.completion().thenRunAsync(nextPhase, executor)`,
/// then call [#run]. Any index or run that fails ends the phase, so the next one never starts
/// on missing results and never waits for ever.
///
/// With a cursor or another kind of run, store each result, then pass it to [#accept].
/// Call [#fail] when that run throws: nothing else tells the barrier. Worker retries and late
/// replies cannot release the barrier twice. State does not survive restart.
public final class PhaseBarrier {
    private final long first;
    private final int size;
    private final BitSet received = new BitSet();
    private final CompletableFuture<Void> done = new CompletableFuture<>();
    private int remaining;

    /// Supports at most Integer.MAX_VALUE indices per phase.
    public PhaseBarrier(long fromInclusive, long toExclusive) {
        if (fromInclusive < 0 || fromInclusive >= toExclusive || toExclusive - fromInclusive > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Expected a non-empty, non-negative range of at most 2^31-1 indices");
        }
        first = fromInclusive;
        size = (int) (toExclusive - first);
        remaining = size;
    }

    /// Completes normally only after every distinct index has arrived.
    public CompletionStage<Void> completion() {
        return done.minimalCompletionStage();
    }

    /// Computes all or part of the phase on the calling thread. Several runs can share a phase,
    /// each on its own indices. Once the phase has failed or was cancelled, the others stop at their next result.
    ///
    /// @param batch indices of this phase, all or some of them
    /// @param node submitting member with compute enabled
    /// @param credits limits for this run
    /// @param store keeps a value before its index counts, in index order. An exception ends the phase
    /// @throws InterruptedException if interrupted, which ends the phase
    /// @throws ExecutionException if a worker fails, which ends the phase
    /// @throws IllegalStateException if an index fails, which ends the phase
    /// @throws CancellationException if the phase had already failed or was cancelled
    public <T> void run(Batch<T> batch, LegioNode node, Batch.Credits credits, Consumer<? super Batch.Value<T>> store)
            throws InterruptedException, ExecutionException {
        try {
            Objects.requireNonNull(store, "store");
            if (batch.fromInclusive() < first || batch.toExclusive() - first > size) {
                throw new IndexOutOfBoundsException("The batch exceeds the indices of the phase");
            }
            batch.run(node, credits, result -> {
                if (done.isCompletedExceptionally()) throw new CancellationException("Batch phase already ended");
                store.accept(Batch.computed(result));
                arrive(result.index());
            });
        } catch (Throwable failure) {
            fail(failure);
            throw failure;
        }
    }

    /// Records a stored result. A [Batch.Failure] ends the phase with an IllegalStateException
    /// that names its index. Returns true if the result changed the state of the phase.
    public boolean accept(Batch.Result<?> result) {
        try {
            return arrive(Batch.computed(result).index());
        } catch (IllegalStateException failed) {
            return fail(failed);
        }
    }

    /// Returns true for the first arrival of an index while the phase is active. An index that arrives
    /// counts as computed: use [#accept] for a [Batch.Result], which may hold an error.
    public boolean arrive(long index) {
        if (index < first || index >= first + size) {
            throw new IndexOutOfBoundsException(Long.toString(index));
        }
        int offset = (int) (index - first);
        boolean last;
        synchronized (this) {
            if (remaining == 0 || received.get(offset)) {
                return false;
            }
            received.set(offset);
            last = --remaining == 0;
        }
        // Run dependent actions outside the coordinator lock.
        if (last) {
            done.complete(null);
        }
        return true;
    }

    /// Fail permanently after retries are exhausted. The first terminal outcome wins.
    public boolean fail(Throwable cause) {
        Objects.requireNonNull(cause, "cause");
        synchronized (this) {
            if (remaining == 0) {
                return false;
            }
            remaining = 0;
        }
        return done.completeExceptionally(cause);
    }

    /// Skip the next phase and ignore subsequent arrivals.
    public boolean cancel() {
        return fail(new CancellationException("Batch phase cancelled"));
    }
}
