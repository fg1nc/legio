package io.fginc.legio.batch;

import java.util.BitSet;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/// One-shot coordinator-local barrier for a non-empty range of batch indices.
/// Record each accepted result after storing it. Attach the next phase once with
/// `barrier.completion().thenRunAsync(nextPhase, executor)`. Worker retries and
/// late replies cannot release the barrier twice. State does not survive restart.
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

    /// Returns true for the first arrival of an index while the phase is active.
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
