package io.fginc.legio.compute;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.compute.protocol.DeferredSubmission;

/// A queued submission can be cancelled or completed by the caller. Release its place before
/// running user continuations: a continuation may immediately submit a replacement. A regular
/// whenComplete handler alone can run after those continuations.
public final class SubmissionFuture<T> extends TaskFuture<T> {
    /// A member's own future releases its compute slot on get/join. A plain executor has no
    /// slot to release. Custom deferred executors supply their own future through follow().
    public static <T> SubmissionFuture<T> create(ClusterExecutor executor) {
        if (executor instanceof TaskExecutor member) return new SubmissionFuture<>(member.compute());
        return executor instanceof DeferredSubmission ? null : new SubmissionFuture<>(null);
    }

    private SubmissionFuture(ComputeService compute) {
        super(compute);
    }

    private volatile Runnable release;

    public final void releaseOnCompletion(Runnable callback) {
        release = callback;
        // Also cover indirect completions such as completeAsync.
        whenComplete((value, error) -> release());
    }

    private void release() {
        var callback = release;
        if (callback != null) {
            callback.run();
            release = null;
        }
    }

    @Override
    public boolean cancel(boolean interrupt) {
        release();
        return super.cancel(interrupt);
    }

    @Override
    public boolean complete(T value) {
        release();
        return super.complete(value);
    }

    @Override
    public boolean completeExceptionally(Throwable failure) {
        java.util.Objects.requireNonNull(failure);
        release();
        return super.completeExceptionally(failure);
    }
}
