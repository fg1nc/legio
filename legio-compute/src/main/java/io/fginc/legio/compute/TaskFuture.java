package io.fginc.legio.compute;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/// The outcome of a task. A task that waits for one with `get` or `join` gives its slot back
/// meanwhile, so it never holds the slot that its own sub-tasks need. So do futures derived with
/// `thenApply` and the like, but not those of [CompletableFuture#allOf] and [CompletableFuture#anyOf].
/// The wait can outlast its timeout by the time the task needs to get a slot again.
class TaskFuture<T> extends CompletableFuture<T> {
    private final ComputeService compute;

    TaskFuture(ComputeService compute) {
        this.compute = compute;
    }

    /// Follows `source`, and cancels it when the application fails or cancels this future first.
    static <T> TaskFuture<T> of(ComputeService compute, CompletableFuture<T> source) {
        var future = new TaskFuture<T>(compute);
        source.whenComplete((value, error) -> {
            if (error == null) future.complete(value);
            else future.completeExceptionally(error);
        });
        future.whenComplete((value, error) -> {
            if (error != null) source.cancel(true);
        });
        return future;
    }

    @Override
    public <U> CompletableFuture<U> newIncompleteFuture() {
        return compute == null ? super.newIncompleteFuture() : new TaskFuture<>(compute);
    }

    @Override
    public T get() throws InterruptedException, ExecutionException {
        if (compute == null || isDone()) return super.get();
        try (var _ = compute.yieldSlot()) {
            return super.get();
        }
    }

    @Override
    public T get(long timeout, TimeUnit unit) throws InterruptedException, ExecutionException, TimeoutException {
        if (compute == null || isDone()) return super.get(timeout, unit);
        try (var _ = compute.yieldSlot()) {
            return super.get(timeout, unit);
        }
    }

    @Override
    public T join() {
        if (compute == null || isDone()) return super.join();
        try (var _ = compute.yieldSlot()) {
            return super.join();
        }
    }
}
