package io.fginc.legio;

import io.fginc.legio.spi.MapTracer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Admits the asynchronous operations of the maps of a member, all maps together: at most {@link
 * io.fginc.legio.api.LegioMap#MAX_ASYNC} in progress. An operation keeps its place until it ends,
 * whatever its caller does with the future, and gives it back before the future completes.
 */
final class AsyncCalls {

    private static final System.Logger LOG = System.getLogger(AsyncCalls.class.getName());

    private final Executor threads;
    private final MapTracer tracer;
    private final AtomicInteger inProgress = new AtomicInteger();

    /**
     * @param threads runs each task on a thread of its own, that may wait
     * @param tracer  null to trace nothing
     */
    AsyncCalls(Executor threads, MapTracer tracer) {
        this.threads = threads;
        this.tracer = tracer;
    }

    /** For maps outside the bound and the traces of the application's. */
    static AsyncCalls untraced() {
        return new AsyncCalls(Thread::startVirtualThread, null);
    }

    /**
     * Runs {@code call} on another thread than the caller's. The future returned completes on a thread that may wait,
     * with the exception the call failed with, as it is; with a {@link RejectedExecutionException} when
     * too many operations are in progress. {@code call} does not run if the future is cancelled first.
     *
     * @param operation names the span
     * @param call      gives a future completed on a thread that may wait
     */
    <T> CompletableFuture<T> submit(String operation, Supplier<CompletableFuture<T>> call) {
        if (inProgress.incrementAndGet() > io.fginc.legio.api.LegioMap.MAX_ASYNC) {
            inProgress.decrementAndGet();
            return CompletableFuture.failedFuture(new RejectedExecutionException("This member already has "
                    + io.fginc.legio.api.LegioMap.MAX_ASYNC + " asynchronous map operations in progress"));
        }
        MapTracer.Span span = start(operation);
        var result = new CompletableFuture<T>();
        try {
            threads.execute(() -> {
                if (result.isDone()) {
                    end(span, false);
                    return;
                }
                attempt(call).whenComplete((value, failure) -> {
                    end(span, failure == null);
                    if (failure == null) result.complete(value);
                    else result.completeExceptionally(cause(failure));
                });
            });
        } catch (RuntimeException | Error notStarted) {
            end(span, false);
            throw notStarted;
        }
        return result;
    }

    /** The future of {@code call}, failed if it throws. */
    static <T> CompletableFuture<T> attempt(Supplier<CompletableFuture<T>> call) {
        try {
            return call.get();
        } catch (RuntimeException | Error failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private static Throwable cause(Throwable failure) {
        return failure instanceof CompletionException && failure.getCause() != null ? failure.getCause() : failure;
    }

    private MapTracer.Span start(String operation) {
        if (tracer == null) return null;
        try {
            return tracer.startDetached(operation);
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.DEBUG, "Cannot start map trace");
            return null;
        }
    }

    private void end(MapTracer.Span span, boolean successful) {
        inProgress.decrementAndGet();
        if (span == null) return;
        try {
            span.end(successful);
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.DEBUG, "Cannot finish map trace");
        }
    }
}
