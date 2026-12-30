package io.fginc.legio.api.protocol;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

/**
 * Runs blocking calls in the background, one at a time, in the order they were submitted. Shared by the
 * member and the HTTP client to publish without waiting: make one per view of a topic.
 */
public final class OrderedCalls {
    /** How many messages may wait at once. A single call may weigh more when nothing else waits. */
    public static final int MAX_PENDING = 1024;

    /** One blocking publication. */
    @FunctionalInterface
    public interface Call {
        long run() throws IOException, InterruptedException;
    }

    private record Pending(int weight, Call call, CompletableFuture<Long> result) {}

    private final Executor worker;
    private final Executor completions;
    private final Queue<Pending> calls = new ArrayDeque<>();
    private int pending;
    private boolean running;

    /**
     * @param worker      starts one task at a time, that lives while calls are waiting: give it a thread
     * @param completions completes the futures: another thread than the worker, so that what the
     *                    application chained to a future cannot delay the next call
     */
    public OrderedCalls(Executor worker, Executor completions) {
        this.worker = Objects.requireNonNull(worker);
        this.completions = Objects.requireNonNull(completions);
    }

    /**
     * Queues a call. Its future fails with what the call throws, and at once with a
     * {@link RejectedExecutionException} when too many messages wait already. A future completed or
     * cancelled by its owner before the call starts prevents the call.
     *
     * @param weight number of messages the call publishes, at least 1
     */
    public CompletableFuture<Long> submit(int weight, Call call) {
        Objects.requireNonNull(call);
        var result = new CompletableFuture<Long>();
        boolean start;
        synchronized (this) {
            if (pending > 0 && pending + weight > MAX_PENDING) {
                return CompletableFuture.failedFuture(
                        new RejectedExecutionException("Too many publications are waiting: " + pending + " messages"));
            }
            pending += weight;
            calls.add(new Pending(weight, call, result));
            start = !running;
            running = true;
        }
        if (start) worker.execute(this::drain);
        return result;
    }

    private void drain() {
        for (Pending next; (next = peek()) != null; ) {
            if (next.result.isDone()) {
                done(next);
                continue;
            }
            Long value = null;
            Throwable failure = null;
            try {
                value = next.call.run();
            } catch (Throwable error) {
                failure = error;
            }
            // Its place is free before the application learns the result.
            done(next);
            complete(next.result, value, failure);
        }
    }

    private synchronized Pending peek() {
        Pending next = calls.peek();
        if (next == null) running = false;
        return next;
    }

    private synchronized void done(Pending call) {
        calls.remove();
        pending -= call.weight;
    }

    private void complete(CompletableFuture<Long> result, Long value, Throwable failure) {
        Runnable completion = () -> {
            if (failure == null) result.complete(value);
            else result.completeExceptionally(failure);
        };
        try {
            completions.execute(completion);
        } catch (RejectedExecutionException stopped) {
            completion.run();
        }
    }
}
