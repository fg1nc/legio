package io.fginc.legio.compute;

import io.fginc.legio.*;
import io.fginc.legio.api.LegioException;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Only the waits run locally. The JDK owns their lifetime, deadlines and cancellation, and never
 * sends a FutureTask, a completion queue or a caller-provided Runnable result over the network.
 * Every wait gives back the slot of the task it is called from, see {@link TaskFuture}.
 */
final class ClusterExecutorService implements ExecutorService {

    private final TaskExecutor cluster;
    private final ExecutorService waits = Executors.newVirtualThreadPerTaskExecutor();

    ClusterExecutorService(TaskExecutor cluster) {
        this.cluster = cluster;
    }

    private <T> Callable<T> prepare(Mandatum<T> task) {
        if (isShutdown()) throw new RejectedExecutionException("Executor shut down");
        try {
            var send = cluster.prepare(task);
            return () -> {
                if (Thread.interrupted()) throw new InterruptedException();
                var remote = send.get();
                try {
                    return remote.get();
                } catch (InterruptedException interrupted) {
                    remote.cancel(true);
                    throw interrupted;
                } catch (ExecutionException failed) {
                    // The JDK Future wraps the cause once, just as a local executor would.
                    if (failed.getCause() instanceof Exception exception) throw exception;
                    if (failed.getCause() instanceof Error error) throw error;
                    throw failed;
                }
            };
        } catch (LegioException e) {
            throw new RejectedExecutionException("Task and captures must be serializable", e);
        }
    }

    private <T> Callable<T> call(Callable<T> task) {
        Objects.requireNonNull(task, "task");
        return prepare(ignored -> task.call());
    }

    private Callable<Void> run(Runnable task) {
        Objects.requireNonNull(task, "task");
        return prepare(ignored -> {
            task.run();
            return null;
        });
    }

    @Override
    public void execute(Runnable command) {
        var action = run(command);
        waits.execute(() -> {
            try {
                action.call();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                System.getLogger(ClusterExecutorService.class.getName())
                        .log(System.Logger.Level.ERROR, "Distributed Runnable failed", e);
            }
        });
    }

    @Override
    public <T> Future<T> submit(Callable<T> task) {
        return new Waiting<>(waits.submit(call(task)));
    }

    @Override
    public Future<?> submit(Runnable task) {
        return new Waiting<>(waits.submit(run(task)));
    }

    @Override
    public <T> Future<T> submit(Runnable task, T result) {
        var action = run(task);
        return new Waiting<>(waits.submit(() -> {
            action.call();
            return result;
        }));
    }

    private <T> List<Callable<T>> batch(Collection<? extends Callable<T>> tasks) {
        return tasks.stream().map(this::call).toList();
    }

    @Override
    public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks) throws InterruptedException {
        var calls = batch(tasks);
        try (var _ = cluster.yieldSlot()) {
            return waits.invokeAll(calls);
        }
    }

    @Override
    public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit)
            throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(Math.max(0, timeout));
        var calls = batch(tasks);
        long left = deadline - System.nanoTime();
        if (left <= 0) {
            return calls.stream()
                    .<Future<T>>map(call -> {
                        var cancelled = new FutureTask<>(call);
                        cancelled.cancel(false);
                        return cancelled;
                    })
                    .toList();
        }
        try (var _ = cluster.yieldSlot()) {
            return waits.invokeAll(calls, left, TimeUnit.NANOSECONDS);
        }
    }

    @Override
    public <T> T invokeAny(Collection<? extends Callable<T>> tasks) throws InterruptedException, ExecutionException {
        var calls = batch(tasks);
        try (var _ = cluster.yieldSlot()) {
            return waits.invokeAny(calls);
        }
    }

    @Override
    public <T> T invokeAny(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit)
            throws InterruptedException, ExecutionException, TimeoutException {
        long deadline = System.nanoTime() + unit.toNanos(Math.max(0, timeout));
        var calls = batch(tasks);
        if (calls.isEmpty()) throw new IllegalArgumentException("Empty task collection");
        long left = deadline - System.nanoTime();
        if (left <= 0) throw new TimeoutException();
        try (var _ = cluster.yieldSlot()) {
            return waits.invokeAny(calls, left, TimeUnit.NANOSECONDS);
        }
    }

    @Override
    public void shutdown() {
        waits.shutdown();
    }

    @Override
    public List<Runnable> shutdownNow() {
        return waits.shutdownNow();
    }

    @Override
    public boolean isShutdown() {
        return waits.isShutdown();
    }

    @Override
    public boolean isTerminated() {
        return waits.isTerminated();
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        try (var _ = cluster.yieldSlot()) {
            return waits.awaitTermination(timeout, unit);
        }
    }

    private final class Waiting<T> implements Future<T> {
        private final Future<T> future;

        Waiting(Future<T> future) {
            this.future = future;
        }

        @Override
        public T get() throws InterruptedException, ExecutionException {
            if (isDone()) return future.get();
            try (var _ = cluster.yieldSlot()) {
                return future.get();
            }
        }

        @Override
        public T get(long timeout, TimeUnit unit) throws InterruptedException, ExecutionException, TimeoutException {
            if (isDone()) return future.get(timeout, unit);
            try (var _ = cluster.yieldSlot()) {
                return future.get(timeout, unit);
            }
        }

        @Override
        public boolean cancel(boolean interrupt) {
            return future.cancel(interrupt);
        }

        @Override
        public boolean isCancelled() {
            return future.isCancelled();
        }

        @Override
        public boolean isDone() {
            return future.isDone();
        }

        @Override
        public T resultNow() {
            return future.resultNow();
        }

        @Override
        public Throwable exceptionNow() {
            return future.exceptionNow();
        }

        @Override
        public State state() {
            return future.state();
        }
    }
}
