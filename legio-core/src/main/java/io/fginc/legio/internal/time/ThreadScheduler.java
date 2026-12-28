package io.fginc.legio.internal.time;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The scheduler of a real node: waits in real time, each task on its own thread (virtual by default). The
 * timer thread only starts tasks when they are due and never runs one itself, so a task stuck on a
 * lock (a partition held by a slow {@code MapStore}, a long entry processor) delays only itself:
 * the membership probe and the other periodic tasks keep their pace. A periodic task is armed
 * again when its run ends, so it never overlaps itself. One instance per node; {@link #close()}
 * stops its timers.
 */
public final class ThreadScheduler implements Scheduler {

    private static final System.Logger LOG = System.getLogger(ThreadScheduler.class.getName());

    // Only the compute slot pool opts in to platform threads for per-thread CPU and allocation
    // counters. Timers, services, placement and transport keep their usual scheduling.
    private final boolean profileCompute = Boolean.getBoolean("legio.compute.profile");

    @Override
    public void executeCompute(String name, Runnable task) {
        if (profileCompute) Thread.ofPlatform().daemon().name("legio-" + name).start(task);
        else execute(name, task);
    }

    private final ScheduledExecutorService timers = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("legio-timer").factory());

    @Override
    public void execute(String name, Runnable task) {
        Thread.ofVirtual().name("legio-" + name).start(task);
    }

    @Override
    public Cancellable schedule(Duration delay, Runnable task) {
        try {
            return handle(timers.schedule(() -> start(task), delay.toNanos(), TimeUnit.NANOSECONDS));
        } catch (RejectedExecutionException closed) {
            return () -> {};
        }
    }

    @Override
    public Cancellable repeat(Duration period, Runnable task) {
        Repetition repetition = new Repetition(period.toNanos(), task);
        repetition.arm();
        return repetition;
    }

    private static void start(Runnable task) {
        Thread.ofVirtual().name("legio-timer-task").start(task);
    }

    private static Cancellable handle(ScheduledFuture<?> future) {
        return () -> future.cancel(false);
    }

    /** A periodic task: each run on its own virtual thread, the next one armed when it ends. */
    private final class Repetition implements Cancellable {
        private final long periodNanos;
        private final Runnable task;
        private volatile boolean cancelled;
        private volatile ScheduledFuture<?> next;

        Repetition(long periodNanos, Runnable task) {
            this.periodNanos = periodNanos;
            this.task = task;
        }

        void arm() {
            if (cancelled) {
                return;
            }
            try {
                next = timers.schedule(() -> start(this::run), periodNanos, TimeUnit.NANOSECONDS);
            } catch (RejectedExecutionException closed) {
                cancelled = true;
            }
        }

        private void run() {
            if (cancelled) {
                return;
            }
            try {
                task.run();
            } catch (RuntimeException | Error e) {
                cancelled = true;
                LOG.log(System.Logger.Level.ERROR, "A periodic task failed and stops repeating", e);
                return;
            }
            arm();
        }

        @Override
        public void cancel() {
            cancelled = true;
            ScheduledFuture<?> pending = next;
            if (pending != null) {
                pending.cancel(false);
            }
        }
    }

    @Override
    public void sleep(Duration duration) throws InterruptedException {
        TimeUnit.NANOSECONDS.sleep(duration.toNanos());
    }

    @Override
    public <T> T await(CompletableFuture<T> future) throws ExecutionException, InterruptedException {
        return future.get();
    }

    @Override
    public <T> T await(CompletableFuture<T> future, Duration timeout)
            throws ExecutionException, TimeoutException, InterruptedException {
        return future.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    @Override
    public void close() {
        timers.shutdownNow();
    }
}
