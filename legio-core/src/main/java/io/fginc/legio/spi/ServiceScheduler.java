package io.fginc.legio.spi;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/**
 * Runs a node's background work and timers, and every wait of its threads. A node never starts a
 * thread, sleeps or blocks on a future by itself: it asks its scheduler, so that a simulation can
 * run the whole node in virtual time, one step at a time, in an order replayed from a seed.
 *
 * <p>Rules for code that runs on a scheduler:
 * <ul>
 *   <li>Wait only through {@link #sleep} and {@link #await}; never {@code Thread.sleep},
 *       {@code Future.get}, {@code CompletableFuture.orTimeout} or another executor. A wait that
 *       bypasses the scheduler stalls a simulation.</li>
 *   <li>Never wait while holding a lock another task may need: in a simulation only one task
 *       runs at a time, so that other task would block the whole cluster.</li>
 *   <li>Callbacks on futures ({@code whenComplete}, {@code thenApply}) run on the thread that
 *       completes the future and must not wait at all.</li>
 * </ul>
 *
 * <p>Time is the scheduler's own: delays and timeouts count in real time for a system scheduler,
 * in virtual time in a simulation. The node's {@link io.fginc.legio.spi.Clock} must read the same time.
 */
public interface ServiceScheduler {

    /** Handle of a delayed or periodic task. */
    @FunctionalInterface
    interface Cancellable {

        /** The task does not start again; a run in progress finishes. Idempotent. */
        void cancel();
    }

    /** Starts {@code task} now, concurrently with the caller. {@code name} labels its thread. */
    void execute(String name, Runnable task);

    /** Bounded user task. Simulations retain the ordinary deterministic execution path. */
    default void executeCompute(String name, Runnable task) {
        execute(name, task);
    }

    /** Runs {@code task} once after {@code delay}. */
    Cancellable schedule(Duration delay, Runnable task);

    /**
     * Runs {@code task} every {@code period}, counted from the end of the previous run; the first
     * run is one period from now. The task must not throw: an exception may end the repetition.
     */
    Cancellable repeat(Duration period, Runnable task);

    /** Blocks the calling task for {@code duration}. */
    void sleep(Duration duration) throws InterruptedException;

    /** Blocks until {@code future} completes; returns its value or throws its failure. */
    <T> T await(CompletableFuture<T> future) throws ExecutionException, InterruptedException;

    /**
     * Blocks until {@code future} completes or {@code timeout} elapses. The future is left as it
     * is on timeout.
     */
    <T> T await(CompletableFuture<T> future, Duration timeout)
            throws ExecutionException, TimeoutException, InterruptedException;

    /** Cancels every delayed and periodic task; later ones are ignored. Idempotent. */
}
