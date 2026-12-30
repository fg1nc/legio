package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongFunction;
import java.util.function.LongUnaryOperator;

/**
 * A {@code long} kept by Raft among the CP members: every change is applied once, in one order seen
 * by all members, and a read sees every change that completed before it. Unlike {@link CrdtCounter},
 * which stays available in a partition, it needs a majority of the CP members, and in exchange
 * supports {@link #set} and {@link #compareAndSet}. Get it with {@link CpSubsystem#atomicLong(String)};
 * it starts at 0. Additions wrap around like those of {@link java.util.concurrent.atomic.AtomicLong}.
 *
 * <p><b>Cost.</b> A change is a Raft command (a majority round trip); a read is a linearizable read
 * on the leader, with no log entry.
 *
 * <p><b>Failures.</b> A change that returned is applied, once, whatever happens to the leader
 * afterwards. A command sent again after a lost answer or a change of leader carries the same
 * identity, so the group applies it once and answers it the same way. An operation that gets no
 * answer from a majority of the CP members within the operation timeout fails:
 * <ul>
 *   <li>a change that was sent, or whose caller was interrupted, throws {@link
 *       UnknownOutcomeException}: it may have been applied, once, or not at all, and may still be
 *       applied shortly after. Read the value before deciding whether to try again;</li>
 *   <li>any other failure throws another {@link LegioException}: the value was not changed.</li>
 * </ul>
 *
 * <p><b>Functions.</b> {@link #alter}, {@link #alterAndGet}, {@link #getAndAlter} and {@link #apply}
 * run their function in this JVM and never send it: the other members need neither its class nor
 * its determinism, and only plain numbers enter the replicated log, so a function cannot make two
 * copies differ. A change reads the value, runs the function, then replaces the value if it still is
 * the one read; otherwise it starts again after a short random pause. Hence the rules for a function
 * that changes the value:
 * <ul>
 *   <li>It <b>may run several times</b> for one call, once per attempt, each time with a fresh
 *       value. Only the result of the last run is kept, so it must have no side effect (no message
 *       sent, no counter incremented) and be short: the longer it runs, the likelier a conflict.</li>
 *   <li>It <b>need not be deterministic</b>. A function that reads a clock or draws a random number
 *       may give another result at the next attempt; the one kept is computed from the value it
 *       replaces.</li>
 *   <li>It runs <b>no more once the replacement was sent</b> without an answer: the call throws {@link
 *       UnknownOutcomeException}, as {@link #compareAndSet} does.</li>
 *   <li>An exception it throws goes to the caller, and the value is not changed. A result equal to
 *       the value it was given writes nothing.</li>
 *   <li>Values are compared, not versions: a value changed, then changed back, between the read and
 *       the replacement does not count as a conflict.</li>
 * </ul>
 * After a whole operation timeout of conflicts the call throws {@link CpConflictException}, with
 * nothing applied. Prefer {@link #addAndGet} when it is enough: one command, never a conflict.
 *
 * <p><b>Asynchronous variants.</b> A method ending in {@code Async} returns at once and never blocks
 * its caller. No thread of this member waits for the group: short virtual threads send the command and
 * deliver the answer (the leader keeps one virtual thread per command that another member forwards to
 * it). Only a variant that takes a function keeps one virtual thread here for the duration of the
 * call; the function runs on it. The future fails with the exceptions that the synchronous method throws,
 * after the same delays. In addition:
 * <ul>
 *   <li>At most {@value #MAX_ASYNC} asynchronous calls are in progress on one member, over all its
 *       atomic longs, until their futures complete. One more fails at once with a {@link
 *       LegioException}, with nothing sent. Synchronous calls are not counted.</li>
 *   <li>Two calls in progress together may apply in either order. Chain them ({@code thenCompose})
 *       when the order matters.</li>
 *   <li>Cancelling or completing the future does not withdraw the command, which keeps its place
 *       until it ends.</li>
 *   <li>The actions chained to the future run on a virtual thread of their own, where they may
 *       block.</li>
 * </ul>
 */
public abstract class CpAtomicLong {

    /** Asynchronous calls that one member may have in progress, over all its atomic longs. */
    public static final int MAX_ASYNC = 1024;

    private final String name;

    protected CpAtomicLong(String name) {
        this.name = Objects.requireNonNull(name, "name");
    }

    /// {@return the name of this value, shared by every member}
    public String name() {
        return name;
    }

    /// {@return the current value}
    public abstract long get();

    /// Replaces the value.
    ///
    /// @param value new counter value
    public abstract void set(long value);

    /// Replaces the value and returns the one before, in one command.
    ///
    /// @param value new counter value
    /// @return the value replaced
    public abstract long getAndSet(long value);

    /// Adds `delta` and returns the new value.
    ///
    /// @param delta signed amount to apply to the counter
    /// @return the value after applying the change
    public abstract long addAndGet(long delta);

    /// Adds `delta` and returns the value before.
    ///
    /// @param delta signed amount to apply to the counter
    /// @return the value before applying the change
    public abstract long getAndAdd(long delta);

    /// Adds one and returns the new value.
    ///
    /// @return the counter value after the increment
    public abstract long incrementAndGet();

    /// Subtracts one and returns the new value.
    ///
    /// @return the counter value after the decrement
    public long decrementAndGet() {
        return addAndGet(-1);
    }

    /// Adds one and returns the value before.
    ///
    /// @return the counter value before the increment
    public long getAndIncrement() {
        return getAndAdd(1);
    }

    /// Subtracts one and returns the value before.
    ///
    /// @return the counter value before the decrement
    public long getAndDecrement() {
        return getAndAdd(-1);
    }

    /// Sets the value to `update` if it is `expected`; whether it did.
    ///
    /// @param expected current value required for the change
    /// @param update new value to install if the comparison succeeds
    /// @return whether this call changed the value as requested
    public abstract boolean compareAndSet(long expected, long update);

    /// Replaces the value by what `function` makes of it.
    ///
    /// @param function gives the new value from the current one; may run several times, see the class
    ///     documentation
    /// @throws CpConflictException when other changes kept coming between the read and the replacement
    ///     for a whole operation timeout: nothing was applied
    public void alter(LongUnaryOperator function) {
        alterAndGet(function);
    }

    /// Replaces the value by what `function` makes of it and returns the new value.
    ///
    /// @param function gives the new value from the current one; may run several times, see the class
    ///     documentation
    /// @return the value after the change
    /// @throws CpConflictException when other changes kept coming between the read and the replacement
    ///     for a whole operation timeout: nothing was applied
    public abstract long alterAndGet(LongUnaryOperator function);

    /// Replaces the value by what `function` makes of it and returns the value before.
    ///
    /// @param function gives the new value from the current one; may run several times, see the class
    ///     documentation
    /// @return the value that the function was given and that the change replaced
    /// @throws CpConflictException when other changes kept coming between the read and the replacement
    ///     for a whole operation timeout: nothing was applied
    public abstract long getAndAlter(LongUnaryOperator function);

    /// Reads the value and returns what `function` makes of it, without changing it. The function runs
    /// once, in this JVM.
    ///
    /// @param <R> result type of the function
    /// @param function gives the result from the current value
    /// @return what the function returned, possibly `null`
    public <R> R apply(LongFunction<R> function) {
        Objects.requireNonNull(function, "function");
        return function.apply(get());
    }

    /// [#get] without blocking.
    ///
    /// @return a future of the current value
    public abstract CompletableFuture<Long> getAsync();

    /// [#set] without blocking.
    ///
    /// @param value new counter value
    /// @return a future that completes once the change is applied
    public abstract CompletableFuture<Void> setAsync(long value);

    /// [#getAndSet] without blocking.
    ///
    /// @param value new counter value
    /// @return a future of the value replaced
    public abstract CompletableFuture<Long> getAndSetAsync(long value);

    /// [#addAndGet] without blocking.
    ///
    /// @param delta signed amount to apply to the counter
    /// @return a future of the value after the change
    public abstract CompletableFuture<Long> addAndGetAsync(long delta);

    /// [#getAndAdd] without blocking.
    ///
    /// @param delta signed amount to apply to the counter
    /// @return a future of the value before the change
    public abstract CompletableFuture<Long> getAndAddAsync(long delta);

    /// [#incrementAndGet] without blocking.
    ///
    /// @return a future of the value after the increment
    public CompletableFuture<Long> incrementAndGetAsync() {
        return addAndGetAsync(1);
    }

    /// [#decrementAndGet] without blocking.
    ///
    /// @return a future of the value after the decrement
    public CompletableFuture<Long> decrementAndGetAsync() {
        return addAndGetAsync(-1);
    }

    /// [#getAndIncrement] without blocking.
    ///
    /// @return a future of the value before the increment
    public CompletableFuture<Long> getAndIncrementAsync() {
        return getAndAddAsync(1);
    }

    /// [#getAndDecrement] without blocking.
    ///
    /// @return a future of the value before the decrement
    public CompletableFuture<Long> getAndDecrementAsync() {
        return getAndAddAsync(-1);
    }

    /// [#compareAndSet] without blocking.
    ///
    /// @param expected current value required for the change
    /// @param update new value to install if the comparison succeeds
    /// @return a future telling whether this call changed the value as requested
    public abstract CompletableFuture<Boolean> compareAndSetAsync(long expected, long update);

    /// [#alter] without blocking; the function runs on a virtual thread.
    ///
    /// @param function gives the new value from the current one; may run several times, see the class
    ///     documentation
    /// @return a future that completes once the change is applied
    public abstract CompletableFuture<Void> alterAsync(LongUnaryOperator function);

    /// [#alterAndGet] without blocking; the function runs on a virtual thread.
    ///
    /// @param function gives the new value from the current one; may run several times, see the class
    ///     documentation
    /// @return a future of the value after the change
    public abstract CompletableFuture<Long> alterAndGetAsync(LongUnaryOperator function);

    /// [#getAndAlter] without blocking; the function runs on a virtual thread.
    ///
    /// @param function gives the new value from the current one; may run several times, see the class
    ///     documentation
    /// @return a future of the value that the change replaced
    public abstract CompletableFuture<Long> getAndAlterAsync(LongUnaryOperator function);

    /// [#apply] without blocking; the function runs once, on a virtual thread.
    ///
    /// @param <R> result type of the function
    /// @param function gives the result from the current value
    /// @return a future of what the function returned
    public abstract <R> CompletableFuture<R> applyAsync(LongFunction<R> function);

    @Override
    public String toString() {
        return "CpAtomicLong[" + name + "]";
    }
}
