package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import java.util.Objects;

/**
 * A {@code long} kept by Raft among the CP members: every change is applied once, in one order seen
 * by all members, and a read sees every change that completed before it. Unlike {@link CrdtCounter},
 * which stays available in a partition, it needs a majority of the CP members, and in exchange
 * supports {@link #set} and {@link #compareAndSet}. Get it with {@link CpSubsystem#atomicLong(String)};
 * it starts at 0.
 *
 * <p><b>Cost.</b> A change is a Raft command (a majority round trip); a read is a linearizable read
 * on the leader, with no log entry. The operations throw {@link LegioException} when no majority of
 * the CP members answers within the operation timeout; a change that failed so may still have been
 * applied, once.
 */
public abstract class CpAtomicLong {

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

    /// Sets the value to `update` if it is `expected`; whether it did.
    ///
    /// @param expected current value required for the change
    /// @param update new value to install if the comparison succeeds
    /// @return whether this call changed the value as requested
    public abstract boolean compareAndSet(long expected, long update);

    @Override
    public String toString() {
        return "CpAtomicLong[" + name + "]";
    }
}
