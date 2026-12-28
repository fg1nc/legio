package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import java.time.Duration;
import java.util.Objects;

/**
 * A counting semaphore kept by Raft among the CP members, to bound how many members use a resource
 * at once. Get it with {@link CpSubsystem#semaphore(String)}, then give it its permits once with
 * {@link #init(int)}; until then it has none.
 *
 * <p><b>Permits belong to the member.</b> Permits taken by a member are tied to its CP session: any
 * thread of that member may release them, and when the member dies or stays cut from a majority
 * of the CP members for the session TTL ({@link LegioConfig.Builder#cpSessionTtl(Duration)}), they go
 * back to the semaphore by themselves. A member releases only permits it holds.
 *
 * <p><b>Cost.</b> Each acquire and release is a Raft command (a majority round trip); a waiting
 * acquire takes a place in the semaphore's queue, one command however long it waits, and gets its
 * permits in its turn: first come first served, a later acquire never passes an earlier one that
 * waits for more permits. {@link #availablePermits()} is a
 * linearizable read with no log entry. The operations throw {@link LegioException} when no majority
 * of the CP members answers within the operation timeout.
 */
public abstract class CpSemaphore {

    private final String name;

    protected CpSemaphore(String name) {
        this.name = Objects.requireNonNull(name, "name");
    }

    /// {@return the name of this semaphore, shared by every member}
    public String name() {
        return name;
    }

    /// Gives the semaphore `permits` if it was never initialized; whether it did. Every member may call it
    /// at start: the first call wins and the others change nothing.
    ///
    /// @param permits number of permits for this operation
    /// @return whether this caller initialized the semaphore
    public abstract boolean init(int permits);

    /// Takes `permits`, waiting as long as fewer are free.
    ///
    /// @param permits number of permits for this operation
    public abstract void acquire(int permits);

    /// Takes `permits` if as many become free within `timeout` ([Duration#ZERO]: only if free now);
    /// whether it took them.
    ///
    /// @param permits number of permits for this operation
    /// @param timeout maximum time to wait for acquisition
    /// @return whether the requested permits were acquired in time
    public abstract boolean tryAcquire(int permits, Duration timeout);

    /// Gives back `permits` taken by this member.
    ///
    /// @param permits number of permits for this operation
    /// @throws IllegalStateException when this member holds fewer, for instance after its session
    ///     expired and gave them back
    public abstract void release(int permits);

    /// Permits free now.
    ///
    /// @return the current number of unclaimed permits
    public abstract int availablePermits();

    @Override
    public String toString() {
        return "CpSemaphore[" + name + "]";
    }
}
