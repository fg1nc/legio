package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import java.time.Duration;
import java.util.Objects;

/**
 * A counting semaphore kept by Raft among the CP members, to bound how many members use a resource
 * at once. Get it with {@link CpSubsystem#semaphore(String)}, then give it its permits once with
 * {@link #init(int)}; until then it has none. {@link #increasePermits(int)} and {@link
 * #reducePermits(int)} change their number later, while the semaphore is in use.
 *
 * <p><b>Permits belong to the member.</b> Permits taken by a member are tied to its CP session: any
 * thread of that member may release them, and when the member dies or stays cut from a majority
 * of the CP members for the session TTL ({@link LegioConfig.Builder#cpSessionTtl(Duration)}), they go
 * back to the semaphore by themselves. A member releases only permits it holds.
 *
 * <pre>{@code
 * CpSemaphore connections = legio.cp().semaphore("connections");
 * connections.init(10);
 * if (connections.tryAcquire(Duration.ofSeconds(2))) {
 *     try { query(); } finally { connections.release(); }
 * }
 * connections.reducePermits(6); // the database slows down: 4 at once, as soon as enough come back
 * connections.increasePermits(6); // it recovered: the members that wait go on at once
 * }</pre>
 *
 * <p><b>Total.</b> The total is the free permits plus those the members hold. It stays between 0 and
 * {@link Integer#MAX_VALUE}: a change beyond is refused and changes nothing. Acquiring, draining and
 * releasing leave it as it is.
 *
 * <p><b>Cost.</b> Each acquire and release is a Raft command (a majority round trip); a waiting
 * acquire takes a place in the semaphore's queue, one command however long it waits, and gets its
 * permits in its turn: first come first served, a later acquire never passes an earlier one that
 * waits for more permits. {@link #availablePermits()} is a
 * linearizable read with no log entry. The operations throw {@link LegioException} when no majority
 * of the CP members answers within the operation timeout, and a thread that waits for permits gets
 * one, holding nothing, when its member stops.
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

    /// Takes one permit, waiting as long as none is free.
    public void acquire() {
        acquire(1);
    }

    /// Takes `permits` if as many become free within `timeout` ([Duration#ZERO]: only if free now);
    /// whether it took them.
    ///
    /// @param permits number of permits for this operation
    /// @param timeout maximum time to wait for acquisition
    /// @return whether the requested permits were acquired in time
    public abstract boolean tryAcquire(int permits, Duration timeout);

    /// Takes one permit if it is free now and nobody waits for it; whether it took it.
    ///
    /// @return whether the permit was acquired
    public boolean tryAcquire() {
        return tryAcquire(1, Duration.ZERO);
    }

    /// Takes one permit if it becomes free within `timeout` ([Duration#ZERO]: only if free now); whether
    /// it took it.
    ///
    /// @param timeout maximum time to wait for acquisition
    /// @return whether the permit was acquired in time
    public boolean tryAcquire(Duration timeout) {
        return tryAcquire(1, timeout);
    }

    /// Gives back `permits` taken by this member.
    ///
    /// @param permits number of permits for this operation
    /// @throws UnknownOutcomeException if the release may have applied but its answer was lost.
    ///     Calling again could release more permits than intended
    /// @throws IllegalStateException when this member holds fewer, for instance after its session
    ///     expired and gave them back
    public abstract void release(int permits);

    /// Gives back one permit taken by this member.
    ///
    /// @throws UnknownOutcomeException if the release may have applied. Do not retry blindly
    /// @throws IllegalStateException when this member holds none
    public void release() {
        release(1);
    }

    /// Permits free now. Below 0 after [#reducePermits(int)] removed more than were free: as many must
    /// come back before anyone takes one.
    ///
    /// @return the current number of unclaimed permits
    public abstract int availablePermits();

    /// Takes every free permit at once, without waiting; how many. This member then holds them and
    /// gives them back with [#release(int)]. Takes none, and returns 0, while an earlier acquire waits:
    /// the free permits are kept for its turn.
    ///
    /// @return the number of permits taken, 0 or more
    public abstract int drainPermits();

    /// Adds `permits` to the total. The members that wait and can now go get theirs at once, in their
    /// turn. The new permits belong to nobody: any member may acquire them.
    ///
    /// @param permits number of permits to add, 0 or more
    /// @throws IllegalArgumentException when `permits` is negative
    /// @throws IllegalStateException when the semaphore was never initialized, or its total would exceed
    ///     [Integer#MAX_VALUE]; nothing changed
    /// @throws UnknownOutcomeException when the answer was lost: the change is applied once or not at all
    public abstract void increasePermits(int permits);

    /// Removes `permits` from the total, without waiting and without taking any back from its holders.
    /// When fewer are free, [#availablePermits()] falls below 0 and the next releases fill the gap before
    /// anyone acquires again. An acquire that already waits keeps its place, even for more permits than
    /// the semaphore now has: it ends when permits are added, or at its timeout.
    ///
    /// @param permits number of permits to remove, 0 or more
    /// @throws IllegalArgumentException when `permits` is negative
    /// @throws IllegalStateException when the semaphore was never initialized, or has fewer permits, free
    ///     and held together; nothing changed
    /// @throws UnknownOutcomeException when the answer was lost: the change is applied once or not at all
    public abstract void reducePermits(int permits);

    @Override
    public String toString() {
        return "CpSemaphore[" + name + "]";
    }
}
