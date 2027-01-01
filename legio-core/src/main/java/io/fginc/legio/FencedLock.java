package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import java.time.Duration;
import java.util.Objects;

/**
 * A cluster-wide lock kept by Raft among the CP members, which hands out a <b>fencing token</b> with
 * each acquisition. Get it with {@link CpSubsystem#lock(String)}.
 *
 * <p><b>Why fencing.</b> No lock can promise that its holder still holds it when it acts: a holder
 * that pauses (a long GC, a network partition) may lose the lock, because its CP session expired,
 * while it still believes it holds it, and then write to the guarded resource at the same time as
 * the next owner. The token closes that gap: it strictly increases across all owners of the lock,
 * so pass it with every write to the guarded resource, and have the resource remember the highest
 * token it has seen and refuse a write that carries a lower one. The stale holder's write is then
 * refused instead of corrupting the resource.
 *
 * <pre>{@code
 * FencedLock lock = legio.cp().lock("orders");
 * long token = lock.lock();
 * try {
 *     storage.write(record, token);  // the storage refuses tokens below the highest it has seen
 * } finally {
 *     lock.unlock();
 * }
 * }</pre>
 *
 * <p><b>Owner.</b> The owner is a thread of a member: the lock is reentrant for that thread, which
 * must call {@link #unlock()} once per acquisition, and the same token is returned by each nested
 * acquisition. Another thread, or the same thread on another member, waits.
 *
 * <p><b>Who holds it.</b> {@link #isLockedByCurrentThread()}, {@link #getLockCount()} and {@link
 * #getFence()} answer for the calling thread only. A thread this member knows does not hold the lock gets its answer
 * at once, without network. Otherwise the CP members confirm the hold with a linearizable read, so a hold that the
 * cluster gave up is never reported, even when this member has not learned yet that its session
 * expired; without a majority to confirm it, they throw {@link LegioException}. The answer may be out of date as
 * soon as it returns: the fencing token, not these methods, protects the resource.
 *
 * <p><b>Interruption.</b> {@link #lockInterruptibly()} ends its wait when the thread is interrupted. The
 * interruption and the grant never both happen: either the token is returned, the thread holds the
 * lock and its interrupt flag stays set, or {@link InterruptedException} is thrown and the acquisition is given
 * back, its place in the queue included. A member that is cut off gives it back once it reaches the
 * CP members again, or when its session expires. A thread that takes the lock again before that finds its own place:
 * nobody owned the lock in between, so it may get a token it already had, never a lower one.
 *
 * <pre>{@code
 * try {
 *     long token = lock.lockInterruptibly();
 *     try { storage.write(record, token); } finally { lock.unlock(); }
 * } catch (InterruptedException e) {
 *     // this call took nothing: do not unlock
 * }
 * }</pre>
 *
 * <p><b>Holder failure.</b> The lock belongs to the CP session of the member, which the member keeps
 * alive in the background. When the member dies or stays cut from a majority of the CP members for
 * the session TTL ({@link LegioConfig.Builder#cpSessionTtl(Duration)}, default 30 seconds), the
 * session expires and the lock is free; the next owner gets a higher token, and an unlock by the old
 * holder throws {@link IllegalMonitorStateException}.
 *
 * <p><b>Cost.</b> Each acquisition and release is a Raft command (a majority round trip). A waiting
 * thread takes a place in the lock's queue, one command however long it waits, and is granted the
 * lock in its turn as soon as it is freed, first come first served; {@link #isLocked()} is a
 * linearizable read with no log entry. The operations throw
 * {@link LegioException} when no majority of the CP members answers within the operation timeout, and
 * a thread that waits for the lock gets one, holding nothing, when its member stops.
 */
public abstract class FencedLock {

    /** The token of an acquisition that did not happen; real tokens are positive. */
    public static final long INVALID_FENCE = 0;

    private final String name;

    protected FencedLock(String name) {
        this.name = Objects.requireNonNull(name, "name");
    }

    /// {@return the name of this lock, shared by every member}
    public String name() {
        return name;
    }

    /**
     * Takes the lock, waiting as long as another owner holds it. An interruption ends the wait with a
     * {@link LegioException}, the interrupt flag set, and gives the acquisition back as {@link
     * #lockInterruptibly()} does.
     *
     * @return the fencing token of this acquisition, positive; pass it to the guarded resource
     */
    public abstract long lock();

    /**
     * Takes the lock, waiting as long as another owner holds it, unless the thread is interrupted. A
     * thread already interrupted takes nothing and sends nothing. A thread that already held the lock
     * keeps its earlier acquisitions when it gets the exception.
     *
     * @return the fencing token of this acquisition, positive. When the interruption came with the
     *     grant, the interrupt flag is set too, and the lock is held: release it
     * @throws InterruptedException when the thread was interrupted first; this call holds nothing, and
     *     the interrupt flag is cleared
     */
    public abstract long lockInterruptibly() throws InterruptedException;

    /// Takes the lock if it becomes free within `timeout` ([Duration#ZERO]: only if free now).
    ///
    /// @param timeout maximum time to wait for acquisition
    /// @return the fencing token, or [#INVALID_FENCE] when the lock stayed taken
    public abstract long tryLock(Duration timeout);

    /**
     * Releases one acquisition by the current thread; the lock is free once every nested acquisition
     * is released. An interrupted thread releases it all the same and keeps its interrupt flag.
     *
     * @throws UnknownOutcomeException if the release may have applied but its answer was lost.
     *     Check {@link #getLockCount()} before calling again to avoid releasing another hold
     * @throws IllegalMonitorStateException when the current thread does not hold the lock, for
     *     instance after the session of this member expired
     */
    public abstract void unlock();

    /// {@return whether some owner, on any member, holds the lock now} A holder whose session ran out
    /// still counts until the next command of the group (a heartbeat, an attempt to take a lock) ends it.
    public abstract boolean isLocked();

    /// {@return whether the current thread holds the lock now} `false` for a thread that never took it, that
    /// released it, or whose hold ended with the session of this member.
    ///
    /// @throws LegioException when this member knows of a hold and no majority of the CP members can
    ///     confirm it
    public abstract boolean isLockedByCurrentThread();

    /// {@return how many times the current thread holds the lock, the number of [#unlock()] calls it still
    /// owes} 0 whenever [#isLockedByCurrentThread()] is false, also when another thread holds the lock.
    ///
    /// @throws LegioException when this member knows of a hold and no majority of the CP members can
    ///     confirm it
    public abstract int getLockCount();

    /// {@return the fencing token of the current thread, the one its acquisitions returned}
    ///
    /// @throws IllegalMonitorStateException when the current thread does not hold the lock, or no longer
    ///     does because the session of this member expired
    /// @throws LegioException when this member knows of a hold and no majority of the CP members can
    ///     confirm it
    public abstract long getFence();

    @Override
    public String toString() {
        return "FencedLock[" + name + "]";
    }
}
