package io.fginc.legio;

import io.fginc.legio.api.CounterSession;
import java.util.function.LongSupplier;

/**
 * Signed, eventually consistent counter. Local reads include all changes seen so far. Every value returned
 * is the total of this member's copy at that moment, never the total of the cluster. On overflow the total
 * wraps around.
 */
public interface CrdtCounter extends LongSupplier, io.fginc.legio.api.Services.Counter, CounterSession.Copy {
    /// {@return the sum visible on this member} Changes from other members may still be in transit.
    @Override
    long get();

    /// Reads the local total via [#get()] for use as a [LongSupplier].
    ///
    /// @return the sum currently visible on this member
    @Override
    long getAsLong();

    /// Adds a signed delta on this member and returns the locally visible total. Other members learn the
    /// change asynchronously.
    ///
    /// @param delta signed amount to apply to the counter
    /// @return the locally visible sum including this update
    @Override
    long addAndGet(long delta);

    /// Adds one and returns the new local total. Concurrent increments on other members can return the
    /// same number.
    ///
    /// @return the local total after adding one
    @Override
    long incrementAndGet();

    /// Subtracts one and returns the new local total, which may be negative.
    ///
    /// @return the local total after subtracting one
    @Override
    long decrementAndGet();

    /// Subtracts `delta` and returns the new local total.
    ///
    /// @param delta signed amount to take off the counter
    /// @return the local total after the change
    @Override
    default long subtractAndGet(long delta) {
        return addAndGet(-delta);
    }

    /// Adds `delta` and returns the local total just before the change. Both happen in one step on this
    /// member. Another member can return the same number at the same time.
    ///
    /// @param delta signed amount to apply to the counter
    /// @return the local total without this update
    @Override
    default long getAndAdd(long delta) {
        return addAndGet(delta) - delta;
    }

    /// Adds one and returns the local total just before the change.
    ///
    /// @return the local total without this update
    @Override
    default long getAndIncrement() {
        return getAndAdd(1);
    }

    /// Subtracts one and returns the local total just before the change.
    ///
    /// @return the local total without this update
    @Override
    default long getAndDecrement() {
        return getAndAdd(-1);
    }

    /// Subtracts `delta` and returns the local total just before the change.
    ///
    /// @param delta signed amount to take off the counter
    /// @return the local total without this update
    @Override
    default long getAndSubtract(long delta) {
        return getAndAdd(-delta);
    }

    /// A session on this member's copy. That copy never goes back while the member runs, so the session never
    /// throws [io.fginc.legio.api.StaleReplicaException]. To follow a user from one member to another, hand
    /// the observation of [#read(String)] over yourself.
    ///
    /// @return a new session, see [CounterSession]
    @Override
    default CounterSession session() {
        return CounterSession.on(this);
    }

    /// Reads this member's copy, if it holds every change of an earlier reading, made here or on another member.
    ///
    /// @param observation what an earlier reading included, or `""` to accept the copy as it is
    /// @return the local total and what it includes
    /// @throws io.fginc.legio.api.StaleReplicaException if this copy lacks one of those changes
    /// @throws IllegalArgumentException if the text is not an observation
    @Override
    CounterSession.Reading read(String observation);

    /// Adds `delta` to this member's copy, if it holds every change of an earlier reading. The check and the
    /// change are one step.
    ///
    /// @param delta signed amount to apply to the counter
    /// @param observation what an earlier reading included, or `""` to accept the copy as it is
    /// @return the local total and what it includes, this change among others
    /// @throws io.fginc.legio.api.StaleReplicaException if this copy lacks one of those changes. It is unchanged
    /// @throws IllegalArgumentException if the text is not an observation
    @Override
    CounterSession.Reading add(long delta, String observation);
}
