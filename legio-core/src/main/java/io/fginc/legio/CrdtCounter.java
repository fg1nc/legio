package io.fginc.legio;

import java.util.function.LongSupplier;

/** Signed, eventually consistent counter. Local reads include all changes seen so far. */
public interface CrdtCounter extends LongSupplier, io.fginc.legio.api.Services.Counter {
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
}
