package io.fginc.legio.sim;

import io.fginc.legio.spi.Clock;

/** A wall clock moved by {@link #offset}; its monotonic clock is the machine's. */
final class SimWallClock implements Clock {
    volatile Clock base;
    volatile long offset;

    @Override
    public long millis() {
        return base.millis() + offset;
    }

    @Override
    public long nanos() {
        return base.nanos();
    }
}
