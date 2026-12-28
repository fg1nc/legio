package io.fginc.legio.spi;

/** Physical time as Legio reads it. Tests replace it with a simulated clock. */
public interface Clock {

    /// Wall-clock time in milliseconds since the epoch: the physical part of the hybrid logical clock that
    /// dates writes, and the age of removal markers. May jump backwards (NTP); Legio keeps its write dates
    /// increasing anyway.
    ///
    /// @return the wall-clock reading in epoch milliseconds
    long millis();

    /// Monotonic time in nanoseconds, used for timeouts and failure detection.
    ///
    /// @return a monotonic reading suitable for measuring elapsed time
    long nanos();
}
