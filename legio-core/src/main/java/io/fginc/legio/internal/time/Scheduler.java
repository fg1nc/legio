package io.fginc.legio.internal.time;

/// A scheduler whose lifecycle belongs exclusively to the member.
public interface Scheduler extends io.fginc.legio.spi.ServiceScheduler {
    void close();
}
