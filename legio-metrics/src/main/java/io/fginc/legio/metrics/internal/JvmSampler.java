package io.fginc.legio.metrics.internal;

import io.fginc.legio.JvmInfo;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/// On-demand JVM measurements. No polling thread or management lookup on member startup.
public final class JvmSampler implements JvmInfo.Sampler {
    private final LongSupplier clock;
    private final Supplier<JvmReading> process;
    private JvmInfo cached;
    private long sampledNanos;
    private long cpuNanos = -1;

    /// Reads this process.
    public JvmSampler() {
        this(System::nanoTime, JvmReading::now);
    }

    /// Reads another source than this process.
    ///
    /// @param clock elapsed time in nanoseconds, as [System#nanoTime()]
    /// @param process called when the cache is too old
    public JvmSampler(LongSupplier clock, Supplier<JvmReading> process) {
        this.clock = clock;
        this.process = process;
    }

    /// Cache per member, shared across every caller. Avoid counting JVM pauses during long gaps.
    @Override
    public synchronized JvmInfo sample(String uuid, long generation) {
        long now = clock.getAsLong();
        long elapsed = now - sampledNanos;
        boolean sameProcess = cached != null && cached.generation() == generation;
        if (sameProcess && elapsed < TimeUnit.SECONDS.toNanos(1)) return cached;
        var reading = process.get();
        long cpu = reading.cpuNanos();
        int percent = sameProcess && cpuNanos >= 0 && cpu >= cpuNanos && elapsed <= TimeUnit.SECONDS.toNanos(10)
                ? (int) Math.min(100, Math.round(100.0 * (cpu - cpuNanos) / elapsed / reading.processors()))
                : -1;
        cached = new JvmInfo(
                uuid,
                generation,
                System.currentTimeMillis(),
                Runtime.version().toString(),
                reading.uptimeMs(),
                percent,
                reading.heapUsed(),
                reading.heapMax(),
                reading.directBytes(),
                reading.threads(),
                reading.collections(),
                reading.collectionMs());
        cpuNanos = cpu;
        sampledNanos = now;
        return cached;
    }
}
