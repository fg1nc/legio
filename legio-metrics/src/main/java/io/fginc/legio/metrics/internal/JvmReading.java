package io.fginc.legio.metrics.internal;

import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.time.Duration;

/// What the JDK says of this process at one instant, without cache or history. Negative values are
/// unavailable measurements.
///
/// @param uptimeMs time since the JVM started, in milliseconds
/// @param cpuNanos CPU time of the process since it started, in nanoseconds, user and system
/// @param processors processors available to the JVM
/// @param heapUsed bytes currently used in the Java heap
/// @param heapMax maximum heap size in bytes, [Long#MAX_VALUE] without a limit
/// @param directBytes memory used by direct NIO buffers in bytes
/// @param threads live platform threads
/// @param collections garbage collections since the JVM started, across collectors
/// @param collectionMs time they took, in milliseconds
public record JvmReading(
        long uptimeMs,
        long cpuNanos,
        int processors,
        long heapUsed,
        long heapMax,
        long directBytes,
        int threads,
        long collections,
        long collectionMs) {

    /// Reads the current process. Each call asks the JDK again.
    public static JvmReading now() {
        Runtime runtime = Runtime.getRuntime();
        long cpu = ProcessHandle.current()
                .info()
                .totalCpuDuration()
                .map(Duration::toNanos)
                .orElse(-1L);
        long count = 0, time = 0;
        var collectors = ManagementFactory.getGarbageCollectorMXBeans();
        if (collectors.isEmpty()) count = time = -1;
        for (var collector : collectors) {
            long n = collector.getCollectionCount(), ms = collector.getCollectionTime();
            count = n < 0 || count < 0 ? -1 : count + n;
            time = ms < 0 || time < 0 ? -1 : time + ms;
        }
        long direct = ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class).stream()
                .filter(p -> p.getName().equals("direct"))
                .mapToLong(BufferPoolMXBean::getMemoryUsed)
                .findFirst()
                .orElse(-1);
        return new JvmReading(
                ManagementFactory.getRuntimeMXBean().getUptime(),
                cpu,
                runtime.availableProcessors(),
                runtime.totalMemory() - runtime.freeMemory(),
                runtime.maxMemory(),
                direct,
                ManagementFactory.getThreadMXBean().getThreadCount(),
                count,
                time);
    }
}
