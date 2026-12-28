package io.fginc.legio.metrics.internal;

import io.fginc.legio.JvmInfo;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/// On-demand JVM measurements. No polling thread or management lookup on member startup.
public final class JvmSampler implements JvmInfo.Sampler {
    private JvmInfo cached;
    private long sampledNanos;
    private long cpuNanos = -1;

    /// Cache per member, shared across every caller. Avoid counting JVM pauses during long gaps.
    @Override
    public synchronized JvmInfo sample(String uuid, long generation) {
        long now = System.nanoTime();
        long elapsed = now - sampledNanos;
        boolean sameProcess = cached != null && cached.generation() == generation;
        if (sameProcess && elapsed < TimeUnit.SECONDS.toNanos(1)) return cached;
        Runtime runtime = Runtime.getRuntime();
        long cpu = ProcessHandle.current()
                .info()
                .totalCpuDuration()
                .map(Duration::toNanos)
                .orElse(-1L);
        int percent = sameProcess && cpuNanos >= 0 && cpu >= cpuNanos && elapsed <= TimeUnit.SECONDS.toNanos(10)
                ? (int) Math.min(100, Math.round(100.0 * (cpu - cpuNanos) / elapsed / runtime.availableProcessors()))
                : -1;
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
        cached = new JvmInfo(
                uuid,
                generation,
                System.currentTimeMillis(),
                Runtime.version().toString(),
                ManagementFactory.getRuntimeMXBean().getUptime(),
                percent,
                runtime.totalMemory() - runtime.freeMemory(),
                runtime.maxMemory(),
                direct,
                ManagementFactory.getThreadMXBean().getThreadCount(),
                count,
                time);
        cpuNanos = cpu;
        sampledNanos = now;
        return cached;
    }
}
