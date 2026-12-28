package io.fginc.legio.reports;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/// Local measurements for one web console. No map names, keys or values are retained.
/// The embedded shell has no HTTP map endpoint and reports only its own JVM counters.
public final class Observatory {
    public static final String PATH = "/api/observatory";
    private static final int SECONDS = 30;
    private static final int BUCKETS = SECONDS * 10;
    private static final int CAPACITY = 1024;
    private final Window reads = new Window();
    private final Window writes = new Window();
    private final LongSupplier clock;
    private final long origin;

    public Observatory() {
        this(System::nanoTime);
    }

    Observatory(LongSupplier clock) {
        this.clock = clock;
        this.origin = clock.getAsLong();
    }

    // Count every attempt in 100 ms buckets. The latency ring is independent of the rate counters
    // so bursts above 1,024 lookups never cap throughput. Only the snapshot copy is sorted.
    private static final class Window {
        private final long[] ticks = new long[BUCKETS];
        private final long[] counts = new long[BUCKETS];
        private final long[] errors = new long[BUCKETS];
        private final long[] times = new long[CAPACITY];
        private final long[] durations = new long[CAPACITY];
        private int next;
        private int size;

        void record(long tick, long nanos, boolean failed) {
            int bucket = (int) (tick % BUCKETS);
            if (ticks[bucket] != tick) {
                ticks[bucket] = tick;
                counts[bucket] = errors[bucket] = 0;
            }
            counts[bucket]++;
            if (failed) {
                errors[bucket]++;
                return;
            }
            times[next] = tick;
            durations[next] = nanos;
            next = (next + 1) % CAPACITY;
            if (size < CAPACITY) size++;
        }

        Sample sample(long tick) {
            long count = 0, failures = 0;
            for (int i = 0; i < BUCKETS; i++) {
                if (tick - ticks[i] >= BUCKETS) continue;
                count += counts[i];
                failures += errors[i];
            }
            int n = 0;
            while (n < size && tick - times[(next + CAPACITY - n - 1) % CAPACITY] < BUCKETS) n++;
            long[] result = new long[n];
            for (int i = 0; i < n; i++) result[i] = durations[(next + CAPACITY - i - 1) % CAPACITY];
            return new Sample(count, failures, result);
        }
    }

    private record Sample(long count, long errors, long[] samples) {
        void append(Json json) {
            Arrays.sort(samples);
            json.object()
                    .field("count", count)
                    .field("errors", errors)
                    .name("rate")
                    .value((double) count / SECONDS)
                    .name("errorRate")
                    .value((double) errors / SECONDS)
                    .field("samples", samples.length);
            percentile(json, 50);
            percentile(json, 95);
            percentile(json, 99);
            json.end();
        }

        void percentile(Json json, int rank) {
            json.name("p" + rank + "Ms");
            if (samples.length == 0) json.nullValue();
            else json.value(samples[(samples.length * rank - 1) / 100] / 1_000_000.0);
        }
    }

    private long tick() {
        return (clock.getAsLong() - origin) / 100_000_000L;
    }

    /// Records a completed map lookup, including a miss.
    public void recordRead(long nanos) {
        record(false, nanos, false);
    }

    /// Records one attempted HTTP map operation. The lock never covers the operation itself.
    ///
    /// @param write true for PUT and DELETE, false for GET
    /// @param nanos time spent invoking the map
    /// @param failed true when the map operation threw, in which case latency is excluded
    public synchronized void record(boolean write, long nanos, boolean failed) {
        (write ? writes : reads).record(tick(), nanos, failed);
    }

    /// Returns throughput and errors per second, plus nearest-rank latencies in milliseconds.
    /// A zero rate differs from an unavailable latency. The original reads and p99Ms fields
    /// remain aliases for the successful read sample size and p99.
    public Json snapshot() {
        Sample read, write;
        synchronized (this) {
            long now = tick();
            read = reads.sample(now);
            write = writes.sample(now);
        }
        var runtime = Runtime.getRuntime();
        var result = new Json()
                .object()
                .field("heapUsed", runtime.totalMemory() - runtime.freeMemory())
                .field("heapMax", runtime.maxMemory())
                .field("processors", runtime.availableProcessors())
                .field("elapsedMs", TimeUnit.NANOSECONDS.toMillis(clock.getAsLong()))
                .name("cpuMs");
        ProcessHandle.current()
                .info()
                .totalCpuDuration()
                .map(Duration::toMillis)
                .ifPresentOrElse(result::value, result::nullValue);
        result.field("windowSeconds", SECONDS);
        read.append(result.name("read"));
        write.append(result.name("write"));
        result.field("reads", read.samples().length);
        read.percentile(result, 99);
        return result.end();
    }
}
