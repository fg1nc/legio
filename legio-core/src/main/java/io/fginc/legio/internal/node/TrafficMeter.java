package io.fginc.legio.internal.node;

import io.fginc.legio.MapTraffic;
import io.fginc.legio.MapTraffic.Histogram;
import java.util.Arrays;
import java.util.HashMap;
import java.util.function.LongSupplier;

/// One meter per member. No background timer and no per-call storage. Allocate each
/// second's counters only on use and reuse them after the window wraps.
public final class TrafficMeter {
    // At most 45 bits of nanoseconds (over 9 hours), 32 subdivisions per octave.
    static final int BINS = 41 * 32;
    private static final long MAX_NS = (1L << 45) - 1;
    private final LongSupplier nanos;
    private final long origin;
    private final Window javaReads = new Window(), javaWrites = new Window();
    private final Window httpReads = new Window(), httpWrites = new Window();

    TrafficMeter(LongSupplier nanos) {
        this.nanos = nanos;
        origin = nanos.getAsLong();
    }

    private long second() {
        return (nanos.getAsLong() - origin) / 1_000_000_000;
    }

    public void record(boolean http, boolean write, long duration, boolean failed) {
        Window window = http ? (write ? httpWrites : httpReads) : (write ? javaWrites : javaReads);
        window.record(duration, failed);
    }

    MapTraffic sample(String uuid, long generation) {
        return new MapTraffic(
                uuid,
                generation,
                System.currentTimeMillis(),
                javaReads.snapshot(),
                javaWrites.snapshot(),
                httpReads.snapshot(),
                httpWrites.snapshot());
    }

    private final class Window {
        private final long[][] counts = new long[MapTraffic.SECONDS][];
        private final long[] errors = new long[MapTraffic.SECONDS];
        private final long[] seconds = new long[MapTraffic.SECONDS];

        synchronized void record(long duration, boolean failed) {
            long now = second();
            int slot = (int) (now % MapTraffic.SECONDS);
            if (counts[slot] == null) counts[slot] = new long[BINS];
            if (seconds[slot] != now) {
                seconds[slot] = now;
                errors[slot] = 0;
                Arrays.fill(counts[slot], 0);
            }
            if (failed) {
                errors[slot]++;
                return;
            }
            long ns = Math.clamp(duration, 0L, MAX_NS);
            int shift = Math.max(0, 58 - Long.numberOfLeadingZeros(ns));
            counts[slot][(int) (ns >>> shift) + 32 * shift]++;
        }

        Histogram snapshot() {
            long[] totals = new long[BINS];
            long failures = 0;
            synchronized (this) {
                long now = second();
                for (int i = 0; i < counts.length; i++) {
                    if (counts[i] == null || now - seconds[i] >= MapTraffic.SECONDS) continue;
                    failures += errors[i];
                    for (int bin = 0; bin < BINS; bin++) totals[bin] += counts[i][bin];
                }
            }
            var bins = new HashMap<Integer, Long>();
            for (int i = 0; i < BINS; i++) if (totals[i] != 0) bins.put(i, totals[i]);
            return new Histogram(failures, bins);
        }
    }
}
