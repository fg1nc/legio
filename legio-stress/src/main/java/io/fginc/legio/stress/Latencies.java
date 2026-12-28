package io.fginc.legio.stress;

import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;

/**
 * Latencies in microseconds, recorded from many threads in fixed memory: 16 buckets per power of
 * two, so a percentile is within about 6 % of the true value; the maximum is exact.
 */
final class Latencies {
    private static final int EXACT = 32;
    private static final int BUCKETS = EXACT + (63 - 5) * 16;

    private final AtomicLongArray counts = new AtomicLongArray(BUCKETS);
    private final LongAdder total = new LongAdder();
    private final LongAccumulator max = new LongAccumulator(Math::max, 0);

    static int index(long micros) {
        long v = Math.max(0, micros);
        if (v < EXACT) return (int) v;
        int exponent = 63 - Long.numberOfLeadingZeros(v);
        int sub = (int) ((v >>> (exponent - 4)) & 15);
        return EXACT + (exponent - 5) * 16 + sub;
    }

    /** Smallest value of a bucket. */
    static long lower(int index) {
        if (index < EXACT) return index;
        int exponent = (index - EXACT) / 16 + 5;
        int sub = (index - EXACT) % 16;
        return (16L + sub) << (exponent - 4);
    }

    void record(long micros) {
        counts.incrementAndGet(index(micros));
        total.increment();
        max.accumulate(micros);
    }

    void addAll(Latencies other) {
        for (int i = 0; i < BUCKETS; i++) {
            long n = other.counts.get(i);
            if (n != 0) counts.addAndGet(i, n);
        }
        total.add(other.count());
        max.accumulate(other.max());
    }

    long count() {
        return total.sum();
    }

    long max() {
        return max.get();
    }

    /** The value under which a {@code quantile} (0–1) of the samples fall: upper end of its bucket. */
    long percentile(double quantile) {
        long n = count();
        if (n == 0) return 0;
        long rank = Math.max(1, (long) Math.ceil(quantile * n));
        long seen = 0;
        for (int i = 0; i < BUCKETS; i++) {
            seen += counts.get(i);
            if (seen >= rank) return Math.min(max(), i + 1 < BUCKETS ? lower(i + 1) - 1 : max());
        }
        return max();
    }
}
