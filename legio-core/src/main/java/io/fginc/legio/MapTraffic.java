package io.fginc.legio;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

/// Completed partitioned map operations on the calling member, including lite members.
/// HTTP and direct Java traffic are disjoint. Histograms contain no keys, map names or values.
///
/// @param uuid member identity
/// @param generation process generation of the member
/// @param sampledAt time on the member's wall clock in milliseconds since the epoch
/// @param javaReads direct reads
/// @param javaWrites direct writes
/// @param httpReads reads issued through HTTP
/// @param httpWrites writes issued through HTTP
public record MapTraffic(
        String uuid,
        long generation,
        long sampledAt,
        Histogram javaReads,
        Histogram javaWrites,
        Histogram httpReads,
        Histogram httpWrites) {
    /// Duration of the rolling window, including during startup.
    public static final int SECONDS = 30;

    private static final ScopedValue<Boolean> HTTP = ScopedValue.newInstance();

    /// Marks calls made by an HTTP adapter. The binding ends even when the handler throws.
    ///
    /// @param <T> handler result type
    /// @param <E> handler exception type
    /// @param operation synchronous handler
    /// @return the handler's result
    /// @throws E when the handler fails
    public static <T, E extends Throwable> T fromHttp(ScopedValue.CallableOp<T, E> operation) throws E {
        return ScopedValue.where(HTTP, true).call(operation);
    }

    static boolean http() {
        return HTTP.isBound();
    }

    /// Sparse histogram of successful durations plus a separate count of failed calls.
    ///
    /// @param errors calls that threw
    /// @param bins successes per logarithmic bucket, in ascending order
    public record Histogram(long errors, Map<Integer, Long> bins) {
        /// Makes the distribution immutable.
        public Histogram {
            bins = Collections.unmodifiableMap(new TreeMap<>(bins));
        }

        /// @return successful calls, including misses
        public long samples() {
            return bins.values().stream().mapToLong(Long::longValue).sum();
        }

        /// Upper edge of the nearest-rank bucket in milliseconds (32 bins per power of two).
        ///
        /// @param rank percentile from 1 through 100
        /// @return estimated duration or NaN if there were no successes
        public double percentileMs(int rank) {
            if (rank < 1 || rank > 100) throw new IllegalArgumentException("Invalid percentile");
            long remaining = (samples() * rank + 99) / 100;
            for (var entry : bins.entrySet()) {
                remaining -= entry.getValue();
                if (remaining <= 0) {
                    int bin = entry.getKey();
                    int shift = Math.max(0, (bin >>> 5) - 1);
                    return ((((long) bin - 32L * shift + 1) << shift) - 1) / 1_000_000.0;
                }
            }
            return Double.NaN;
        }

        /// Combines distributions before computing percentiles, retaining each call's weight.
        ///
        /// @param parts disjoint sources covering the same period
        /// @return combined histogram
        public static Histogram merge(Iterable<Histogram> parts) {
            var combined = new TreeMap<Integer, Long>();
            long errors = 0;
            for (var part : parts) {
                errors += part.errors;
                part.bins.forEach((bin, count) -> combined.merge(bin, count, Long::sum));
            }
            return new Histogram(errors, combined);
        }
    }
}
