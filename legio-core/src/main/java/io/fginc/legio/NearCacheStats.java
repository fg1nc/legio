package io.fginc.legio;

/**
 * Figures of a map's near cache in this JVM ({@link LegioMap#nearCacheStats()}); all zero when the
 * map has none. Counters start at 0 when the JVM starts.
 *
 * @param entries         entries cached now, misses remembered included
 * @param bytes           serialized keys and values of those entries
 * @param hits            reads answered from the near cache
 * @param misses          reads that went to the primary (absent, expired or invalidated here)
 * @param invalidations   cached entries dropped because their key changed (an invalidation from a
 *                        primary, or a write made through this JVM)
 * @param partitionResets times every cached entry of a partition was dropped at once (events
 *                        possibly lost, a primary that lost writes, {@code clear})
 * @param evictions       entries dropped because the near cache was full
 * @param expirations     entries dropped at their map or near-cache lifetime or idle limit
 */
public record NearCacheStats(
        long entries,
        long bytes,
        long hits,
        long misses,
        long invalidations,
        long partitionResets,
        long evictions,
        long expirations) {

    /** A snapshot with every near-cache counter set to zero. */
    public static final NearCacheStats EMPTY = new NearCacheStats(0, 0, 0, 0, 0, 0, 0, 0);

    /// `hits / (hits + misses)`; 0 without reads.
    ///
    /// @return the fraction of cache hits, or zero with no reads
    public double hitRatio() {
        long reads = hits + misses;
        return reads == 0 ? 0 : (double) hits / reads;
    }
}
