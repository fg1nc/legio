package io.fginc.legio;

/**
 * Figures of one map, on one member ({@link LegioMap#localStats()}) or summed over the data
 * members ({@link LegioMap#stats()}). Operation counters start at 0 when a member starts and are
 * counted by the member that executes the operation, the key's primary: the sum over the members
 * counts each operation once. Counters of a member that left are gone with it.
 *
 * @param entries       entries held as primary; expired entries not purged yet included (a few seconds)
 * @param backupEntries entries held as backup copies
 * @param memoryBytes   estimated heap taken by the map's entries, copies and removal markers included
 * @param hits          reads ({@code get}, {@code containsKey}) that found the key
 * @param misses        reads that did not
 * @param puts          writes that stored a value
 * @param removals      writes that removed a key
 * @param expirations   entries that expired (time to live or max idle)
 * @param evictions     entries evicted because the map was over its maximum size
 * @param processorRuns entry processors run ({@link LegioMap#executeOnKey} and its variants), one per key
 * @param events        events sent to listeners, one per listener reached, counted by the primary
 *                      that gave them out
 * @param listeners     listeners of the map registered in the member's JVM, map-wide and local
 * @param pendingStoreWrites writes of a write-behind map store not yet stored, in the partitions
 *                      the member is primary for; stays high while the store fails
 */
public record MapStats(
        long entries,
        long backupEntries,
        long memoryBytes,
        long hits,
        long misses,
        long puts,
        long removals,
        long expirations,
        long evictions,
        long processorRuns,
        long events,
        long listeners,
        long pendingStoreWrites)
        implements io.fginc.legio.api.Observation.Counters {

    /// The figures of 1.0, without [#pendingStoreWrites] (0).
    ///
    /// @deprecated use the canonical constructor
    @Deprecated(since = "1.1.0")
    public MapStats(
            long entries,
            long backupEntries,
            long memoryBytes,
            long hits,
            long misses,
            long puts,
            long removals,
            long expirations,
            long evictions,
            long processorRuns,
            long events,
            long listeners) {
        this(
                entries,
                backupEntries,
                memoryBytes,
                hits,
                misses,
                puts,
                removals,
                expirations,
                evictions,
                processorRuns,
                events,
                listeners,
                0);
    }

    /** A snapshot with every map counter set to zero. */
    public static final MapStats EMPTY = new MapStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    /// Field by field sum.
    ///
    /// @param o counters from another set of observations
    /// @return the combined statistics
    public MapStats plus(MapStats o) {
        return new MapStats(
                entries + o.entries,
                backupEntries + o.backupEntries,
                memoryBytes + o.memoryBytes,
                hits + o.hits,
                misses + o.misses,
                puts + o.puts,
                removals + o.removals,
                expirations + o.expirations,
                evictions + o.evictions,
                processorRuns + o.processorRuns,
                events + o.events,
                listeners + o.listeners,
                pendingStoreWrites + o.pendingStoreWrites);
    }
}
