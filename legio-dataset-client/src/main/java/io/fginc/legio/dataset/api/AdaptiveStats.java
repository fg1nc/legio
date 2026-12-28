package io.fginc.legio.dataset.api;

/**
 * What the dataset jobs one member coordinated corrected while they ran: see
 * {@link Datasets#adaptiveStats()} and {@link AdaptiveExecution}. Add up the members' stats for the
 * whole cluster; subtract two readings for one job.
 *
 * @param speculativeTasks    copies of late tasks started on another member
 * @param speculativeWins     copies that answered first for at least one partition: the time they saved
 *                            is the job's
 * @param adaptedStages       stages reshaped by the real sizes of the shuffles they read
 * @param coalescedPartitions partitions read in one task together with others
 * @param splitPartitions     skewed partitions split by key over several tasks
 */
public record AdaptiveStats(
        long speculativeTasks,
        long speculativeWins,
        long adaptedStages,
        long coalescedPartitions,
        long splitPartitions) {

    /// These counters plus `other`'s.
    ///
    /// @param other counters to include in the aggregate
    /// @return the combined statistics
    public AdaptiveStats plus(AdaptiveStats other) {
        return new AdaptiveStats(
                speculativeTasks + other.speculativeTasks,
                speculativeWins + other.speculativeWins,
                adaptedStages + other.adaptedStages,
                coalescedPartitions + other.coalescedPartitions,
                splitPartitions + other.splitPartitions);
    }

    /// These counters minus `before`'s: what happened since that reading.
    ///
    /// @param before earlier snapshot from the same source
    /// @return the change since the earlier snapshot
    public AdaptiveStats minus(AdaptiveStats before) {
        return new AdaptiveStats(
                speculativeTasks - before.speculativeTasks,
                speculativeWins - before.speculativeWins,
                adaptedStages - before.adaptedStages,
                coalescedPartitions - before.coalescedPartitions,
                splitPartitions - before.splitPartitions);
    }
}
