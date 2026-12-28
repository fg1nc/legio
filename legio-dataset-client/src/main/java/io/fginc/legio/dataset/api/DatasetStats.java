package io.fginc.legio.dataset.api;

/**
 * What the dataset tasks run on one member did since it started: see {@link Datasets#localStats()}.
 * Add up the members' stats for the whole cluster; subtract two readings for one job.
 *
 * <p>Tasks run where their input is: a task reading a map on the primary of its partition, a task
 * reading a shuffle on the member that keeps most of its bytes. {@link #shuffleBytesReadRemotely()}
 * is what still crossed the network.
 *
 * @param partitions               partitions computed, recomputations included
 * @param shuffleBytesWritten      bytes of shuffle outputs written on this member
 * @param shuffleBytesReadLocally  bytes of shuffle outputs read by tasks on the member that wrote them
 * @param shuffleBytesReadRemotely bytes of shuffle outputs fetched from another member
 */
public record DatasetStats(
        long partitions, long shuffleBytesWritten, long shuffleBytesReadLocally, long shuffleBytesReadRemotely) {

    /// These counters plus `other`'s.
    ///
    /// @param other counters to include in the aggregate
    /// @return the combined statistics
    public DatasetStats plus(DatasetStats other) {
        return new DatasetStats(
                partitions + other.partitions,
                shuffleBytesWritten + other.shuffleBytesWritten,
                shuffleBytesReadLocally + other.shuffleBytesReadLocally,
                shuffleBytesReadRemotely + other.shuffleBytesReadRemotely);
    }

    /// These counters minus `before`'s: what happened since that reading.
    ///
    /// @param before earlier snapshot from the same source
    /// @return the change since the earlier snapshot
    public DatasetStats minus(DatasetStats before) {
        return new DatasetStats(
                partitions - before.partitions,
                shuffleBytesWritten - before.shuffleBytesWritten,
                shuffleBytesReadLocally - before.shuffleBytesReadLocally,
                shuffleBytesReadRemotely - before.shuffleBytesReadRemotely);
    }

    /// {@return the share of shuffle bytes read without crossing the network, from 0 to 1; 1 when none was
    /// read}
    public double localShare() {
        long read = shuffleBytesReadLocally + shuffleBytesReadRemotely;
        return read == 0 ? 1 : (double) shuffleBytesReadLocally / read;
    }
}
