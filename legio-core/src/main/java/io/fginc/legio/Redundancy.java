package io.fginc.legio;

/**
 * Whether every partition and every file block has all its copies ({@code backupCount + 1}), as {@link
 * ClusterInfo} reports it. The numbers short of copies are {@link ClusterInfo#partitionsAtRisk()} and
 * {@link ClusterInfo#blocksAtRisk()}.
 */
public enum Redundancy {

    /** Every partition has {@code backupCount + 1} complete copies, and so has every file block. */
    SAFE,

    /**
     * At least one partition has fewer complete copies than {@code backupCount + 1}: too few data
     * members, a copy on a member that is not alive or did not answer, or a copy still being transferred.
     * Or a file block that a copy misses, because its member had no room for it for instance.
     * Losing another member may lose its data.
     */
    AT_RISK,

    /** The cluster has only lite members: no partition has a copy and map operations fail. */
    NO_DATA_MEMBER
}
