package io.fginc.legio;

/**
 * State of one member's copy of a partition, as {@link PartitionInfo#copies()} reports it.
 *
 * <p>A copy starts {@link #SYNCING} when its member becomes a replica of the partition (a join, a
 * restart, a member lost elsewhere) or when it is the primary and the set of replicas changed. It
 * turns {@link #ACTIVE} once the other copies answered. A member that is no longer a replica but
 * still holds data is {@link #LEAVING} until every owner has acknowledged that data.
 */
public enum ReplicaState {

    /**
     * Receiving its data from the other copies. Writes reach it, but it does not count as a
     * complete copy, and as a primary it does not serve yet: operations wait until it is active.
     */
    SYNCING,

    /** A complete copy; as a primary, it serves the partition. */
    ACTIVE,

    /** No longer a replica: hands its data to the owners, then drops it. */
    LEAVING
}
