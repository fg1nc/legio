package io.fginc.legio;
/** Cluster policy in order of precedence for concurrent changes. */
public enum ClusterState {
    /** Normal placement and writes. */
    ACTIVE,
    /** Hold placement, allow application writes. */
    FROZEN,
    /** Hold placement and reject application writes. */
    PASSIVE
}
