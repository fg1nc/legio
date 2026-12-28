package io.fginc.legio.api;

/** Number of responses required for one map operation, counting the primary.
 * The replication factor is the configured backup count plus one, even during a split.
 * These thresholds do not provide linearizability or roll back partially applied writes. */
public enum Consistency {
    /** Read or write on the primary. Replicate in the background. */
    ONE,
    /** Require a strict majority of configured copies. */
    QUORUM,
    /** Require every configured copy. */
    ALL,
    /**
     * Require every copy the data members present allow: like {@link #ALL}, but a cluster of fewer
     * members than configured copies still answers, down to the primary alone.
     */
    AVAILABLE;

    /// Minimum responses for `copies` copies including the primary; for [#AVAILABLE], those that exist.
    ///
    /// @param copies number of copies to consider, including the primary
    /// @return the number of replies needed to satisfy this consistency level
    public int required(int copies) {
        if (copies < 1) throw new IllegalArgumentException("Expected a positive replication factor");
        return switch (this) {
            case ONE -> 1;
            case QUORUM -> copies / 2 + 1;
            case ALL, AVAILABLE -> copies;
        };
    }
}
