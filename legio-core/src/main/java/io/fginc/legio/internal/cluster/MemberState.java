package io.fginc.legio.internal.cluster;

/**
 * State of a member as one node sees it, from best to worst. Between two records of the same member
 * at the same incarnation, the worse state wins; see {@link MemberRecord#supersedes}.
 */
public enum MemberState {

    /** Answers its probes. Counted in the {@link ClusterView}. */
    ALIVE,

    /**
     * Missed a probe, directly and through the indirect probers. Still counted in the
     * {@link ClusterView}: a paused process keeps its partitions until it is declared dead. The
     * member clears the suspicion by announcing a higher incarnation.
     */
    SUSPECT,

    /** Stayed suspect for the whole suspicion timeout. Out of the view; comes back only with a higher incarnation. */
    DEAD,

    /** Left gracefully, after handing its partitions over. Final: a restarted process is a new member. */
    LEFT;

    /** True for the states a {@link ClusterView} counts: {@link #ALIVE} and {@link #SUSPECT}. */
    public boolean counted() {
        return this == ALIVE || this == SUSPECT;
    }
}
