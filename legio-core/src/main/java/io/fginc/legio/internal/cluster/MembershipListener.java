package io.fginc.legio.internal.cluster;

import io.fginc.legio.Member;
import java.util.List;

/**
 * Membership events. Called synchronously while the membership holds its lock: a listener must
 * not call back into the membership, and must hand long work (network transfers) to another thread
 * unless stated otherwise.
 */
public interface MembershipListener {

    /**
     * The members this node counts changed. {@code previous} is the view this node had before; on
     * the first view after joining, it is the joined cluster as it was without this node (empty when
     * this node found nobody), so that a joiner expects the data it is about to receive.
     *
     * <p>Views are local: two members may apply different sequences of views for a moment.
     */
    default void viewChanged(ClusterView previous, ClusterView view) {}

    /**
     * A member's record changed on this node (new member, suspicion, refutation, death, departure).
     * Comes before the {@link #viewChanged} it may cause.
     */
    default void memberChanged(MemberRecord record) {}
    /**
     * The current record of the peer that answered this process's outgoing sync. Delivered
     * even if we knew that same record by gossip. Only the responder proves it is still here.
     */
    default void syncConfirmed(MemberRecord peer) {}

    /** Policy adopted locally, before any resulting view change. */
    default void policyChanged(io.fginc.legio.ClusterState state) {}

    /**
     * A member this node counts restarted with the same identity: its new process announced itself
     * with a higher {@link MemberRecord#generation()}. It stays in the view (same uuid, same
     * partitions), but whatever its earlier process held in memory or ran is gone. Comes before the
     * {@link #memberChanged} of its new record.
     */
    default void memberRestarted(Member member) {}

    /**
     * This node is about to leave gracefully; {@code remaining} are the members that stay. Not
     * called under the lock: listeners may block here to hand their data over.
     */
    default void leaving(List<Member> remaining) {}
}
