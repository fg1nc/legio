package io.fginc.legio.internal.cluster;

import io.fginc.legio.Member;
import java.util.List;
import java.util.Map;

/** Who is in the cluster, as this node sees it. Read-only for the other layers. */
public interface Membership {

    Member self();

    default boolean inMaintenance() {
        return view().maintenance().contains(self().uuid());
    }

    io.fginc.legio.ClusterState clusterState();

    void setClusterState(io.fginc.legio.ClusterState state);

    /**
     * Turns the cluster {@link io.fginc.legio.ClusterState#PASSIVE} on behalf of this member: should it die,
     * leave or restart before it sets another state, any member gives the cluster back the state it
     * had before.
     */
    void holdPassive();

    /** Whether the cluster is {@link io.fginc.legio.ClusterState#PASSIVE} on behalf of this member ({@link #holdPassive}). */
    boolean holdsPassive();

    /** Whether the cluster is {@link io.fginc.legio.ClusterState#PASSIVE} on behalf of a member ({@link #holdPassive}). */
    boolean passiveHeld();

    /**
     * Whether every data member this node counts, itself included, publishes {@link #clusterState()}
     * at the revision this node holds, or a later one: they all apply it.
     */
    boolean clusterStateAdopted();

    ClusterView view();

    /**
     * What this node knows of every member, itself included: counted members and the tombstones
     * of dead and left ones it still remembers.
     */
    List<MemberRecord> records();

    /** Process generation of a member, or a sentinel when it is unknown. */
    default long generation(String uuid) {
        return records().stream()
                .filter(r -> r.uuid().equals(uuid))
                .mapToLong(MemberRecord::generation)
                .findFirst()
                .orElse(Long.MIN_VALUE);
    }

    /** The attributes this node publishes, sorted by key. */
    Map<String, String> attributes();

    /**
     * Publishes an attribute of this node to every member, with the next gossip and push-pull
     * exchanges; a null value removes it. Does nothing once this node has left.
     *
     * @throws IllegalArgumentException when the key is blank, or the key, the value or the number
     *                                  of attributes exceeds the limits of {@link MemberRecord}
     */
    void setAttribute(String key, String value);

    /**
     * Publishes one of the reserved attributes of a member that keeps persistent maps
     * ({@link PersistenceAttribute}), as {@link #setAttribute} does; a null value removes it. Must
     * not be called from a {@link MembershipListener}.
     */
    void setPersistenceAttribute(String key, String value);

    /**
     * Publishes the reserved attribute of the CP subsystem ({@link CpAttribute}), as {@link
     * #setAttribute} does; null removes it. Must not be called from a {@link MembershipListener}.
     */
    void setCpAttribute(CpAttribute value);

    /** True once this node is part of a cluster. */
    boolean joined();

    /** Listeners are called in registration order, on the thread that changes the membership. */
    void addListener(MembershipListener listener);
}
