package io.fginc.legio.internal.cluster;

import io.fginc.legio.Member;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/**
 * The members a node currently counts: those it sees {@link MemberState#ALIVE} or
 * {@link MemberState#SUSPECT}. Sorted by host, port, then uuid, so two nodes that count the same
 * members and maintenance exclusions hold equal views.
 *
 * <p>There is no cluster-wide view version: each node builds its view from its own member list, and
 * two nodes may briefly disagree. {@link #id()} names the member set instead.
 */
public record ClusterView(List<Member> members, Set<String> maintenance) {

    public ClusterView(List<Member> members) {
        this(members, Set.of());
    }

    public static final ClusterView EMPTY = new ClusterView(List.of());

    private static final Comparator<Member> ORDER =
            Comparator.comparing(Member::host).thenComparingInt(Member::port).thenComparing(Member::uuid);

    public ClusterView {
        List<Member> sorted = new ArrayList<>(members);
        sorted.sort(ORDER);
        members = List.copyOf(sorted);
        maintenance = Set.copyOf(maintenance);
    }

    /**
     * A 64-bit hash of the member UUIDs. This identifies the membership only, since maintenance
     * changes placement without removing members. Not ordered: compare with {@code ==} only.
     * Two different sets collide with negligible probability.
     */
    public long id() {
        long h = 0xcbf29ce484222325L;
        for (Member m : members) {
            String uuid = m.uuid();
            for (int i = 0; i < uuid.length(); i++) {
                h = (h ^ uuid.charAt(i)) * 0x100000001b3L;
            }
            h = (h ^ ';') * 0x100000001b3L;
        }
        return h;
    }

    public boolean contains(String uuid) {
        return members.stream().anyMatch(m -> m.uuid().equals(uuid));
    }

    /** The members that hold partitions, in view order: excluding lite and draining members. */
    public List<Member> dataMembers() {
        return members.stream()
                .filter(m -> !m.lite() && !maintenance.contains(m.uuid()))
                .toList();
    }

    /** This view without the member {@code uuid}. */
    public ClusterView without(String uuid) {
        return new ClusterView(
                members.stream().filter(m -> !m.uuid().equals(uuid)).toList(),
                maintenance.contains(uuid)
                        ? maintenance.stream()
                                .filter(id -> !id.equals(uuid))
                                .collect(java.util.stream.Collectors.toSet())
                        : maintenance);
    }
}
