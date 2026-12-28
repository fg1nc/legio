package io.fginc.legio;

import java.util.List;
import java.util.Objects;

/**
 * One Raft group of the CP subsystem as the member that answers sees it: who leads, who holds it,
 * how far the log is committed and applied. A snapshot for monitoring; two members may briefly
 * disagree (a member that has not heard of a new leader yet).
 *
 * @param name          the group's name
 * @param role          this member's role in the group: {@code LEADER}, {@code FOLLOWER}, {@code
 *                      CANDIDATE} or {@code PRE_CANDIDATE} on a CP member, {@code NONE} on a member
 *                      that holds no copy, {@code FAILED} on a CP member whose Raft storage failed:
 *                      it stopped taking part in the group until it restarts (its log says why)
 * @param term          the current Raft term on this member: it grows with each election
 * @param leader        the leader as this member knows it; null during an election
 * @param members       the CP members holding the group
 * @param commitIndex   the last log index this member knows to be held by a majority
 * @param appliedIndex  the last log index this member applied
 * @param snapshotIndex the log index of this member's last snapshot; the log before it is cut
 */
public record CpGroupInfo(
        String name,
        String role,
        long term,
        Member leader,
        List<Member> members,
        long commitIndex,
        long appliedIndex,
        long snapshotIndex) {

    /// Snapshots the members and local role of a named consensus group.
    ///
    /// @param name the group's name
    /// @param role this member's role in the group: `LEADER`, `FOLLOWER`, `CANDIDATE` or `PRE_CANDIDATE`
    ///     on a CP member, `NONE` on a member that holds no copy, `FAILED` on a CP member whose Raft
    ///     storage failed: it stopped taking part in the group until it restarts (its log says why)
    /// @param term the current Raft term on this member: it grows with each election
    /// @param leader the leader as this member knows it; null during an election
    /// @param members the CP members holding the group
    /// @param commitIndex the last log index this member knows to be held by a majority
    /// @param appliedIndex the last log index this member applied
    /// @param snapshotIndex the log index of this member's last snapshot; the log before it is cut
    public CpGroupInfo {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(role, "role");
        members = List.copyOf(members);
    }

    /// {@return whether this member leads the group}
    public boolean leading() {
        return role.equals("LEADER");
    }
}
