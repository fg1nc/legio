package io.fginc.legio.raft;

import io.fginc.legio.Member;
import io.fginc.legio.engine.Consensus;
import io.fginc.legio.spi.StateMachine;
import java.util.List;
import java.util.Optional;

/**
 * One Raft group, as the services built on it see it: a replicated {@link StateMachine} that any
 * member of the cluster can write to and read from linearizably, CP member or not. A member that is
 * not the leader forwards to the leader.
 *
 * <p><b>Failures.</b> The futures fail with a {@link io.fginc.legio.api.LegioException} when no leader answers
 * within the operation timeout (no majority of CP members reachable, or an election that does not end).
 * A failed {@code submit} may still have been applied: give commands an identity (a session and a
 * sequence, an operation id) when applying one twice would be wrong.
 */
public interface RaftGroup extends io.fginc.legio.spi.ConsensusGroup {

    /** The group's name, as given to {@link Consensus#group}. */
    String name();

    /** The leader as this member last heard of it; empty during an election or before one. */
    Optional<Member> leader();

    /** The CP members that hold the group, in the order the group uses them. */
    List<Member> members();
}
