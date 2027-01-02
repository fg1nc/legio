package io.fginc.legio.raft;

import java.time.Duration;

/**
 * Timings and sizes of the Raft groups of a node.
 *
 * @param tick             how often the node looks at its groups' timers
 * @param heartbeat        how long a leader stays silent towards a follower before it sends a heartbeat
 * @param electionMin      shortest election timeout: a follower that has not heard from a leader for a
 *                         random time between this and {@code electionMax} asks for votes; a member
 *                         that heard from a leader within it refuses its vote
 * @param electionMax      longest election timeout; a leader that has not heard from a majority within
 *                         it steps down
 * @param rpcTimeout       how long a leader waits for the answer to one request to a follower
 * @param batchBytes       most bytes of entries in one request (one entry at least)
 * @param chunkBytes       bytes of snapshot in one request
 * @param snapshotEntries  maximum applied entries between snapshots, also subject to a byte threshold
 * @param operationTimeout how long a {@code submit} or a {@code query} may take before it fails
 * @param bootSettle       how long the members proposing the same initial CP members must keep doing
 *                         so before they form the groups
 * @param retry            pause before a forwarded operation tries another member
 * @param review           how often a leader checks whether a CP member left for good
 */
public record RaftSettings(
        Duration tick,
        Duration heartbeat,
        Duration electionMin,
        Duration electionMax,
        Duration rpcTimeout,
        int batchBytes,
        int chunkBytes,
        int snapshotEntries,
        Duration operationTimeout,
        Duration bootSettle,
        Duration retry,
        Duration review) {

    /** The settings of a node: fixed timings, the snapshot threshold and operation timeout configured. */
    public static RaftSettings of(int snapshotEntries, Duration operationTimeout) {
        return new RaftSettings(
                Duration.ofMillis(50),
                Duration.ofMillis(100),
                Duration.ofMillis(1000),
                Duration.ofMillis(2000),
                Duration.ofMillis(500),
                64 * 1024,
                64 * 1024,
                snapshotEntries,
                operationTimeout,
                Duration.ofSeconds(1),
                Duration.ofMillis(50),
                Duration.ofSeconds(1));
    }
}
