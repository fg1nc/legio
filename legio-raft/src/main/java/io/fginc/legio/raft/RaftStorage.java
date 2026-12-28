package io.fginc.legio.raft;

import java.io.IOException;
import java.util.List;

/**
 * What one Raft group keeps across a restart of its member: the current term and vote, the last
 * snapshot, and the log after it. Every method returns once what it wrote is durable: a member
 * answers a vote or acknowledges entries only after that. {@link #memory()} keeps nothing and
 * makes the member a new one at each start.
 */
interface RaftStorage extends AutoCloseable {

    /**
     * A snapshot as stored: the state machine's state at {@code index}, the term and time of that
     * entry and the voting members as of it.
     */
    record Snapshot(long index, long term, long time, List<Peer> peers, byte[] data) {}

    /** What a previous run left: {@code snapshot} null when none, {@code entries} after it. */
    record State(long term, String votedFor, Snapshot snapshot, List<LogEntry> entries) {
        static final State EMPTY = new State(0, null, null, List.of());
    }

    /**
     * Reads what the previous runs left; called once, before any write.
     *
     * @throws IOException when what is on disk is damaged otherwise than by an interrupted write:
     *     the member must not take part with it
     */
    State load() throws IOException;

    /** Keeps the current term and the vote in it ({@code null}: none yet). */
    void saveVote(long term, String votedFor) throws IOException;

    /** Adds {@code entries} at the end of the log; the first one is at {@code firstIndex}. */
    void append(long firstIndex, List<LogEntry> entries) throws IOException;

    /** Drops the entries from {@code index} on. */
    void truncate(long index) throws IOException;

    /** Replaces the snapshot, and the log by {@code kept}, the entries after the snapshot. */
    void saveSnapshot(Snapshot snapshot, List<LogEntry> kept) throws IOException;

    @Override
    void close();

    /**
     * Whether the writes reach a disk and take time; false when they keep nothing (then a member
     * counts its entries as written at once).
     */
    default boolean onDisk() {
        return true;
    }

    /** A storage that keeps nothing: the group lives in memory only. */
    static RaftStorage memory() {
        return new RaftStorage() {
            @Override
            public State load() {
                return State.EMPTY;
            }

            @Override
            public void saveVote(long term, String votedFor) {}

            @Override
            public void append(long firstIndex, List<LogEntry> entries) {}

            @Override
            public void truncate(long index) {}

            @Override
            public void saveSnapshot(Snapshot snapshot, List<LogEntry> kept) {}

            @Override
            public void close() {}

            @Override
            public boolean onDisk() {
                return false;
            }
        };
    }
}
