package io.fginc.legio.raft;

import io.fginc.legio.Member;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Messages of the Raft groups (ids 160–169). Every request between CP members names its group, the
 * identifier of the CP members that formed the groups ({@code boot}) and the Raft id of the peer it
 * is for ({@code to}): a member refuses a request for another boot or another Raft id, with an
 * answer whose {@code index} is {@link #REFUSED}.
 */
public final class RaftMessages {

    /** {@code index} of an answer from a member that is not the peer the request was for. */
    static final long REFUSED = -1;

    private RaftMessages() {}

    /**
     * A candidate asks for a vote. With {@code preVote}, it asks whether it could win an election at
     * {@code term} without starting one: nobody changes its term or its vote for it.
     */
    public record VoteRequest(
            String group,
            String boot,
            String to,
            Peer candidate,
            long term,
            long lastIndex,
            long lastTerm,
            boolean preVote)
            implements Message {
        public static final MessageType<VoteRequest> TYPE = new MessageType<>(
                160,
                VoteRequest.class,
                in -> new VoteRequest(
                        in.readUTF(),
                        in.readUTF(),
                        in.readUTF(),
                        Peer.read(in),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readBoolean()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(group);
            out.writeUTF(boot);
            out.writeUTF(to);
            Peer.write(out, candidate);
            out.writeLong(term);
            out.writeLong(lastIndex);
            out.writeLong(lastTerm);
            out.writeBoolean(preVote);
        }
    }

    /** The answer to a {@link VoteRequest}: the voter's term, and whether it grants its vote. */
    public record VoteResponse(long term, boolean granted) implements Message {
        public static final MessageType<VoteResponse> TYPE =
                new MessageType<>(161, VoteResponse.class, in -> new VoteResponse(in.readLong(), in.readBoolean()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(term);
            out.writeBoolean(granted);
        }
    }

    /**
     * The leader's entries after {@code prevIndex}, or none as a heartbeat. {@code round} is the
     * leader's heartbeat round, echoed in the answer: it confirms the leadership for a ReadIndex read.
     */
    public record AppendRequest(
            String group,
            String boot,
            String to,
            Peer leader,
            long term,
            long prevIndex,
            long prevTerm,
            List<LogEntry> entries,
            long leaderCommit,
            long round)
            implements Message {
        public static final MessageType<AppendRequest> TYPE = new MessageType<>(162, AppendRequest.class, in -> {
            String group = in.readUTF();
            String boot = in.readUTF();
            String to = in.readUTF();
            Peer leader = Peer.read(in);
            long term = in.readLong();
            long prevIndex = in.readLong();
            long prevTerm = in.readLong();
            int n = in.readInt();
            if (n < 0) {
                throw new IOException("malformed entry count " + n);
            }
            List<LogEntry> entries = new ArrayList<>(Math.min(n, 1024));
            for (int i = 0; i < n; i++) {
                entries.add(LogEntry.read(in));
            }
            return new AppendRequest(
                    group,
                    boot,
                    to,
                    leader,
                    term,
                    prevIndex,
                    prevTerm,
                    List.copyOf(entries),
                    in.readLong(),
                    in.readLong());
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(group);
            out.writeUTF(boot);
            out.writeUTF(to);
            Peer.write(out, leader);
            out.writeLong(term);
            out.writeLong(prevIndex);
            out.writeLong(prevTerm);
            out.writeInt(entries.size());
            for (LogEntry e : entries) {
                LogEntry.write(out, e);
            }
            out.writeLong(leaderCommit);
            out.writeLong(round);
        }
    }

    /**
     * The answer to an {@link AppendRequest}. On success {@code index} is the last index the
     * follower now holds as the leader does; otherwise where the leader should try next, or {@link
     * #REFUSED}.
     */
    public record AppendResponse(long term, boolean success, long index, long round) implements Message {
        public static final MessageType<AppendResponse> TYPE = new MessageType<>(
                163,
                AppendResponse.class,
                in -> new AppendResponse(in.readLong(), in.readBoolean(), in.readLong(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(term);
            out.writeBoolean(success);
            out.writeLong(index);
            out.writeLong(round);
        }
    }

    /**
     * A piece of the leader's snapshot, for a follower whose next entry the leader no longer holds.
     * The pieces go in order from offset 0; {@code done} marks the last one.
     */
    public record SnapshotRequest(
            String group,
            String boot,
            String to,
            Peer leader,
            long term,
            long lastIndex,
            long lastTerm,
            long lastTime,
            List<Peer> peers,
            long offset,
            byte[] chunk,
            boolean done)
            implements Message {
        public static final MessageType<SnapshotRequest> TYPE = new MessageType<>(
                164,
                SnapshotRequest.class,
                in -> new SnapshotRequest(
                        in.readUTF(),
                        in.readUTF(),
                        in.readUTF(),
                        Peer.read(in),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        Peer.readAll(in),
                        in.readLong(),
                        Fields.readBytes(in),
                        in.readBoolean()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(group);
            out.writeUTF(boot);
            out.writeUTF(to);
            Peer.write(out, leader);
            out.writeLong(term);
            out.writeLong(lastIndex);
            out.writeLong(lastTerm);
            out.writeLong(lastTime);
            Peer.writeAll(out, peers);
            out.writeLong(offset);
            Fields.writeBytes(out, chunk);
            out.writeBoolean(done);
        }
    }

    /**
     * The answer to a {@link SnapshotRequest}: the offset of the next piece the follower expects
     * (0 to start over), or {@link #REFUSED}.
     */
    public record SnapshotResponse(long term, long index) implements Message {
        public static final MessageType<SnapshotResponse> TYPE = new MessageType<>(
                165, SnapshotResponse.class, in -> new SnapshotResponse(in.readLong(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(term);
            out.writeLong(index);
        }
    }

    /**
     * A command for the leader of {@code group}, from a member that is not the leader; the leader
     * answers once it applied the command, within {@code timeoutMillis}.
     */
    public record SubmitRequest(String group, byte[] command, long timeoutMillis) implements Message {
        public static final MessageType<SubmitRequest> TYPE = new MessageType<>(
                166, SubmitRequest.class, in -> new SubmitRequest(in.readUTF(), Fields.readBytes(in), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(group);
            Fields.writeBytes(out, command);
            out.writeLong(timeoutMillis);
        }
    }

    /** A linearizable read for the leader of {@code group}, from a member that is not the leader. */
    public record QueryRequest(String group, byte[] query, long timeoutMillis) implements Message {
        public static final MessageType<QueryRequest> TYPE = new MessageType<>(
                167, QueryRequest.class, in -> new QueryRequest(in.readUTF(), Fields.readBytes(in), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(group);
            Fields.writeBytes(out, query);
            out.writeLong(timeoutMillis);
        }
    }

    /**
     * A watch for the leader of {@code group}, from a member that is not the leader: the leader
     * answers as soon as the state machine has an answer, or empty after {@code waitMillis}, within
     * {@code timeoutMillis}.
     */
    public record WatchRequest(String group, byte[] query, long waitMillis, long timeoutMillis) implements Message {
        public static final MessageType<WatchRequest> TYPE = new MessageType<>(
                169,
                WatchRequest.class,
                in -> new WatchRequest(in.readUTF(), Fields.readBytes(in), in.readLong(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(group);
            Fields.writeBytes(out, query);
            out.writeLong(waitMillis);
            out.writeLong(timeoutMillis);
        }
    }

    /**
     * The answer to a {@link SubmitRequest}, a {@link QueryRequest} or a {@link WatchRequest}: {@link #DONE} with the
     * state machine's answer, {@link #NOT_LEADER} with the leader as the member knows it (null when
     * it does not) and no command appended, {@link #TIMEOUT} when the leader could not finish in time or
     * stopped leading meanwhile, then with the next leader if known (a command may still be applied), or
     * {@link #REJECTED} with the reason (UTF-8) when the leader refused the command or the query (its
     * bytes are not one of the group's state machine) or the state machine failed on the command. Status
     * 3 is no longer used.
     */
    public record ForwardResponse(byte status, Member leader, byte[] result) implements Message {
        public static final byte DONE = 0;
        public static final byte NOT_LEADER = 1;
        public static final byte TIMEOUT = 2;
        public static final byte REJECTED = 4;

        public static final MessageType<ForwardResponse> TYPE = new MessageType<>(
                168,
                ForwardResponse.class,
                in -> new ForwardResponse(in.readByte(), Fields.readMember(in), Fields.readBytes(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeByte(status);
            Fields.writeMember(out, leader);
            Fields.writeBytes(out, result);
        }
    }

    /** Every message type of the Raft groups, for registration in the messenger. */
    static List<MessageType<?>> types() {
        return List.of(
                VoteRequest.TYPE,
                VoteResponse.TYPE,
                AppendRequest.TYPE,
                AppendResponse.TYPE,
                SnapshotRequest.TYPE,
                SnapshotResponse.TYPE,
                SubmitRequest.TYPE,
                QueryRequest.TYPE,
                WatchRequest.TYPE,
                ForwardResponse.TYPE);
    }
}
