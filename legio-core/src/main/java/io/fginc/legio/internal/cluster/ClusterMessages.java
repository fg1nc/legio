package io.fginc.legio.internal.cluster;

import io.fginc.legio.Member;
import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.DataOutput;
import java.io.IOException;
import java.util.List;

/**
 * Messages of the SWIM membership protocol (ids 10–29). {@code gossip} fields carry piggybacked
 * membership changes; {@code from} fields carry the sender's own record, first-hand: a receiver that
 * lost track of the sender learns it back, tells it that it was suspected, and drops an earlier
 * process it still counts at the sender's address.
 */
public final class ClusterMessages {

    private ClusterMessages() {}

    /** Direct probe of {@code target} (a uuid: a restarted process at the same address must not answer). */
    public record Ping(MemberRecord from, String target, List<MemberRecord> gossip) implements Message {
        public static final MessageType<Ping> TYPE = new MessageType<>(
                10, Ping.class, in -> new Ping(MemberRecord.read(in), in.readUTF(), MemberRecord.readAll(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            MemberRecord.write(out, from);
            out.writeUTF(target);
            MemberRecord.writeAll(out, gossip);
        }
    }

    /** Answer to a {@link Ping} or a {@link PingReq}. */
    public record PingAck(List<MemberRecord> gossip) implements Message {
        public static final MessageType<PingAck> TYPE =
                new MessageType<>(11, PingAck.class, in -> new PingAck(MemberRecord.readAll(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            MemberRecord.writeAll(out, gossip);
        }
    }

    /**
     * Asks the receiver to ping {@code target} for the sender, which could not reach it. Answered at
     * once; the receiver later sends an {@link IndirectAck} with the same {@code probe} number if
     * the target answered.
     */
    public record PingReq(MemberRecord from, Member target, long probe, List<MemberRecord> gossip) implements Message {
        public static final MessageType<PingReq> TYPE = new MessageType<>(
                12,
                PingReq.class,
                in -> new PingReq(MemberRecord.read(in), Wire.readMember(in), in.readLong(), MemberRecord.readAll(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            MemberRecord.write(out, from);
            Wire.writeMember(out, target);
            out.writeLong(probe);
            MemberRecord.writeAll(out, gossip);
        }
    }

    /** The target of {@link PingReq} number {@code probe} answered the intermediary. */
    public record IndirectAck(long probe, List<MemberRecord> gossip) implements Message {
        public static final MessageType<IndirectAck> TYPE = new MessageType<>(
                13, IndirectAck.class, in -> new IndirectAck(in.readLong(), MemberRecord.readAll(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(probe);
            MemberRecord.writeAll(out, gossip);
        }
    }

    /**
     * Push-pull: the sender's whole member list, tombstones included. Used to join, to re-sync with
     * a random member, to look for members lost after a network cut, and to announce a departure.
     */
    public record Sync(String clusterName, MemberRecord from, List<MemberRecord> records) implements Message {
        public static final MessageType<Sync> TYPE = new MessageType<>(
                14, Sync.class, in -> new Sync(in.readUTF(), MemberRecord.read(in), MemberRecord.readAll(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(clusterName);
            MemberRecord.write(out, from);
            MemberRecord.writeAll(out, records);
        }
    }

    /** The receiver's whole member list, after merging the {@link Sync}; not {@code accepted} for another cluster name. */
    public record SyncResponse(boolean accepted, MemberRecord from, List<MemberRecord> records) implements Message {
        public static final MessageType<SyncResponse> TYPE = new MessageType<>(
                15,
                SyncResponse.class,
                in -> new SyncResponse(in.readBoolean(), MemberRecord.read(in), MemberRecord.readAll(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeBoolean(accepted);
            MemberRecord.write(out, from);
            MemberRecord.writeAll(out, records);
        }
    }
}
