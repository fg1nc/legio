package io.fginc.legio.internal.partition;

import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Messages of the partition service (ids 30–39). Each carries the sender's epoch of the partition. */
public final class PartitionMessages {

    private PartitionMessages() {}

    /**
     * One chunk of a copy a holder that no longer owns the partition hands to an owner (or, before a
     * graceful leave, to an owner of the cluster without the sender), or that a restore merges into
     * every copy. Answered by an {@link io.fginc.legio.internal.net.Ack} once the receiver keeps the
     * entries: it then never drops them without handing them on. The chunks of one hand-off share
     * {@code transfer} and are numbered from 0 by {@code seq}; the sender counts the copy delivered
     * once the {@code last} one is acknowledged. The first chunk carries the event marks and handover
     * items. The last repeats the receipts to confirm them.
     */
    public record HandOff(
            int partition,
            long epoch,
            List<StoredEntry> entries,
            Map<String, EventMark> eventMarks,
            List<byte[]> handover,
            long transfer,
            int seq,
            boolean last)
            implements Message {
        public static final MessageType<HandOff> TYPE = new MessageType<>(
                30,
                HandOff.class,
                in -> new HandOff(
                        in.readInt(),
                        in.readLong(),
                        readEntries(in),
                        Wire.appended(in, PartitionMessages::readMarks, Map.of()),
                        Wire.appended(in, PartitionMessages::readItems, List.of()),
                        Wire.appended(in, DataInput::readLong, 0L),
                        Wire.appended(in, DataInput::readInt, 0),
                        Wire.appended(in, DataInput::readBoolean, true)));

        /** A hand-off in one message. */
        public HandOff(
                int partition,
                long epoch,
                List<StoredEntry> entries,
                Map<String, EventMark> eventMarks,
                List<byte[]> handover) {
            this(partition, epoch, entries, eventMarks, handover, 0, 0, true);
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(partition);
            out.writeLong(epoch);
            writeEntries(out, entries);
            writeMarks(out, eventMarks);
            writeItems(out, handover);
            out.writeLong(transfer);
            out.writeInt(seq);
            out.writeBoolean(last);
        }
    }

    /**
     * Asks a member for chunk {@code seq} of its copy of a partition; answered by a {@link Copy},
     * empty when it holds none. Chunk 0 opens {@code transfer}: the holder takes its copy then, and
     * serves the next chunks from it, at most {@link Transfers#CHUNK_BYTES} each. {@code leaves}:
     * the Merkle leaves of the asker's own copy ({@link MerkleTree#leaves}), so that only the
     * ranges that differ are sent; empty to get everything. A pull {@code forPrimary} must
     * wait for a source that is still primary to stop serving writes before it takes its copy.
     */
    public record Pull(int partition, long epoch, long transfer, int seq, byte[] leaves, boolean forPrimary)
            implements Message {
        public static final MessageType<Pull> TYPE = new MessageType<>(
                31,
                Pull.class,
                in -> new Pull(
                        in.readInt(),
                        in.readLong(),
                        Wire.appended(in, DataInput::readLong, 0L),
                        Wire.appended(in, DataInput::readInt, 0),
                        Wire.appended(in, input -> Wire.readBytes(input), new byte[0]),
                        Wire.appended(in, DataInput::readBoolean, false)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(partition);
            out.writeLong(epoch);
            out.writeLong(transfer);
            out.writeInt(seq);
            Wire.writeBytes(out, leaves);
            out.writeBoolean(forPrimary);
        }
    }

    /**
     * Asks a member for the Merkle leaves of its copy of a partition, before a hand-off sends only
     * the ranges that differ. Answered by {@link Leaves}: empty when it holds no copy.
     */
    public record Digest(int partition) implements Message {
        public static final MessageType<Digest> TYPE =
                new MessageType<>(37, Digest.class, in -> new Digest(in.readInt()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(partition);
        }
    }

    /**
     * A member's copy of a partition, or one chunk of it ({@link Pull}): the highest epoch it knows
     * for it, the latest event it knows of each map of the partition, and the {@link Handover} items
     * of the sender (neither in a repair). Only the first chunk carries the marks. The first
     * and last carry the same receipts. {@code last}: no chunk follows.
     * {@code completePrimary}: the sender was the active primary with no missing entries.
     * A backup must not assume this of an older reply that lacks the field.
     */
    public record Copy(
            int partition,
            long epoch,
            List<StoredEntry> entries,
            Map<String, EventMark> eventMarks,
            List<byte[]> handover,
            boolean last,
            boolean completePrimary)
            implements Message {
        public static final MessageType<Copy> TYPE = new MessageType<>(
                32,
                Copy.class,
                in -> new Copy(
                        in.readInt(),
                        in.readLong(),
                        readEntries(in),
                        Wire.appended(in, PartitionMessages::readMarks, Map.of()),
                        Wire.appended(in, PartitionMessages::readItems, List.of()),
                        Wire.appended(in, DataInput::readBoolean, true),
                        Wire.appended(in, DataInput::readBoolean, false)));

        /** A copy of entries only, whole, without event marks nor handover items. */
        public Copy(int partition, long epoch, List<StoredEntry> entries) {
            this(partition, epoch, entries, Map.of(), List.of(), true, false);
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(partition);
            out.writeLong(epoch);
            writeEntries(out, entries);
            writeMarks(out, eventMarks);
            writeItems(out, handover);
            out.writeBoolean(last);
            out.writeBoolean(completePrimary);
        }
    }

    /**
     * A primary that just took a new epoch tells its backups before it serves: a later primary that
     * pulls from any of them then takes a higher one. Answered by an {@link io.fginc.legio.internal.net.Ack}.
     */
    public record Claim(int partition, long epoch) implements Message {
        public static final MessageType<Claim> TYPE =
                new MessageType<>(33, Claim.class, in -> new Claim(in.readInt(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(partition);
            out.writeLong(epoch);
        }
    }

    /** A resolver chose an older write. Reconcile only the version the backup actually reported. */
    public record ReadRepair(
            int partition,
            long epoch,
            String primary,
            String map,
            byte[] key,
            long observedTime,
            String observedWriter,
            boolean observedRemoval,
            Versioned winner)
            implements Message {
        public static final MessageType<ReadRepair> TYPE = new MessageType<>(
                38,
                ReadRepair.class,
                in -> new ReadRepair(
                        in.readInt(),
                        in.readLong(),
                        in.readUTF(),
                        in.readUTF(),
                        Wire.readBytes(in),
                        in.readLong(),
                        in.readUTF(),
                        in.readBoolean(),
                        Wire.readVersioned(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(partition);
            out.writeLong(epoch);
            out.writeUTF(primary);
            out.writeUTF(map);
            Wire.writeBytes(out, key);
            out.writeLong(observedTime);
            out.writeUTF(observedWriter);
            out.writeBoolean(observedRemoval);
            Wire.writeVersioned(out, winner);
        }
    }

    /**
     * The digests of the primary's copy, range after range: its {@link RangeDigests}, or with {@code verify}
     * the leaves of a {@link MerkleTree} of the whole copy. The backup answers its own of the same kind
     * ({@link Leaves}) when they differ.
     */
    record Compare(int partition, long epoch, String primary, byte[] digests, boolean verify) implements Message {
        static final MessageType<Compare> TYPE = new MessageType<>(
                34,
                Compare.class,
                in -> new Compare(in.readInt(), in.readLong(), in.readUTF(), Wire.readBytes(in), in.readBoolean()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(partition);
            out.writeLong(epoch);
            out.writeUTF(primary);
            Wire.writeBytes(out, digests);
            out.writeBoolean(verify);
        }
    }

    record Leaves(byte[] hashes) implements Message {
        static final MessageType<Leaves> TYPE =
                new MessageType<>(35, Leaves.class, in -> new Leaves(Wire.readBytes(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            Wire.writeBytes(out, hashes);
        }
    }

    /**
     * One step of the merge of a divergent Merkle range, in pieces of at most {@link
     * io.fginc.legio.internal.net.Messenger#PIECE_BYTES} past their first entry. The receiver merges
     * {@code entries}, a piece of the sender's range. Without {@code page}, it answers an {@link
     * io.fginc.legio.internal.net.Ack}; with it, a {@link Copy} of the next piece of its own range, in
     * order of map then key, after the entry {@code afterMap} / {@code afterKey} ({@code null}: from
     * the start), {@code last} when no piece follows.
     */
    record Exchange(
            int partition,
            long epoch,
            String primary,
            int range,
            List<StoredEntry> entries,
            boolean page,
            String afterMap,
            byte[] afterKey)
            implements Message {
        static final MessageType<Exchange> TYPE = new MessageType<>(36, Exchange.class, in -> {
            int partition = in.readInt();
            long epoch = in.readLong();
            String primary = in.readUTF();
            int range = in.readInt();
            List<StoredEntry> entries = readEntries(in);
            boolean page = in.readBoolean();
            boolean after = in.readBoolean();
            String afterMap = after ? in.readUTF() : null;
            byte[] afterKey = after ? Wire.readBytes(in) : null;
            return new Exchange(partition, epoch, primary, range, entries, page, afterMap, afterKey);
        });

        Exchange {
            if ((afterMap == null) != (afterKey == null)) {
                throw new IllegalArgumentException("afterMap and afterKey go together");
            }
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(partition);
            out.writeLong(epoch);
            out.writeUTF(primary);
            out.writeInt(range);
            writeEntries(out, entries);
            out.writeBoolean(page);
            out.writeBoolean(afterMap != null);
            if (afterMap != null) {
                out.writeUTF(afterMap);
                Wire.writeBytes(out, afterKey);
            }
        }
    }

    static void writeMarks(DataOutput out, Map<String, EventMark> marks) throws IOException {
        out.writeInt(marks.size());
        for (Map.Entry<String, EventMark> e : marks.entrySet()) {
            out.writeUTF(e.getKey());
            out.writeLong(e.getValue().epoch());
            out.writeLong(e.getValue().seq());
        }
    }

    static Map<String, EventMark> readMarks(DataInput in) throws IOException {
        int n = BoundedInput.count(in, 1);
        Map<String, EventMark> marks = new HashMap<>(n);
        for (int i = 0; i < n; i++) {
            marks.put(in.readUTF(), new EventMark(in.readLong(), in.readLong()));
        }
        return marks;
    }

    private static void writeItems(DataOutput out, List<byte[]> items) throws IOException {
        out.writeInt(items.size());
        for (byte[] item : items) {
            Wire.writeBytes(out, item);
        }
    }

    private static List<byte[]> readItems(DataInput in) throws IOException {
        int n = BoundedInput.count(in, 1);
        List<byte[]> items = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            items.add(Wire.readBytes(in));
        }
        return items;
    }

    static void writeEntries(DataOutput out, List<StoredEntry> entries) throws IOException {
        out.writeInt(entries.size());
        for (StoredEntry e : entries) {
            out.writeUTF(e.map());
            Wire.writeBytes(out, e.key());
            Wire.writeVersioned(out, e.value());
        }
    }

    private static List<StoredEntry> readEntries(DataInput in) throws IOException {
        int n = BoundedInput.count(in, 1);
        List<StoredEntry> entries = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            entries.add(new StoredEntry(in.readUTF(), Wire.readBytes(in), Wire.readVersioned(in)));
        }
        return entries;
    }
}
