package io.fginc.legio.collections;

import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.EntryCommand;
import io.fginc.legio.spi.EntryCommand.Outcome;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.*;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public final class BufferCommands implements EntryCommand.Provider {
    public static final String QUEUES = "queues";
    public static final String DURABLE_QUEUES = "durable-queues";
    public static final String TOPICS = "topics";
    public static final Capability SERVICE = new Capability("collections", 1);

    @Override
    public Capability service() {
        return SERVICE;
    }

    @Override
    public EntryCommand read(byte code, DataInput in) throws IOException {
        return switch (code) {
            case BufferRead.CODE -> new BufferRead(in.readInt(), in.readLong(), in.readInt());
            case BufferAppend.CODE -> BufferAppend.readArguments(in);
            case BufferPoll.CODE -> new BufferPoll(in.readInt(), in.readLong());
            case BufferDrain.CODE ->
                new BufferDrain(in.readInt(), in.readLong(), in.readInt(), in.readInt(), in.readBoolean());
            case MultiMapCommands.Add.CODE -> new MultiMapCommands.Add(Fields.readBytes(in));
            case MultiMapCommands.Remove.CODE -> new MultiMapCommands.Remove(Fields.readBytes(in));
            case MultiMapCommands.RemoveAll.CODE -> new MultiMapCommands.RemoveAll();
            case MultiMapCommands.Values.CODE -> new MultiMapCommands.Values();
            case MultiMapCommands.Count.CODE -> new MultiMapCommands.Count();
            case RingCommands.Add.CODE -> new RingCommands.Add(in.readInt(), in.readBoolean(), Fields.readBytes(in));
            case RingCommands.Read.CODE -> new RingCommands.Read(in.readInt(), in.readLong(), in.readInt());
            case ListCommands.Insert.CODE -> new ListCommands.Insert(in.readInt(), Fields.readBytes(in));
            case ListCommands.Set.CODE -> new ListCommands.Set(in.readInt(), Fields.readBytes(in));
            case ListCommands.Remove.CODE -> new ListCommands.Remove(in.readInt());
            case ListCommands.Read.CODE -> new ListCommands.Read(in.readInt(), in.readLong(), in.readInt());
            default -> throw new IOException("Unknown collection operation " + code);
        };
    }

    /** The capacity stored, as answered when it differs from the caller's: flag false. */
    private static Outcome otherCapacity(BufferEntry entry) {
        return Outcome.read(
                ByteBuffer.allocate(Integer.BYTES).putInt(entry.capacity()).array(), false);
    }

    /**
     * Reads a queue or topic ({@link BufferEntry}) on its primary: only the elements from sequence
     * {@code from} on, at most {@code max}, travel back, not the whole entry. Value = the
     * {@link BufferEntry.Slice}, flag = true; when the entry was made with another capacity, flag =
     * false and value = that capacity (4 bytes). An absent entry reads as empty.
     */
    record BufferRead(int capacity, long from, int max) implements EntryCommand {
        static final byte CODE = 14;

        @Override
        public Outcome apply(byte[] value) {
            return read(value, 0);
        }

        @Override
        public Outcome apply(byte[] value, Primary primary) {
            return read(value, primary.since());
        }

        private Outcome read(byte[] value, long start) {
            BufferEntry.Slice slice = value == null
                    ? BufferEntry.empty(capacity, start).slice(from, max)
                    : BufferEntry.slice(value, capacity, from, max);
            return slice == null
                    ? otherCapacity(BufferEntry.decode(value))
                    : Outcome.read(slice.startingAt(start).encode(), true);
        }

        @Override
        public boolean isRead() {
            return true;
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            out.writeInt(capacity);
            out.writeLong(from);
            out.writeInt(max);
        }
    }

    /**
     * Appends {@code payloads} to a queue or topic ({@link BufferEntry}) on its primary, in order,
     * creating the entry when absent: only the new elements travel to the primary. When full, a
     * topic ({@code overwrite}) drops its oldest elements, a queue stops appending. Value = the
     * {@link BufferEntry.Appended}, flag = true; when the entry was made with another capacity, flag
     * = false and value = that capacity (4 bytes), and nothing is written.
     */
    record BufferAppend(int capacity, boolean overwrite, List<byte[]> payloads) implements EntryCommand {
        static final byte CODE = 15;

        public BufferAppend {
            payloads = List.copyOf(payloads);
        }

        @Override
        public Outcome apply(byte[] value) {
            return append(value, 0);
        }

        @Override
        public Outcome apply(byte[] value, Primary primary) {
            return append(value, primary.since());
        }

        private Outcome append(byte[] value, long start) {
            BufferEntry entry = value == null ? BufferEntry.empty(capacity, start) : BufferEntry.decode(value);
            if (entry.capacity() != capacity) {
                return otherCapacity(entry);
            }
            long first = -1;
            int count = 0;
            for (byte[] payload : payloads) {
                long sequence = entry.append(payload, overwrite);
                if (sequence < 0) {
                    break;
                }
                if (count++ == 0) {
                    first = sequence;
                }
            }
            byte[] answer = new BufferEntry.Appended(first, count).encode();
            if (count == 0 && value != null) {
                return Outcome.read(answer, true);
            }
            return new Outcome(entry.encode(), answer, true);
        }

        /** For a queue, the elements added. A topic drops others at the same time: both whole values. */
        @Override
        public Change change(byte[] before, byte[] after) {
            return overwrite ? new Change(before, after) : new Change(null, BufferEntry.added(before, after));
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            out.writeInt(capacity);
            out.writeBoolean(overwrite);
            out.writeInt(payloads.size());
            for (byte[] payload : payloads) {
                Fields.writeBytes(out, payload);
            }
        }

        static BufferAppend readArguments(DataInput in) throws IOException {
            int capacity = in.readInt();
            boolean overwrite = in.readBoolean();
            int n = BoundedInput.count(in, Integer.BYTES);
            List<byte[]> payloads = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                payloads.add(Fields.readBytes(in));
            }
            return new BufferAppend(capacity, overwrite, payloads);
        }
    }

    /**
     * Takes the head of a queue ({@link BufferEntry}) on its primary: only that element travels
     * back, and the caller sends nothing but this operation. The entry is cut from its stored
     * bytes, without decoding the other elements. With {@code expected} not -1, takes the head only
     * if its sequence is that one: a caller that checked the head it read. Value = the payload
     * taken, or {@code null} when empty, flag = true; when the head is not {@code expected}, flag =
     * false and value = {@code null}; when the entry was made with another capacity, flag = false
     * and value = that capacity (4 bytes). Only a taken head is written.
     */
    record BufferPoll(int capacity, long expected) implements EntryCommand {
        static final byte CODE = 16;

        @Override
        public Outcome apply(byte[] value) {
            if (value == null) {
                return Outcome.read(null, true);
            }
            if (BufferEntry.capacity(value) != capacity) {
                return otherCapacity(BufferEntry.decode(value));
            }
            BufferEntry.Taken taken = BufferEntry.take(value, expected, 1, Integer.MAX_VALUE);
            if (taken.slice().payloads().isEmpty()) {
                return Outcome.read(null, expected == -1);
            }
            return new Outcome(taken.rest(), taken.slice().payloads().getFirst(), true);
        }

        /** The element taken. */
        @Override
        public Change change(byte[] before, byte[] after) {
            return new Change(BufferEntry.removed(before, after), null);
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            out.writeInt(capacity);
            out.writeLong(expected);
        }
    }

    /**
     * Takes the first elements of a queue ({@link BufferEntry}) on its primary, in one write: at most
     * {@code max} elements and {@code maxBytes} bytes, but at least one element when there is one. The rest of
     * the entry goes to the backups once, whatever the number taken.
     *
     * <p>With {@code peek}, takes nothing: a caller that checks the elements first reads them so, then
     * takes them with {@code expected}, the sequence of the first one. Only elements that follow one another from
     * that sequence are then taken, so none that the caller has not seen. {@code expected} -1: whatever they are.
     *
     * <p>Value = the {@link BufferEntry.Slice} of the elements, with the bounds of the queue without them:
     * nothing is left when {@code oldest} is {@code next}. Flag = true; when the entry was made with another
     * capacity, flag = false and value = that capacity (4 bytes).
     */
    record BufferDrain(int capacity, long expected, int max, int maxBytes, boolean peek) implements EntryCommand {
        static final byte CODE = 22;

        @Override
        public Outcome apply(byte[] value) {
            if (value == null) {
                return Outcome.read(BufferEntry.empty(capacity).slice(0, 0).encode(), true);
            }
            if (BufferEntry.capacity(value) != capacity) {
                return otherCapacity(BufferEntry.decode(value));
            }
            BufferEntry.Taken taken = BufferEntry.take(value, expected, max, maxBytes);
            byte[] answer = taken.slice().encode();
            return peek || taken.slice().payloads().isEmpty()
                    ? Outcome.read(answer, true)
                    : new Outcome(taken.rest(), answer, true);
        }

        /** The elements taken. */
        @Override
        public Change change(byte[] before, byte[] after) {
            return new Change(BufferEntry.removed(before, after), null);
        }

        @Override
        public boolean isRead() {
            return peek;
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            out.writeInt(capacity);
            out.writeLong(expected);
            out.writeInt(max);
            out.writeInt(maxBytes);
            out.writeBoolean(peek);
        }
    }
}
