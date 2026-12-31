package io.fginc.legio.collections;

import io.fginc.legio.api.LegioRingBuffer;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.EntryCommand;
import java.io.ByteArrayOutputStream;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The operations of a ring buffer, run on its primary. The entry is the log of a topic ({@link BufferEntry})
 * behind two fields: the edge (long) and the term (text) of its last addition.
 *
 * <p><b>Numbering.</b> Sequences follow one another during a run. A run starts at the millisecond of its
 * first addition, and ends when the {@link EntryCommand.Primary#term() term} changes or when it has used the
 * {@value #RUN} numbers of that millisecond. So a primary that missed the last additions, or that starts from
 * nothing, never gives a number again. On the two sides of a network split, two primaries can start a run in
 * the same millisecond: each term starts at another place in it ({@link #start}), far apart unless their
 * hashes are close.
 *
 * <p><b>Holes.</b> A position is good when it is an element's sequence, or follows one directly: a reader that
 * comes there has missed nothing known. The edge is the last of these positions before the oldest element: 0,
 * or the one after the last element overwritten. Any other position is one that this log lost.
 */
final class RingCommands {
    static final String RINGS = "rings";

    /** How many numbers a millisecond has: what the counter of a hybrid timestamp holds. A power of two. */
    static final int RUN = 1 << 16;

    private RingCommands() {}

    /** The first number of a run that this primary starts. */
    static long start(EntryCommand.Primary primary) {
        // Past the millisecond of a destruction: the ring destroyed may have used its numbers.
        long first = primary.since() == 0 ? 0 : primary.since() + RUN;
        return (Math.max(primary.timestamp(), first) & -RUN) + (primary.term().hashCode() & (RUN - 1));
    }

    /** Flag false, value = the capacity stored (4 bytes), when it is not the caller's. */
    private static EntryCommand.Outcome otherCapacity(int stored) {
        return EntryCommand.Outcome.read(
                ByteBuffer.allocate(Integer.BYTES).putInt(stored).array(), false);
    }

    private static byte[] encode(long edge, String term, BufferEntry log) {
        byte[] stored = log.encode();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(stored.length + 64);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeLong(edge);
            out.writeUTF(term);
            out.write(stored);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    /** What a buffer holds; zeros when it is {@code null}. */
    static Map<String, Long> measures(byte[] entry) {
        if (entry == null) return BufferEntry.empty(0).measures();
        try (BoundedInput in = new BoundedInput(entry)) {
            in.readLong();
            in.readUTF();
            return BufferEntry.decode(in.readAllBytes()).measures();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Adds an element, creating the buffer when absent. Value = its sequence (long),
     * {@link LegioRingBuffer#FULL} when refused, which writes nothing. Flag = true, unless
     * {@link #otherCapacity}.
     */
    record Add(int capacity, boolean overwrite, byte[] payload) implements EntryCommand {
        static final byte CODE = 30;

        @Override
        public Outcome apply(byte[] entry) {
            throw new UnsupportedOperationException("An addition is numbered by its primary");
        }

        @Override
        public Outcome apply(byte[] entry, Primary primary) {
            long edge = 0;
            String term = null;
            BufferEntry log = BufferEntry.empty(capacity);
            if (entry != null) {
                try (BoundedInput in = new BoundedInput(entry)) {
                    edge = in.readLong();
                    term = in.readUTF();
                    log = BufferEntry.decode(in.readAllBytes());
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                if (log.capacity() != capacity) return otherCapacity(log.capacity());
            }
            var items = log.items();
            long bytes = payload.length;
            for (var item : items) bytes += item.payload().length;
            while (!items.isEmpty() && (items.size() >= capacity || bytes > LegioRingBuffer.MAX_BYTES)) {
                if (!overwrite) return Outcome.read(sequence(LegioRingBuffer.FULL), true);
                var dropped = items.removeFirst();
                bytes -= dropped.payload().length;
                edge = dropped.sequence() + 1;
            }
            if (!primary.term().equals(term) || log.next() % RUN == 0) log.skipTo(Math.max(log.next(), start(primary)));
            long added = log.append(payload, false);
            return new Outcome(encode(edge, primary.term(), log), sequence(added), true);
        }

        private static byte[] sequence(long sequence) {
            return ByteBuffer.allocate(Long.BYTES).putLong(sequence).array();
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            out.writeInt(capacity);
            out.writeBoolean(overwrite);
            Fields.writeBytes(out, payload);
        }
    }

    /**
     * Reads at most {@code max} elements from a position, or the bounds alone with 0: only these elements
     * travel back. Value = the {@link Found}, flag = true. Flag false, value = a {@link Gap} when the position
     * is not a good one, or {@link #otherCapacity}.
     */
    record Read(int capacity, long from, int max) implements EntryCommand {
        static final byte CODE = 31;

        @Override
        public Outcome apply(byte[] entry) {
            if (entry == null) {
                return from > 0 ? new Gap(0, 0).outcome() : Outcome.read(new Found(0, 0, 0, List.of()).encode(), true);
            }
            try (BoundedInput in = new BoundedInput(entry)) {
                long good = in.readLong();
                in.readUTF();
                int stored = in.readInt();
                if (stored != capacity) return otherCapacity(stored);
                long next = in.readLong();
                int count = BoundedInput.count(in, Long.BYTES + Integer.BYTES);
                long oldest = next;
                List<BufferEntry.Item> found = new ArrayList<>();
                for (int i = 0; i < count; i++) {
                    long sequence = in.readLong();
                    int length = BoundedInput.count(in, 1);
                    if (i == 0) oldest = sequence;
                    if (max == 0 || from == next) break;
                    if (sequence < from) {
                        in.skipNBytes(length);
                        good = sequence + 1;
                        continue;
                    }
                    if (found.isEmpty() && from != LegioRingBuffer.OLDEST && from != sequence && from != good)
                        return new Gap(oldest, sequence).outcome();
                    found.add(new BufferEntry.Item(sequence, in.readNBytes(length)));
                    if (found.size() == max) break;
                }
                // Beyond the next position: the reader knows elements that this log does not.
                if (from > next) return new Gap(oldest, next).outcome();
                return Outcome.read(new Found(oldest, next, count, found).encode(), true);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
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

    /** The oldest sequence, the next position, how many elements are kept, and those that were read. */
    record Found(long oldest, long next, int size, List<BufferEntry.Item> items) {
        byte[] encode() {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                out.writeLong(oldest);
                out.writeLong(next);
                out.writeInt(size);
                out.writeInt(items.size());
                for (var item : items) {
                    out.writeLong(item.sequence());
                    Fields.writeBytes(out, item.payload());
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return bytes.toByteArray();
        }

        static Found decode(byte[] raw) {
            try (BoundedInput in = new BoundedInput(raw)) {
                long oldest = in.readLong();
                long next = in.readLong();
                int size = in.readInt();
                int count = BoundedInput.count(in, Long.BYTES + Integer.BYTES);
                List<BufferEntry.Item> items = new ArrayList<>(count);
                for (int i = 0; i < count; i++) items.add(new BufferEntry.Item(in.readLong(), Fields.readBytes(in)));
                return new Found(oldest, next, size, items);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /** Answers a position that is gone: the oldest sequence, and where to resume. 16 bytes. */
    record Gap(long oldest, long resumeAt) {
        static final int BYTES = 2 * Long.BYTES;

        EntryCommand.Outcome outcome() {
            return EntryCommand.Outcome.read(
                    ByteBuffer.allocate(BYTES).putLong(oldest).putLong(resumeAt).array(), false);
        }

        static Gap decode(byte[] raw) {
            ByteBuffer in = ByteBuffer.wrap(raw);
            return new Gap(in.getLong(), in.getLong());
        }
    }
}
