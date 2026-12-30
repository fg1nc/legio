package io.fginc.legio.collections;

import io.fginc.legio.api.LegioMultiMap;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.EntryCommand;
import java.io.DataOutput;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * The operations of a multimap, run on the primary of a key. The entry of a key holds its values: their
 * count (int), then per value, oldest first, its length (int) and its bytes. A key without values has no
 * entry. Only the value concerned reaches the primary, which rewrites and replicates the whole entry.
 */
final class MultiMapCommands {
    static final String MULTIMAPS = "multimaps";
    private static final int HEADER = Integer.BYTES;

    /** Why {@link Add} refused a value: the byte it answers. */
    static final byte TOO_MANY_VALUES = 1;

    static final byte TOO_MANY_BYTES = 2;

    private MultiMapCommands() {}

    private static int count(byte[] entry) {
        return entry == null ? 0 : ByteBuffer.wrap(entry).getInt();
    }

    /** The bytes of the values alone, without the lengths and the count. */
    private static int bytes(byte[] entry) {
        return entry == null ? 0 : entry.length - HEADER - Integer.BYTES * count(entry);
    }

    /** Where the value starts, its length included; -1 when the entry does not hold it. */
    private static int find(byte[] entry, byte[] value) {
        if (entry == null) return -1;
        ByteBuffer in = ByteBuffer.wrap(entry);
        for (int i = in.getInt(); i > 0; i--) {
            int start = in.position();
            int length = in.getInt();
            if (length < 0 || length > in.remaining())
                throw new UncheckedIOException(new IOException("Corrupt multimap entry"));
            int from = in.position();
            if (length == value.length && Arrays.equals(entry, from, from + length, value, 0, length)) return start;
            in.position(from + length);
        }
        return -1;
    }

    /** The values of an entry, or of the answer of {@link Values} and {@link RemoveAll}; empty for {@code null}. */
    static List<byte[]> values(byte[] entry) {
        if (entry == null) return List.of();
        try (BoundedInput in = new BoundedInput(entry)) {
            int count = BoundedInput.count(in, Integer.BYTES);
            List<byte[]> values = new ArrayList<>(count);
            for (int i = 0; i < count; i++) values.add(in.readNBytes(BoundedInput.count(in, 1)));
            return values;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Adds a value after the others. Flag = added. When not added, value = {@code null} if the key already
     * holds it, else one byte, {@link #TOO_MANY_VALUES} or {@link #TOO_MANY_BYTES}.
     */
    record Add(byte[] value) implements EntryCommand {
        static final byte CODE = 17;

        @Override
        public Outcome apply(byte[] entry) {
            if (find(entry, value) >= 0) return Outcome.read(null, false);
            int count = count(entry);
            if (count >= LegioMultiMap.MAX_VALUES) return Outcome.read(new byte[] {TOO_MANY_VALUES}, false);
            if (value.length > LegioMultiMap.MAX_BYTES - bytes(entry))
                return Outcome.read(new byte[] {TOO_MANY_BYTES}, false);
            int length = entry == null ? HEADER : entry.length;
            byte[] written = entry == null
                    ? new byte[length + Integer.BYTES + value.length]
                    : Arrays.copyOf(entry, length + Integer.BYTES + value.length);
            ByteBuffer.wrap(written)
                    .putInt(0, count + 1)
                    .putInt(length, value.length)
                    .put(length + Integer.BYTES, value);
            return new Outcome(written, null, true);
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            Fields.writeBytes(out, value);
        }
    }

    /** Removes a value, and the entry with its last one. Flag = removed. */
    record Remove(byte[] value) implements EntryCommand {
        static final byte CODE = 18;

        @Override
        public Outcome apply(byte[] entry) {
            int start = find(entry, value);
            if (start < 0) return Outcome.read(null, false);
            int count = count(entry);
            if (count == 1) return Outcome.removal(null, true);
            int size = Integer.BYTES + value.length;
            byte[] written = Arrays.copyOf(entry, entry.length - size);
            System.arraycopy(entry, start + size, written, start, written.length - start);
            ByteBuffer.wrap(written).putInt(0, count - 1);
            return new Outcome(written, null, true);
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            Fields.writeBytes(out, value);
        }
    }

    /** Removes the entry. Value = the entry it was, {@code null} when absent. Flag = removed. */
    record RemoveAll() implements EntryCommand {
        static final byte CODE = 19;

        @Override
        public Outcome apply(byte[] entry) {
            return entry == null ? Outcome.read(null, false) : Outcome.removal(entry, true);
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) {}
    }

    /** Reads the entry. Value = the entry, {@code null} when absent. */
    record Values() implements EntryCommand {
        static final byte CODE = 20;

        @Override
        public Outcome apply(byte[] entry) {
            return Outcome.read(entry, entry != null);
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
        public void writeArguments(DataOutput out) {}
    }

    /** Counts the values. Value = the count (4 bytes), {@code null} when the entry is absent. */
    record Count() implements EntryCommand {
        static final byte CODE = 21;

        @Override
        public Outcome apply(byte[] entry) {
            return Outcome.read(entry == null ? null : Arrays.copyOf(entry, HEADER), entry != null);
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
        public void writeArguments(DataOutput out) {}
    }
}
