package io.fginc.legio.collections;

import io.fginc.legio.api.LegioList;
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
 * The operations of a list, run on its primary. The entry holds the order (long), the term of its last write
 * (text), the count of the elements (int), then per element its length (int) and its bytes. A list without
 * elements has no entry. Only the element concerned reaches the primary, which rewrites and replicates the
 * whole entry.
 *
 * <p><b>Order.</b> A number that names an arrangement of the elements. As long as it is the same, the first
 * {@code n} elements that a reader has seen are still the first {@code n}, replacements aside. It changes when an
 * element is inserted before the end or removed, and at the first write of another
 * {@link EntryCommand.Primary#term() term}: this primary may lack elements that the former one had shown. One
 * case is left to the reader: a primary that lacks the last elements and has written nothing yet has the same
 * order and fewer elements ({@link Read}).
 */
final class ListCommands {
    static final String LISTS = "lists";

    /** The index of an element added at the end. */
    static final int END = -1;

    /** The order to give to {@link Read} when any will do. {@link #newOrder} never makes it. */
    static final long ANY = 0;

    /** Why a write was refused, besides its index: the byte it answers. */
    static final byte TOO_MANY_ELEMENTS = 1;

    static final byte TOO_MANY_BYTES = 2;

    private ListCommands() {}

    /** Unlike any order made before, on this primary or another. */
    static long newOrder(EntryCommand.Primary primary) {
        long order = primary.timestamp() ^ (long) primary.term().hashCode() << Integer.SIZE;
        return order == ANY ? 1 : order;
    }

    /** An entry whose elements stay encoded, from {@code start} to its end. */
    private record Stored(byte[] entry, long order, String term, int count, int start) {
        static Stored of(byte[] entry) {
            if (entry == null) return new Stored(new byte[0], ANY, null, 0, 0);
            try (BoundedInput in = new BoundedInput(entry)) {
                long order = in.readLong();
                String term = in.readUTF();
                int count = BoundedInput.count(in, Integer.BYTES);
                return new Stored(entry, order, term, count, entry.length - in.remaining());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        /** The bytes of the elements alone, without their lengths. */
        int bytes() {
            return entry.length - start - Integer.BYTES * count;
        }

        /** Where the element starts, its length included; the end of the entry for the index {@code count}. */
        int offset(int index) {
            int offset = start;
            for (int i = 0; i < index; i++) offset = next(offset);
            return offset;
        }

        private int length(int offset) {
            int length = entry.length - offset < Integer.BYTES
                    ? -1
                    : ByteBuffer.wrap(entry).getInt(offset);
            if (length < 0 || length > entry.length - offset - Integer.BYTES)
                throw new UncheckedIOException(new IOException("Corrupt list entry"));
            return length;
        }

        /** Where the following element starts. */
        int next(int offset) {
            return offset + Integer.BYTES + length(offset);
        }

        byte[] element(int offset) {
            byte[] element = new byte[length(offset)];
            System.arraycopy(entry, offset + Integer.BYTES, element, 0, element.length);
            return element;
        }

        /** This entry with {@code added}, unless it is null, in place of what lies between two offsets. */
        byte[] write(EntryCommand.Primary primary, boolean moved, int count, int from, int to, byte[] added) {
            var bytes = new ByteArrayOutputStream(entry.length + 64 + (added == null ? 0 : added.length));
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                out.writeLong(moved || !primary.term().equals(term) ? newOrder(primary) : order);
                out.writeUTF(primary.term());
                out.writeInt(count);
                out.write(entry, start, from - start);
                if (added != null) Fields.writeBytes(out, added);
                out.write(entry, to, entry.length - to);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return bytes.toByteArray();
        }
    }

    /** The measures of a list, zeros when it has no entry. */
    static Map<String, Long> measures(byte[] entry) {
        var list = Stored.of(entry);
        return Map.of("elements", (long) list.count(), "bytes", list.count() == 0 ? 0L : list.bytes());
    }

    private static byte[] number(int number) {
        return ByteBuffer.allocate(Integer.BYTES).putInt(number).array();
    }

    /** Flag false, value = the size (4 bytes): the list has no such index. */
    private static EntryCommand.Outcome outside(Stored list) {
        return EntryCommand.Outcome.read(number(list.count()), false);
    }

    /** Flag false, value = the reason (1 byte). */
    private static EntryCommand.Outcome full(byte reason) {
        return EntryCommand.Outcome.read(new byte[] {reason}, false);
    }

    /** A write: it needs the primary, whose term it stores. */
    private interface Write extends EntryCommand {
        @Override
        default Outcome apply(byte[] entry) {
            throw new UnsupportedOperationException("The order of a list comes from its primary");
        }
    }

    /**
     * Inserts an element at an index from 0 to the size, or at the {@link #END}. Flag = true, value = its index (4
     * bytes). Flag false when refused: {@link #outside} or {@link #full}.
     */
    record Insert(int index, byte[] element) implements Write {
        static final byte CODE = 40;

        @Override
        public Outcome apply(byte[] entry, Primary primary) {
            var list = Stored.of(entry);
            int at = index == END ? list.count() : index;
            if (at < 0 || at > list.count()) return outside(list);
            if (list.count() >= LegioList.MAX_SIZE) return full(TOO_MANY_ELEMENTS);
            if (element.length > LegioList.MAX_BYTES - list.bytes()) return full(TOO_MANY_BYTES);
            int offset = at == list.count() ? list.entry().length : list.offset(at);
            byte[] written = list.write(primary, at < list.count(), list.count() + 1, offset, offset, element);
            return new Outcome(written, number(at), true);
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            out.writeInt(index);
            Fields.writeBytes(out, element);
        }
    }

    /** Replaces an element. Flag = true, value = the one it was. Flag false as {@link Insert}. */
    record Set(int index, byte[] element) implements Write {
        static final byte CODE = 41;

        @Override
        public Outcome apply(byte[] entry, Primary primary) {
            var list = Stored.of(entry);
            if (index < 0 || index >= list.count()) return outside(list);
            int offset = list.offset(index);
            byte[] previous = list.element(offset);
            if (element.length > LegioList.MAX_BYTES - list.bytes() + previous.length) return full(TOO_MANY_BYTES);
            byte[] written = list.write(primary, false, list.count(), offset, list.next(offset), element);
            return new Outcome(written, previous, true);
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            out.writeInt(index);
            Fields.writeBytes(out, element);
        }
    }

    /**
     * Removes an element, and the entry with the last one. Flag = true, value = the element. Flag false when
     * {@link #outside}.
     */
    record Remove(int index) implements Write {
        static final byte CODE = 42;

        @Override
        public Outcome apply(byte[] entry, Primary primary) {
            var list = Stored.of(entry);
            if (index < 0 || index >= list.count()) return outside(list);
            int offset = list.offset(index);
            byte[] element = list.element(offset);
            if (list.count() == 1) return Outcome.removal(element, true);
            byte[] written = list.write(primary, true, list.count() - 1, offset, list.next(offset), null);
            return new Outcome(written, element, true);
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            out.writeInt(index);
        }
    }

    /**
     * Reads at most {@code max} elements from an index, or the size alone with 0. Flag = true, value = the
     * {@link Found}, without elements when the index is not below the size. Flag false, value = {@code null},
     * when the elements before this index are not those of the order given: it has changed, or
     * the list has become shorter.
     */
    record Read(int index, long order, int max) implements EntryCommand {
        static final byte CODE = 43;

        @Override
        public Outcome apply(byte[] entry) {
            var list = Stored.of(entry);
            if (order != ANY && (order != list.order() || index > list.count())) return Outcome.read(null, false);
            List<byte[]> elements = new ArrayList<>();
            if (index >= 0 && index < list.count() && max > 0) {
                int offset = list.offset(index);
                for (int i = Math.min(max, list.count() - index); i > 0; i--) {
                    elements.add(list.element(offset));
                    offset = list.next(offset);
                }
            }
            return Outcome.read(new Found(list.order(), list.count(), elements).encode(), true);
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
            out.writeInt(index);
            out.writeLong(order);
            out.writeInt(max);
        }
    }

    /** The order, the size of the whole list, and the elements that were read. */
    record Found(long order, int size, List<byte[]> elements) {
        byte[] encode() {
            var bytes = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                out.writeLong(order);
                out.writeInt(size);
                out.writeInt(elements.size());
                for (byte[] element : elements) Fields.writeBytes(out, element);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return bytes.toByteArray();
        }

        static Found decode(byte[] raw) {
            try (BoundedInput in = new BoundedInput(raw)) {
                long order = in.readLong();
                int size = in.readInt();
                int count = BoundedInput.count(in, Integer.BYTES);
                List<byte[]> elements = new ArrayList<>(count);
                for (int i = 0; i < count; i++) elements.add(Fields.readBytes(in));
                return new Found(order, size, elements);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
