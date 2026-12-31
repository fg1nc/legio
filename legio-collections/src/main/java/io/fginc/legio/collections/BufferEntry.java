package io.fginc.legio.collections;

import io.fginc.legio.spi.BoundedInput;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The value of the map entry that holds one queue or topic: its capacity, the sequence the next
 * element gets, and the elements kept (oldest first, each with its sequence and serialized
 * payload). A topic's subscriber cursors are entries of their own. Read and written in place on
 * the primary by {@link BufferCommands.BufferRead}, {@link BufferCommands.BufferAppend},
 * {@link BufferCommands.BufferPoll} and {@link BufferCommands.BufferDrain}; whole by the clients' rarer
 * compare-and-set loops.
 *
 * <p>Layout: capacity (int), next sequence (long), element count (int), then per element its
 * sequence (long), payload length (int) and payload.
 */
public final class BufferEntry {

    /** An element: its sequence, the length of its payload. */
    private static final int ITEM_MIN_BYTES = Long.BYTES + Integer.BYTES;

    /** Where the element count is stored: after the capacity and the next sequence. */
    private static final int COUNT_OFFSET = Integer.BYTES + Long.BYTES;

    /** Capacity, next sequence, element count. */
    private static final int HEADER_BYTES = COUNT_OFFSET + Integer.BYTES;

    /** One element kept, with its sequence. */
    public record Item(long sequence, byte[] payload) {}

    /**
     * What a {@link BufferCommands.BufferRead} or a {@link BufferCommands.BufferDrain} found: the oldest
     * sequence kept, the sequence the next element will get, and the payloads from sequence {@code first}
     * on, in order.
     *
     * @param start the sequence that the structure started from after its last destruction, 0 when none is known: a
     *              reader below it knows elements of the structure destroyed
     */
    public record Slice(long oldest, long next, long first, List<byte[]> payloads, long start) {
        public Slice(long oldest, long next, long first, List<byte[]> payloads) {
            this(oldest, next, first, payloads, 0);
        }

        public Slice {
            payloads = List.copyOf(payloads);
        }

        Slice startingAt(long start) {
            return new Slice(oldest, next, first, payloads, start);
        }

        byte[] encode() {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                out.writeLong(oldest);
                out.writeLong(next);
                out.writeLong(first);
                out.writeInt(payloads.size());
                for (byte[] p : payloads) {
                    out.writeInt(p.length);
                    out.write(p);
                }
                out.writeLong(start);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return bytes.toByteArray();
        }

        /** The slice a {@link BufferCommands.BufferRead} or a {@link BufferCommands.BufferDrain} returned. */
        public static Slice decode(byte[] raw) {
            try (BoundedInput in = new BoundedInput(raw)) {
                long oldest = in.readLong();
                long next = in.readLong();
                long first = in.readLong();
                int n = BoundedInput.count(in, Integer.BYTES);
                List<byte[]> payloads = new ArrayList<>(n);
                for (int i = 0; i < n; i++) {
                    payloads.add(in.readNBytes(BoundedInput.count(in, 1)));
                }
                return new Slice(oldest, next, first, payloads, in.available() == 0 ? 0 : in.readLong());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /**
     * What a {@link BufferCommands.BufferAppend} did: the sequence of the first element appended and
     * how many were, fewer than asked when a queue was full.
     */
    public record Appended(long first, int count) {

        byte[] encode() {
            byte[] bytes = new byte[Long.BYTES + Integer.BYTES];
            ByteBuffer.wrap(bytes).putLong(first).putInt(count);
            return bytes;
        }

        /** The answer of a {@link BufferCommands.BufferAppend}. */
        public static Appended decode(byte[] raw) {
            ByteBuffer b = ByteBuffer.wrap(raw);
            return new Appended(b.getLong(), b.getInt());
        }
    }

    /**
     * The first elements of a queue, and the entry without them.
     *
     * @param slice the elements, and the bounds of the queue once they are taken
     * @param rest  the stored entry without them
     */
    record Taken(Slice slice, byte[] rest) {}

    private final int capacity;
    private long next;
    private final Deque<Item> items = new ArrayDeque<>();

    private BufferEntry(int capacity) {
        this.capacity = capacity;
    }

    /** A queue or topic of {@code capacity} that holds nothing yet. */
    public static BufferEntry empty(int capacity) {
        return new BufferEntry(capacity);
    }

    /** The same, whose first element gets the sequence {@code start}. */
    static BufferEntry empty(int capacity, long start) {
        BufferEntry entry = new BufferEntry(capacity);
        entry.next = start;
        return entry;
    }

    /** The entry stored as {@code raw}. */
    public static BufferEntry decode(byte[] raw) {
        try (BoundedInput in = new BoundedInput(raw)) {
            BufferEntry entry = new BufferEntry(in.readInt());
            entry.next = in.readLong();
            for (int i = BoundedInput.count(in, ITEM_MIN_BYTES); i > 0; i--) {
                entry.items.add(new Item(in.readLong(), in.readNBytes(BoundedInput.count(in, 1))));
            }
            return entry;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public byte[] encode() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(capacity);
            out.writeLong(next);
            out.writeInt(items.size());
            for (Item item : items) {
                out.writeLong(item.sequence());
                out.writeInt(item.payload().length);
                out.write(item.payload());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    public int capacity() {
        return capacity;
    }

    /** The sequence the next element gets. */
    public long next() {
        return next;
    }

    /** Gives the next element {@code sequence} instead, leaving a hole. It must not be below {@link #next()}. */
    void skipTo(long sequence) {
        if (sequence < next) throw new IllegalArgumentException("Sequences only grow");
        next = sequence;
    }

    /** The sequence of the oldest element kept; {@link #next()} when empty. */
    public long oldest() {
        return items.isEmpty() ? next : items.getFirst().sequence();
    }

    /** The elements kept, oldest first; changed in place. */
    public Deque<Item> items() {
        return items;
    }

    /**
     * Appends {@code payload}; when full, drops the oldest element if {@code overwrite}, else
     * appends nothing.
     *
     * @return the element's sequence, or -1 when the queue was full
     */
    public long append(byte[] payload, boolean overwrite) {
        if (items.size() >= capacity) {
            if (!overwrite) {
                return -1;
            }
            items.removeFirst();
        }
        long sequence = next++;
        items.add(new Item(sequence, payload));
        return sequence;
    }

    /**
     * Cuts the first elements off the queue stored as {@code raw}, without reading the others.
     *
     * @param expected -1, or the sequence that the first element must have. The following ones must then
     *     carry the next numbers: the cut stops before a hole
     * @param max      most elements to take
     * @param maxBytes most bytes of payloads to take. The first element is taken whatever its size
     */
    static Taken take(byte[] raw, long expected, int max, int maxBytes) {
        ByteBuffer in = ByteBuffer.wrap(raw);
        int capacity = in.getInt();
        long next = in.getLong();
        int count = in.getInt();
        List<byte[]> payloads = new ArrayList<>();
        long first = next;
        long oldest = next;
        long bytes = 0;
        int cut = in.position();
        for (int i = 0; i < count; i++) {
            long sequence = in.getLong();
            int length = in.getInt();
            if (length < 0 || length > in.remaining()) {
                throw new UncheckedIOException(new IOException("Corrupt queue entry"));
            }
            oldest = sequence;
            if (i == 0) first = sequence;
            bytes += length;
            if (i >= max || i > 0 && bytes > maxBytes || expected != -1 && sequence != expected + i) {
                break;
            }
            byte[] payload = new byte[length];
            in.get(payload);
            payloads.add(payload);
            cut = in.position();
            oldest = next;
        }
        byte[] rest = new byte[HEADER_BYTES + raw.length - cut];
        ByteBuffer.wrap(rest).putInt(capacity).putLong(next).putInt(count - payloads.size());
        System.arraycopy(raw, cut, rest, HEADER_BYTES, raw.length - cut);
        return new Taken(new Slice(oldest, next, first, payloads), rest);
    }

    /** The queue stored as {@code before}, with only the elements cut off its head to get {@code after}. */
    static byte[] removed(byte[] before, byte[] after) {
        byte[] head = Arrays.copyOf(before, HEADER_BYTES + before.length - after.length);
        ByteBuffer.wrap(head).putInt(COUNT_OFFSET, count(before) - count(after));
        return head;
    }

    private static int count(byte[] raw) {
        return ByteBuffer.wrap(raw).getInt(COUNT_OFFSET);
    }

    /** The queue stored as {@code after}, with only the elements that an append put after {@code before}. */
    static byte[] added(byte[] before, byte[] after) {
        long from = before == null ? 0 : ByteBuffer.wrap(before).getLong(Integer.BYTES);
        BufferEntry entry = decode(after);
        entry.items.removeIf(item -> item.sequence() < from);
        return entry.encode();
    }

    /** The elements stored in {@code raw}, whole or reduced to what changed; none when it is {@code null}. */
    static Deque<Item> items(byte[] raw) {
        return raw == null ? new ArrayDeque<>() : decode(raw).items;
    }

    /** What a queue or topic holds; zeros when it is {@code null}. */
    static Map<String, Long> measures(byte[] raw) {
        return (raw == null ? empty(0) : decode(raw)).measures();
    }

    Map<String, Long> measures() {
        Map<String, Long> measured = new LinkedHashMap<>();
        long bytes = 0;
        for (Item item : items) bytes += item.payload().length;
        measured.put("elements", (long) items.size());
        measured.put("capacity", (long) capacity);
        measured.put("bytes", bytes);
        measured.put("oldest-sequence", oldest());
        measured.put("next-sequence", next);
        return measured;
    }

    /** The capacity stored in {@code raw}. */
    static int capacity(byte[] raw) {
        return ByteBuffer.wrap(raw).getInt();
    }

    /** The elements from sequence {@code from} on, at most {@code max}. */
    Slice slice(long from, int max) {
        long first = Math.max(from, oldest());
        List<byte[]> payloads = new ArrayList<>();
        if (first < next) {
            for (Item item : items) {
                if (payloads.size() >= max) {
                    break;
                }
                if (item.sequence() >= first) {
                    payloads.add(item.payload());
                }
            }
        }
        return new Slice(oldest(), next, first, payloads);
    }

    /**
     * The capacity stored in {@code raw}, and the elements from sequence {@code from} on, at most
     * {@code max}: read straight from the stored bytes, skipping the other elements without copying
     * them. {@code null} when the stored capacity is not {@code capacity}.
     */
    static Slice slice(byte[] raw, int capacity, long from, int max) {
        try (BoundedInput in = new BoundedInput(raw)) {
            if (in.readInt() != capacity) {
                return null;
            }
            long next = in.readLong();
            int count = BoundedInput.count(in, ITEM_MIN_BYTES);
            long oldest = next;
            long first = from;
            List<byte[]> payloads = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                long sequence = in.readLong();
                int length = BoundedInput.count(in, 1);
                if (i == 0) {
                    oldest = sequence;
                    first = Math.max(from, oldest);
                }
                if (sequence >= first && payloads.size() < max) {
                    payloads.add(in.readNBytes(length));
                } else if (payloads.size() >= max) {
                    break;
                } else {
                    in.skipNBytes(length);
                }
            }
            if (count == 0) {
                first = Math.max(from, next);
            }
            return new Slice(oldest, next, first, payloads);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
