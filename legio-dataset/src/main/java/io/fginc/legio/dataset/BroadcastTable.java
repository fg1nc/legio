package io.fginc.legio.dataset;

import io.fginc.legio.dataset.api.LookupRecords;
import io.fginc.legio.dataset.api.Record;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * Records held once in a member and read by several tasks at a time, by key. Kept serialized: a value is decoded for
 * each task that reads it, so that no task sees what another did to it.
 *
 * <p>One array holds the records as a shuffle block does, {@code int length | key | int length | value}, length
 * {@code -1} for a null value. Three others find them: the position of each record, the next record of the same key,
 * and a hash table of the first record of each key, at most two thirds full.
 */
final class BroadcastTable {

    private static final int NONE = -1;

    private final byte[] records;
    private final ByteBuffer ints;
    private final int[] positions;
    private final int[] next;
    private final int[] heads;

    private BroadcastTable(byte[] records, int count) {
        this.records = records;
        this.ints = ByteBuffer.wrap(records);
        this.positions = new int[count];
        this.next = new int[count];
        this.heads = new int[Integer.highestOneBit(Math.max(1, count + count / 2)) * 2];
        int at = 0;
        for (int i = 0; i < count; i++) {
            positions[i] = at;
            at = end(at);
        }
        Arrays.fill(heads, NONE);
        // Backwards, so that the values of a key come in the order of the records.
        for (int i = count - 1; i >= 0; i--) {
            int key = positions[i] + 4;
            int slot = slot(records, key, key + ints.getInt(positions[i]));
            next[i] = heads[slot];
            heads[slot] = i;
        }
    }

    /**
     * @param bytes the size of {@code records} as shuffle blocks
     * @throws IllegalStateException when it is not their size
     */
    static BroadcastTable of(Iterator<Record> records, int bytes) {
        byte[] all = new byte[bytes];
        ByteBuffer out = ByteBuffer.wrap(all);
        int count = 0;
        while (records.hasNext()) {
            Record record = records.next();
            int value = record.value() == null ? 0 : record.value().length;
            if (out.remaining() < 8L + record.key().length + value) {
                throw new IllegalStateException("More than " + bytes + " bytes of broadcast records");
            }
            out.putInt(record.key().length).put(record.key());
            out.putInt(record.value() == null ? NONE : value);
            if (record.value() != null) {
                out.put(record.value());
            }
            count++;
        }
        if (out.hasRemaining()) {
            throw new IllegalStateException("Less than " + bytes + " bytes of broadcast records");
        }
        return new BroadcastTable(all, count);
    }

    /** Bytes held, besides a few objects. */
    long bytes() {
        return records.length + 4L * (positions.length + next.length + heads.length);
    }

    /** A view for one task. */
    LookupRecords open() {
        return new LookupRecords() {
            private int at;

            @Override
            public List<byte[]> values(byte[] key) {
                int first = heads[slot(key, 0, key.length)];
                if (first == NONE) {
                    return List.of();
                }
                List<byte[]> values = new ArrayList<>();
                for (int i = first; i != NONE; i = next[i]) {
                    values.add(value(positions[i]));
                }
                return values;
            }

            @Override
            public boolean hasNext() {
                return at < positions.length;
            }

            @Override
            public Record next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                int position = positions[at++];
                int key = position + 4;
                return new Record(Arrays.copyOfRange(records, key, key + ints.getInt(position)), value(position));
            }
        };
    }

    private byte[] value(int position) {
        int at = position + 4 + ints.getInt(position);
        int length = ints.getInt(at);
        return length == NONE ? null : Arrays.copyOfRange(records, at + 4, at + 4 + length);
    }

    private int end(int position) {
        int at = position + 4 + ints.getInt(position);
        return at + 4 + Math.max(0, ints.getInt(at));
    }

    /** The slot of the key in {@code bytes} from {@code from} to {@code to}: its own, or the free one it would take. */
    private int slot(byte[] bytes, int from, int to) {
        int h = 1;
        for (int i = from; i < to; i++) {
            h = 31 * h + bytes[i];
        }
        h ^= h >>> 16;
        h *= 0x85ebca6b;
        h ^= h >>> 13;
        int mask = heads.length - 1;
        for (int slot = h & mask; ; slot = (slot + 1) & mask) {
            if (heads[slot] == NONE) {
                return slot;
            }
            int key = positions[heads[slot]] + 4;
            if (Arrays.equals(records, key, key + ints.getInt(key - 4), bytes, from, to)) {
                return slot;
            }
        }
    }
}
