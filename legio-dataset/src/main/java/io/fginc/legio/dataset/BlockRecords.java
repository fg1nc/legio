package io.fginc.legio.dataset;

import io.fginc.legio.dataset.api.Record;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * The records of one shuffle block, read from its {@link ShuffleStore.BlockSource} a range at a time:
 * it holds the range being read, never the block. Each record is
 * {@code int length | key | int length | value}, length {@code -1} for no key.
 *
 * <p>A record that does not fit in a range is read whole, with as many bytes as it takes.
 */
final class BlockRecords {

    private static final byte[] NONE = {};

    private final ShuffleStore.BlockSource source;
    private final int range;
    private byte[] buffer = NONE;
    private int position;

    /**
     * @param range how many bytes to ask the source for at a time; at least 1
     */
    BlockRecords(ShuffleStore.BlockSource source, int range) {
        if (range < 1) {
            throw new IllegalArgumentException("Ranges of at least one byte: " + range);
        }
        this.source = source;
        this.range = range;
    }

    /**
     * The next record of the block, {@code null} at its end.
     *
     * @throws IOException when the source fails, or the block is damaged (a record cut short)
     */
    Record next() throws IOException {
        if (!buffered(4)) {
            if (position == buffer.length) {
                return null;
            }
            throw damaged();
        }
        int key = length(0);
        int valueAt = 4 + Math.max(key, 0);
        if (!buffered(valueAt + 4L)) {
            throw damaged();
        }
        int value = length(valueAt);
        long size = valueAt + 4L + Math.max(value, 0);
        if (size > Integer.MAX_VALUE - 16 || !buffered(size)) {
            throw damaged();
        }
        BoundedInput in = new BoundedInput(buffer, position, (int) size);
        Record record = new Record(Fields.readBytes(in), Fields.readBytes(in));
        position += (int) size;
        return record;
    }

    /** The length at {@code at} bytes from the position: -1 (no key) or more. */
    private int length(int at) throws IOException {
        int n = ByteBuffer.wrap(buffer, position + at, 4).getInt();
        if (n < -1) {
            throw damaged();
        }
        return n;
    }

    /** Whether {@code n} bytes are buffered from the position, after reading more when they are not. */
    private boolean buffered(long n) throws IOException {
        while (buffer.length - position < n) {
            long missing = n - (buffer.length - position);
            byte[] more = source.next((int) Math.min(Integer.MAX_VALUE - 16, Math.max(range, missing)));
            if (more.length == 0) {
                return false;
            }
            int left = buffer.length - position;
            if (left == 0) {
                buffer = more;
                position = 0;
                continue;
            }
            byte[] joined = Arrays.copyOfRange(buffer, position, position + left + more.length);
            System.arraycopy(more, 0, joined, left, more.length);
            buffer = joined;
            position = 0;
        }
        return true;
    }

    private static IOException damaged() {
        return new IOException("Damaged shuffle block: a record cut short");
    }
}
