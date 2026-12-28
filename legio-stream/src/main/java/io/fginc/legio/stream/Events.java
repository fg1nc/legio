package io.fginc.legio.stream;

import io.fginc.legio.spi.BoundedInput;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/**
 * What flows on a channel between two subtasks, in order: elements, watermarks, barriers, the end.
 * A {@link Writer} encodes them into the body of a {@link StreamMessages.Batch}; {@link #decode}
 * reads them back.
 */
final class Events {

    static final byte ELEMENT = 0;
    static final byte WATERMARK = 1;
    static final byte IDLE = 2;
    static final byte BARRIER = 3;
    static final byte END = 4;

    private Events() {}

    /**
     * One event: an element ({@code key}, {@code value}, its event {@code time}), a watermark at
     * {@code time}, an idle mark, the barrier of checkpoint {@code time}, or the end of the channel.
     */
    record Event(byte kind, byte[] key, byte[] value, long time) {

        static Event watermark(long time) {
            return new Event(WATERMARK, null, null, time);
        }

        static Event idle() {
            return new Event(IDLE, null, null, 0);
        }

        static Event barrier(long checkpoint) {
            return new Event(BARRIER, null, null, checkpoint);
        }

        static Event end() {
            return new Event(END, null, null, 0);
        }
    }

    /** Events in a batch being filled. */
    static final class Writer {
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private final DataOutputStream out = new DataOutputStream(bytes);
        private int count;
        private int elements;

        void element(byte[] key, byte[] value, long time) {
            try {
                out.writeByte(ELEMENT);
                writeNullable(key);
                writeNullable(value);
                out.writeLong(time);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            count++;
            elements++;
        }

        void mark(byte kind, long time) {
            try {
                out.writeByte(kind);
                if (kind == WATERMARK || kind == BARRIER) {
                    out.writeLong(time);
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            count++;
        }

        int count() {
            return count;
        }

        int elements() {
            return elements;
        }

        int size() {
            return bytes.size();
        }

        /** The events so far; the writer starts empty again. */
        byte[] take() {
            byte[] taken = bytes.toByteArray();
            bytes.reset();
            count = 0;
            elements = 0;
            return taken;
        }

        private void writeNullable(byte[] b) throws IOException {
            if (b == null) {
                out.writeInt(-1);
            } else {
                out.writeInt(b.length);
                out.write(b);
            }
        }
    }

    static List<Event> decode(byte[] events) {
        List<Event> decoded = new ArrayList<>();
        try (DataInputStream in = new BoundedInput(events)) {
            while (in.available() > 0) {
                byte kind = in.readByte();
                decoded.add(
                        switch (kind) {
                            case ELEMENT -> new Event(ELEMENT, readNullable(in), readNullable(in), in.readLong());
                            case WATERMARK -> Event.watermark(in.readLong());
                            case IDLE -> Event.idle();
                            case BARRIER -> Event.barrier(in.readLong());
                            case END -> Event.end();
                            default -> throw new IOException("Unknown stream event " + kind);
                        });
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return decoded;
    }

    private static byte[] readNullable(DataInputStream in) throws IOException {
        int n = in.readInt();
        if (n == -1) {
            return null;
        }
        byte[] b = new byte[BoundedInput.checked(in, n, 1)];
        in.readFully(b);
        return b;
    }
}
