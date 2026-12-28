package io.fginc.legio.engine;

import io.fginc.legio.spi.BoundedInput;
import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;

/** Encoding of the engine's own records (job state, task descriptions and outcomes). */
public final class Codec {

    private Codec() {}

    @FunctionalInterface
    public interface Writer {
        void write(DataOutput out) throws IOException;
    }

    @FunctionalInterface
    public interface Reader<T> {
        T read(DataInput in) throws IOException;
    }

    public static byte[] encode(Writer writer) {
        return encode(new ByteArrayOutputStream(), writer);
    }

    /// Enforce the transport budget during encoding, before copying a potentially large result.
    public static byte[] encode(int limit, Writer writer) {
        return encode(
                new ByteArrayOutputStream() {
                    private void check(int length) {
                        if (length > limit - count)
                            throw new IllegalArgumentException("Service reply exceeds " + limit + " bytes");
                    }

                    @Override
                    public void write(int b) {
                        check(1);
                        super.write(b);
                    }

                    @Override
                    public void write(byte[] bytes, int offset, int length) {
                        check(length);
                        super.write(bytes, offset, length);
                    }
                },
                writer);
    }

    private static byte[] encode(ByteArrayOutputStream bytes, Writer writer) {
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            writer.write(out);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    public static <T> T decode(byte[] bytes, Reader<T> reader) {
        try {
            return reader.read(new BoundedInput(bytes));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /// Decodes one complete request or reply. Reject trailing data before dispatch.
    public static <T> T decodeExact(byte[] bytes, Reader<T> reader) {
        try {
            var in = new BoundedInput(bytes);
            T value = reader.read(in);
            if (in.remaining() != 0) throw new IOException("Unexpected trailing bytes");
            return value;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static void writeLongs(DataOutput out, long[] values) throws IOException {
        out.writeInt(values.length);
        for (long v : values) {
            out.writeLong(v);
        }
    }

    public static long[] readLongs(DataInput in) throws IOException {
        long[] values = new long[BoundedInput.count(in, 8)];
        for (int i = 0; i < values.length; i++) {
            values[i] = in.readLong();
        }
        return values;
    }

    public static void writeString(DataOutput out, String s) throws IOException {
        out.writeBoolean(s != null);
        if (s != null) {
            out.writeUTF(s);
        }
    }

    public static String readString(DataInput in) throws IOException {
        return in.readBoolean() ? in.readUTF() : null;
    }
}
