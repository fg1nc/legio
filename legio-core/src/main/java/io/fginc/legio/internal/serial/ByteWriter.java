package io.fginc.legio.internal.serial;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.ValueWriter;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/** Growable byte buffer behind {@link ValueWriter}; nested values go back to the serializer. */
final class ByteWriter implements ValueWriter {

    private final DefaultSerializer serializer;
    private byte[] buffer = new byte[64];
    private int position;
    private int depth;

    ByteWriter(DefaultSerializer serializer) {
        this.serializer = serializer;
    }

    @Override
    public void writeBoolean(boolean value) {
        writeByte(value ? 1 : 0);
    }

    @Override
    public void writeInt(int value) {
        writeVarInt((value << 1) ^ (value >> 31));
    }

    @Override
    public void writeLong(long value) {
        writeVarLong((value << 1) ^ (value >> 63));
    }

    @Override
    public void writeFloat(float value) {
        writeFixedInt(Float.floatToIntBits(value));
    }

    @Override
    public void writeDouble(double value) {
        writeFixedLong(Double.doubleToLongBits(value));
    }

    @Override
    public void writeString(String value) {
        writeBytes(value.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void writeBytes(byte[] value) {
        writeVarInt(value.length);
        writeRaw(value);
    }

    @Override
    public void writeValue(Object value) {
        if (++depth > DefaultSerializer.MAX_DEPTH) {
            throw new LegioException("Cannot serialize a value nested more than " + DefaultSerializer.MAX_DEPTH
                    + " levels deep: it could not be read back");
        }
        try {
            serializer.write(value, this);
        } finally {
            depth--;
        }
    }

    void writeByte(int value) {
        ensure(1);
        buffer[position++] = (byte) value;
    }

    /** Unsigned variable-length int: 7 bits per byte, high bit set on all bytes but the last. */
    void writeVarInt(int value) {
        ensure(5);
        while ((value & ~0x7F) != 0) {
            buffer[position++] = (byte) ((value & 0x7F) | 0x80);
            value >>>= 7;
        }
        buffer[position++] = (byte) value;
    }

    void writeVarLong(long value) {
        ensure(10);
        while ((value & ~0x7FL) != 0) {
            buffer[position++] = (byte) ((value & 0x7F) | 0x80);
            value >>>= 7;
        }
        buffer[position++] = (byte) value;
    }

    void writeFixedLong(long value) {
        writeFixedInt((int) (value >>> 32));
        writeFixedInt((int) value);
    }

    void writeRaw(byte[] bytes) {
        ensure(bytes.length);
        System.arraycopy(bytes, 0, buffer, position, bytes.length);
        position += bytes.length;
    }

    /** Writes {@code value} preceded by its length in bytes, so a reader can skip it unread. */
    void writeSkippableValue(Object value) {
        int start = position;
        writeValue(value);
        int length = position - start;
        int prefix = varIntSize(length);
        ensure(prefix);
        System.arraycopy(buffer, start, buffer, start + prefix, length);
        int end = position + prefix;
        position = start;
        writeVarInt(length);
        position = end;
    }

    byte[] toByteArray() {
        return Arrays.copyOf(buffer, position);
    }

    private void writeFixedInt(int value) {
        ensure(4);
        buffer[position++] = (byte) (value >>> 24);
        buffer[position++] = (byte) (value >>> 16);
        buffer[position++] = (byte) (value >>> 8);
        buffer[position++] = (byte) value;
    }

    private void ensure(int extra) {
        if (position + extra > buffer.length) {
            buffer = Arrays.copyOf(buffer, Math.max(buffer.length * 2, position + extra));
        }
    }

    private static int varIntSize(int value) {
        int size = 1;
        while ((value & ~0x7F) != 0) {
            value >>>= 7;
            size++;
        }
        return size;
    }
}
