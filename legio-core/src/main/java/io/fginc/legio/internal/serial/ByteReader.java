package io.fginc.legio.internal.serial;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.ValueReader;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/** Reads a byte array written by {@link ByteWriter}; every read is bounds-checked. */
final class ByteReader implements ValueReader {

    private final DefaultSerializer serializer;
    private final byte[] buffer;
    private int position;
    private int depth;

    ByteReader(DefaultSerializer serializer, byte[] buffer) {
        this.serializer = serializer;
        this.buffer = buffer;
    }

    @Override
    public boolean readBoolean() {
        return switch (readByte()) {
            case 0 -> false;
            case 1 -> true;
            default -> throw new LegioException("Corrupt value: invalid boolean at byte " + (position - 1));
        };
    }

    @Override
    public int readInt() {
        int raw = readVarInt();
        return (raw >>> 1) ^ -(raw & 1);
    }

    @Override
    public long readLong() {
        long raw = readVarLong();
        return (raw >>> 1) ^ -(raw & 1);
    }

    @Override
    public float readFloat() {
        return Float.intBitsToFloat(readFixedInt());
    }

    @Override
    public double readDouble() {
        return Double.longBitsToDouble(readFixedLong());
    }

    @Override
    public String readString() {
        int length = readLength();
        String value = new String(buffer, position, length, StandardCharsets.UTF_8);
        position += length;
        return value;
    }

    @Override
    public byte[] readBytes() {
        int length = readLength();
        byte[] value = Arrays.copyOfRange(buffer, position, position + length);
        position += length;
        return value;
    }

    @Override
    public Object readValue() {
        if (++depth > DefaultSerializer.MAX_DEPTH) {
            throw new LegioException("Corrupt value: nested more than " + DefaultSerializer.MAX_DEPTH + " levels deep");
        }
        try {
            return serializer.read(this);
        } finally {
            depth--;
        }
    }

    @Override
    public <T> T readValue(Class<T> type) {
        Object value = readValue();
        if (value != null && !type.isInstance(value)) {
            throw new LegioException("Expected a " + type.getName() + " but read a "
                    + value.getClass().getName());
        }
        return type.cast(value);
    }

    byte readByte() {
        require(1);
        return buffer[position++];
    }

    int readVarInt() {
        int value = 0;
        for (int shift = 0; shift < 35; shift += 7) {
            byte b = readByte();
            value |= (b & 0x7F) << shift;
            if (b >= 0) {
                return value;
            }
        }
        throw new LegioException("Corrupt value: variable-length int too long at byte " + position);
    }

    long readVarLong() {
        long value = 0;
        for (int shift = 0; shift < 70; shift += 7) {
            byte b = readByte();
            value |= (long) (b & 0x7F) << shift;
            if (b >= 0) {
                return value;
            }
        }
        throw new LegioException("Corrupt value: variable-length long too long at byte " + position);
    }

    long readFixedLong() {
        return ((long) readFixedInt() << 32) | (readFixedInt() & 0xFFFFFFFFL);
    }

    /** A length written by {@link ByteWriter#writeVarInt}, checked against the bytes left. */
    int readLength() {
        int length = readVarInt();
        if (length < 0) {
            throw new LegioException("Corrupt value: negative length at byte " + position);
        }
        require(length);
        return length;
    }

    int position() {
        return position;
    }

    void skipTo(int newPosition) {
        position = newPosition;
    }

    boolean atEnd() {
        return position == buffer.length;
    }

    private int readFixedInt() {
        require(4);
        int value = ((buffer[position] & 0xFF) << 24)
                | ((buffer[position + 1] & 0xFF) << 16)
                | ((buffer[position + 2] & 0xFF) << 8)
                | (buffer[position + 3] & 0xFF);
        position += 4;
        return value;
    }

    private void require(int count) {
        if (count > buffer.length - position) {
            throw new LegioException(
                    "Corrupt value: " + count + " more bytes expected at byte " + position + " of " + buffer.length);
        }
    }
}
