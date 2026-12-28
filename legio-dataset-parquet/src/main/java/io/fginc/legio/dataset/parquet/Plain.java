package io.fginc.legio.dataset.parquet;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

/**
 * Parquet's PLAIN encoding of values, used by data pages, dictionary pages and statistics:
 * little-endian numbers, booleans one bit each (least significant first), byte arrays behind a
 * 4-byte length (no length in statistics, nor for arrays of a fixed length).
 */
final class Plain {

    private Plain() {}

    /** The non-null {@code values}, one after the other. */
    static byte[] encode(Stored stored, List<Object> values) {
        ParquetType type = stored.physical();
        if (type == ParquetType.BOOLEAN) {
            byte[] bits = new byte[(values.size() + 7) / 8];
            for (int i = 0; i < values.size(); i++) {
                if ((Boolean) values.get(i)) {
                    bits[i >>> 3] |= (byte) (1 << (i & 7));
                }
            }
            return bits;
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream(values.size() * 8);
        ByteBuffer word = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
        for (Object value : values) {
            word.clear();
            switch (type) {
                case INT32 -> out.write(word.putInt((Integer) value).array(), 0, 4);
                case INT64 -> out.write(word.putLong((Long) value).array(), 0, 8);
                case FLOAT -> out.write(word.putFloat((Float) value).array(), 0, 4);
                case DOUBLE -> out.write(word.putDouble((Double) value).array(), 0, 8);
                case STRING, BINARY -> {
                    byte[] bytes = bytes(type, value);
                    if (stored.length() == 0) {
                        out.write(word.putInt(bytes.length).array(), 0, 4);
                    }
                    out.write(bytes, 0, bytes.length);
                }
                case BOOLEAN, DATE, DECIMAL -> throw notPhysical(type);
            }
        }
        return out.toByteArray();
    }

    /** {@code count} values from {@code data[from, to)}. */
    static Object[] decode(Stored stored, byte[] data, int from, int to, int count) throws IOException {
        ParquetType type = stored.physical();
        int width = stored.length() > 0 ? stored.length() : width(type);
        // Checked before the allocation: a boolean takes a bit, a number its width, a byte array its 4-byte length at
        // least.
        long room = type == ParquetType.BOOLEAN ? (long) (to - from) * 8 : (to - from) / width;
        if (count < 0 || count > room) {
            throw new ParquetFormatException(count + " " + type + " values in a page of " + (to - from) + " bytes");
        }
        Object[] values = new Object[count];
        ByteBuffer in = ByteBuffer.wrap(data, from, to - from).order(ByteOrder.LITTLE_ENDIAN);
        try {
            for (int i = 0; i < count; i++) {
                Object value = switch (type) {
                    case BOOLEAN -> ((data[from + (i >>> 3)] >>> (i & 7)) & 1) != 0;
                    case INT32 -> in.getInt();
                    case INT64 -> in.getLong();
                    case FLOAT -> in.getFloat();
                    case DOUBLE -> in.getDouble();
                    case STRING, BINARY -> {
                        int length = stored.length() > 0 ? stored.length() : in.getInt();
                        if (length < 0 || length > in.remaining()) {
                            throw new ParquetFormatException("Byte array of " + length + " bytes past the end");
                        }
                        byte[] bytes = new byte[length];
                        in.get(bytes);
                        yield type == ParquetType.STRING ? new String(bytes, StandardCharsets.UTF_8) : bytes;
                    }
                    case DATE, DECIMAL -> throw notPhysical(type);
                };
                values[i] = stored.convert(value);
            }
        } catch (java.nio.BufferUnderflowException | IndexOutOfBoundsException e) {
            throw new ParquetFormatException("Page ends before its " + count + " values", e);
        }
        return values;
    }

    /** The bytes of a value of {@code type}, its length for a byte array. */
    private static int width(ParquetType type) {
        return switch (type) {
            case BOOLEAN -> 1;
            case INT32, FLOAT, STRING, BINARY -> 4;
            case INT64, DOUBLE -> 8;
            case DATE, DECIMAL -> throw notPhysical(type);
        };
    }

    private static IllegalStateException notPhysical(ParquetType type) {
        return new IllegalStateException(type.name());
    }

    /** {@code value} as statistics hold it. */
    static byte[] stat(ParquetType type, Object value) {
        return switch (type) {
            case BOOLEAN -> new byte[] {(byte) ((Boolean) value ? 1 : 0)};
            case STRING, BINARY -> bytes(type, value);
            default -> {
                byte[] encoded = encode(Stored.as(type), List.of(value));
                yield encoded;
            }
        };
    }

    /** A usable bound, or {@code null} for malformed bytes and NaN statistics. */
    static Object fromStat(ParquetType type, byte[] bytes) {
        if (bytes == null) {
            return null;
        }
        ByteBuffer in = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        Object bound = switch (type) {
            case BOOLEAN -> bytes.length == 1 ? bytes[0] != 0 : null;
            case INT32 -> bytes.length == 4 ? in.getInt() : null;
            case INT64 -> bytes.length == 8 ? in.getLong() : null;
            case FLOAT -> bytes.length == 4 ? in.getFloat() : null;
            case DOUBLE -> bytes.length == 8 ? in.getDouble() : null;
            case STRING -> text(bytes);
            case BINARY -> bytes;
            case DATE, DECIMAL -> throw notPhysical(type);
        };
        // A NaN bound says nothing about the finite values in the group.
        if (bound instanceof Float f && f.isNaN() || bound instanceof Double d && d.isNaN()) {
            return null;
        }
        return bound;
    }

    /**
     * {@code bytes} as text, {@code null} when they are not UTF-8: a bound cut inside a character, whose replacement
     * would sort elsewhere.
     */
    private static String text(byte[] bytes) {
        try {
            return StandardCharsets.UTF_8
                    .newDecoder()
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    /** The order of two values of {@code type}, as Parquet orders statistics. */
    static int compare(ParquetType type, Object a, Object b) {
        return switch (type) {
            case BOOLEAN -> Boolean.compare((Boolean) a, (Boolean) b);
            case INT32 -> Integer.compare((Integer) a, (Integer) b);
            case INT64 -> Long.compare((Long) a, (Long) b);
            case FLOAT -> Float.compare((Float) a, (Float) b);
            case DOUBLE -> Double.compare((Double) a, (Double) b);
            case STRING, BINARY -> Arrays.compareUnsigned(bytes(type, a), bytes(type, b));
            case DATE, DECIMAL -> throw notPhysical(type);
        };
    }

    static byte[] bytes(ParquetType type, Object value) {
        return type == ParquetType.STRING ? ((String) value).getBytes(StandardCharsets.UTF_8) : (byte[]) value;
    }
}
