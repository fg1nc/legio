package io.fginc.legio.dataset.parquet;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The Thrift compact protocol, as Parquet writes its footer and page headers: just what that needs.
 *
 * <p>A field starts with a byte holding the difference from the previous field's id (high 4 bits,
 * when 1 to 15; else 0 and the id follows as a zigzag varint) and the type (low 4 bits). Integers
 * are zigzag varints, binaries a varint length and the bytes, a boolean field's value is its type
 * (1 true, 2 false), a struct ends with a 0 byte, a list starts with its size (high 4 bits, or 15
 * and a varint) and the type of its elements.
 */
final class Thrift {

    static final int TRUE = 1;
    static final int FALSE = 2;
    static final int BYTE = 3;
    static final int I16 = 4;
    static final int I32 = 5;
    static final int I64 = 6;
    static final int DOUBLE = 7;
    static final int BINARY = 8;
    static final int LIST = 9;
    static final int SET = 10;
    static final int MAP = 11;
    static final int STRUCT = 12;

    private Thrift() {}

    /** Writes one struct and what it holds; fields must come in increasing id order within a struct. */
    static final class Writer {
        private final ByteArrayOutputStream out = new ByteArrayOutputStream();
        private final Deque<Integer> outer = new ArrayDeque<>();
        private int lastId;

        byte[] bytes() {
            return out.toByteArray();
        }

        Writer i32(int id, int value) {
            field(id, I32);
            varint(zigzag(value));
            return this;
        }

        Writer i64(int id, long value) {
            field(id, I64);
            varint(zigzag(value));
            return this;
        }

        Writer bool(int id, boolean value) {
            field(id, value ? TRUE : FALSE);
            return this;
        }

        Writer binary(int id, byte[] value) {
            field(id, BINARY);
            varint(value.length);
            out.writeBytes(value);
            return this;
        }

        Writer string(int id, String value) {
            return binary(id, value.getBytes(StandardCharsets.UTF_8));
        }

        /** Starts a struct field: its fields follow, then {@link #end()}. */
        Writer struct(int id) {
            field(id, STRUCT);
            return enter();
        }

        /** Starts a list field of {@code size} elements of type {@code type}. */
        Writer list(int id, int type, int size) {
            field(id, LIST);
            if (size < 15) {
                out.write(size << 4 | type);
            } else {
                out.write(0xF0 | type);
                varint(size);
            }
            return this;
        }

        /** An i32 element of a list. */
        Writer i32(int value) {
            varint(zigzag(value));
            return this;
        }

        /** A string element of a list. */
        Writer string(String value) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            varint(bytes.length);
            out.writeBytes(bytes);
            return this;
        }

        /** Starts a struct element of a list: its fields follow, then {@link #end()}. */
        Writer element() {
            return enter();
        }

        /** Ends the struct being written (the outermost one too). */
        Writer end() {
            out.write(0);
            lastId = outer.isEmpty() ? 0 : outer.pop();
            return this;
        }

        private Writer enter() {
            outer.push(lastId);
            lastId = 0;
            return this;
        }

        private void field(int id, int type) {
            int delta = id - lastId;
            if (delta > 0 && delta <= 15) {
                out.write(delta << 4 | type);
            } else {
                out.write(type);
                varint(zigzag(id));
            }
            lastId = id;
        }

        private void varint(long value) {
            while ((value & ~0x7FL) != 0) {
                out.write((int) (value & 0x7F) | 0x80);
                value >>>= 7;
            }
            out.write((int) value);
        }

        private static long zigzag(long n) {
            return (n << 1) ^ (n >> 63);
        }
    }

    /**
     * Reads structs into maps from field id to value: integers as {@link Long}, booleans,
     * {@link Double}, binaries as {@code byte[]}, lists as {@link List}, structs as maps.
     *
     * <p>The bytes may come from a hostile file: structs and collections nest at most
     * {@value #MAX_DEPTH} deep, and a length or a size is checked against the bytes left before
     * anything is allocated. Malformed data fails with a {@link ParquetFormatException}.
     */
    static final class Reader {

        /** How deep structs and collections nest at most; a Parquet footer needs less than 10. */
        static final int MAX_DEPTH = 64;

        private final byte[] bytes;
        private int position;
        private int depth;
        private boolean ranOut;

        Reader(byte[] bytes, int position) {
            this.bytes = bytes;
            this.position = position;
        }

        /** Where the next byte is read. */
        int position() {
            return position;
        }

        /**
         * Whether reading failed for lack of bytes: the struct, or a length it declares, goes past
         * the end. More bytes may then make it readable.
         */
        boolean ranOut() {
            return ranOut;
        }

        /** The struct starting here. */
        Map<Integer, Object> struct() throws IOException {
            enter();
            Map<Integer, Object> fields = new HashMap<>();
            int lastId = 0;
            while (true) {
                int header = u8();
                if (header == 0) {
                    depth--;
                    return fields;
                }
                int type = header & 0x0F;
                int delta = header >>> 4;
                int id = delta == 0 ? (int) unzigzag(varint()) : lastId + delta;
                lastId = id;
                fields.put(id, value(type));
            }
        }

        private Object value(int type) throws IOException {
            return switch (type) {
                case TRUE -> Boolean.TRUE;
                case FALSE -> Boolean.FALSE;
                case BYTE -> (long) (byte) u8();
                case I16, I32, I64 -> unzigzag(varint());
                case DOUBLE -> {
                    long bits = 0;
                    for (int i = 0; i < 8; i++) {
                        bits |= (long) u8() << (8 * i);
                    }
                    yield Double.longBitsToDouble(bits);
                }
                case BINARY -> {
                    int length = length(varint(), 1, "binary");
                    byte[] value = java.util.Arrays.copyOfRange(bytes, position, position + length);
                    position += length;
                    yield value;
                }
                case LIST, SET -> {
                    int header = u8();
                    long declared = header >>> 4;
                    if (declared == 15) {
                        declared = varint();
                    }
                    int elements = header & 0x0F;
                    // Every element takes a byte at least: a boolean of a collection is a byte.
                    int size = length(declared, 1, "list");
                    enter();
                    List<Object> list = new ArrayList<>(size);
                    for (int i = 0; i < size; i++) {
                        list.add(element(elements));
                    }
                    depth--;
                    yield list;
                }
                case MAP -> {
                    int size = length(varint(), 2, "map");
                    Map<Object, Object> map = new HashMap<>();
                    if (size > 0) {
                        int types = u8();
                        enter();
                        for (int i = 0; i < size; i++) {
                            Object key = element(types >>> 4);
                            map.put(key, element(types & 0x0F));
                        }
                        depth--;
                    }
                    yield map;
                }
                case STRUCT -> struct();
                default -> throw new ParquetFormatException("Unknown Thrift type " + type);
            };
        }

        /** An element of a list, a set or a map: as a field's value, but a boolean takes a byte. */
        private Object element(int type) throws IOException {
            return type == TRUE || type == FALSE ? u8() == TRUE : value(type);
        }

        /** {@code declared} items of {@code bytesEach} bytes at least, when that many bytes are left. */
        private int length(long declared, int bytesEach, String what) throws IOException {
            if (declared < 0 || declared > (long) (bytes.length - position) / bytesEach) {
                ranOut = declared > 0;
                throw new ParquetFormatException(
                        "Thrift " + what + " of " + declared + " items past the end of " + bytes.length + " bytes");
            }
            return (int) declared;
        }

        private void enter() throws IOException {
            if (++depth > MAX_DEPTH) {
                throw new ParquetFormatException("Thrift structs nested more than " + MAX_DEPTH + " deep");
            }
        }

        private int u8() throws IOException {
            if (position >= bytes.length) {
                ranOut = true;
                throw new ParquetFormatException("Thrift data cut short");
            }
            return bytes[position++] & 0xFF;
        }

        private long varint() throws IOException {
            long value = 0;
            for (int shift = 0; shift < 64; shift += 7) {
                int b = u8();
                value |= (long) (b & 0x7F) << shift;
                if ((b & 0x80) == 0) {
                    return value;
                }
            }
            throw new ParquetFormatException("Thrift varint too long");
        }

        private static long unzigzag(long n) {
            return (n >>> 1) ^ -(n & 1);
        }
    }

    // --- reading fields of a struct -----------------------------------------------------------

    /** Integer field {@code id} of {@code struct}. @throws IOException when absent */
    static long required(Map<Integer, Object> struct, int id) throws IOException {
        Object value = struct.get(id);
        if (!(value instanceof Long n)) {
            throw new ParquetFormatException("Missing Thrift field " + id);
        }
        return n;
    }

    /**
     * Integer field {@code id} holding a size, a count or an offset: from 0 to {@code max}.
     *
     * @throws IOException when absent or out of range
     */
    static long required(Map<Integer, Object> struct, int id, long max) throws IOException {
        long value = required(struct, id);
        if (value < 0 || value > max) {
            throw new ParquetFormatException("Thrift field " + id + " of " + value + ", out of 0.." + max);
        }
        return value;
    }

    /** As {@link #required(Map, int, long)}, at most {@link Integer#MAX_VALUE}. */
    static int size(Map<Integer, Object> struct, int id) throws IOException {
        return (int) required(struct, id, Integer.MAX_VALUE);
    }

    /** Integer field {@code id}, {@code absent} when not there. */
    static long optional(Map<Integer, Object> struct, int id, long absent) {
        return struct.get(id) instanceof Long n ? n : absent;
    }

    /** Struct field {@code id}, {@code null} when not there. */
    @SuppressWarnings("unchecked")
    static Map<Integer, Object> struct(Map<Integer, Object> struct, int id) {
        return struct.get(id) instanceof Map<?, ?> m ? (Map<Integer, Object>) m : null;
    }

    /** List field {@code id}, empty when not there. */
    @SuppressWarnings("unchecked")
    static List<Object> list(Map<Integer, Object> struct, int id) {
        return struct.get(id) instanceof List<?> l ? (List<Object>) l : List.of();
    }

    /** Binary field {@code id}, {@code null} when not there. */
    static byte[] binary(Map<Integer, Object> struct, int id) {
        return struct.get(id) instanceof byte[] b ? b : null;
    }

    /** String field {@code id}, {@code null} when not there. */
    static String string(Map<Integer, Object> struct, int id) {
        byte[] b = binary(struct, id);
        return b == null ? null : new String(b, StandardCharsets.UTF_8);
    }
}
