package io.fginc.legio.dataset.parquet;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

/**
 * The Snappy block format, as Parquet stores a page: the uncompressed length as a varint, then
 * elements. An element is a literal (tag {@code 00}: its length, then its bytes) or a copy of
 * earlier output (tags {@code 01}, {@code 10}, {@code 11}: a length and a 1-, 2- or 4-byte offset
 * back). The compressor finds repeats of 4 bytes or more with a hash table, block by block of 64 KiB,
 * and writes only literals and 2-byte-offset copies: valid Snappy that any reader reads.
 */
final class Snappy {

    private static final int BLOCK = 1 << 16;
    private static final int HASH_BITS = 14;

    private Snappy() {}

    static byte[] compress(byte[] in) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(in.length / 2 + 16);
        varint(out, in.length);
        int[] table = new int[1 << HASH_BITS];
        for (int start = 0; start < in.length; start += BLOCK) {
            int end = Math.min(in.length, start + BLOCK);
            java.util.Arrays.fill(table, -1);
            int literal = start;
            int i = start;
            while (i + 4 <= end) {
                int word = int32(in, i);
                int slot = (word * 0x1E35A7BD) >>> (32 - HASH_BITS);
                int candidate = table[slot];
                table[slot] = i;
                if (candidate >= start && int32(in, candidate) == word) {
                    literal(out, in, literal, i);
                    int length = 4;
                    while (i + length < end && in[candidate + length] == in[i + length]) {
                        length++;
                    }
                    copy(out, i - candidate, length);
                    i += length;
                    literal = i;
                } else {
                    i++;
                }
            }
            literal(out, in, literal, end);
        }
        return out.toByteArray();
    }

    /**
     * The bytes {@code in} holds, at most {@code max}. The declared length is checked before it is
     * allocated: against {@code max}, and against what {@code in} can give (a copy element of 3 bytes
     * gives at most 64), so that a forged length fails instead of exhausting the heap.
     *
     * @throws ParquetFormatException when {@code in} is malformed, truncated, or declares too much
     */
    static byte[] decompress(byte[] in, int max) throws IOException {
        int[] position = {0};
        long declared = readVarint(in, position);
        long possible = (long) (in.length - position[0]) * 64 / 3;
        if (declared > max || declared > possible) {
            throw new ParquetFormatException(
                    "Snappy length " + declared + ", for " + in.length + " compressed bytes and at most " + max);
        }
        byte[] out = new byte[(int) declared];
        int o = 0;
        int i = position[0];
        while (i < in.length) {
            int tag = in[i++] & 0xFF;
            int length;
            int offset;
            switch (tag & 3) {
                case 0 -> {
                    int n = tag >>> 2;
                    if (n < 60) {
                        length = n + 1;
                    } else {
                        int bytes = n - 59;
                        need(in, i, bytes);
                        long l = 0;
                        for (int k = 0; k < bytes; k++) {
                            l |= (long) (in[i++] & 0xFF) << (8 * k);
                        }
                        if (l + 1 > Integer.MAX_VALUE) {
                            throw new ParquetFormatException("Snappy literal past the end");
                        }
                        length = (int) l + 1;
                    }
                    if (length > in.length - i || length > out.length - o) {
                        throw new ParquetFormatException("Snappy literal past the end");
                    }
                    System.arraycopy(in, i, out, o, length);
                    i += length;
                    o += length;
                    continue;
                }
                case 1 -> {
                    need(in, i, 1);
                    length = ((tag >>> 2) & 7) + 4;
                    offset = (tag >>> 5) << 8 | (in[i++] & 0xFF);
                }
                case 2 -> {
                    need(in, i, 2);
                    length = (tag >>> 2) + 1;
                    offset = (in[i] & 0xFF) | (in[i + 1] & 0xFF) << 8;
                    i += 2;
                }
                default -> {
                    need(in, i, 4);
                    length = (tag >>> 2) + 1;
                    offset = int32(in, i);
                    i += 4;
                }
            }
            if (offset <= 0 || offset > o || length > out.length - o) {
                throw new ParquetFormatException("Snappy copy out of bounds");
            }
            for (int k = 0; k < length; k++) {
                out[o] = out[o - offset];
                o++;
            }
        }
        if (o != out.length) {
            throw new ParquetFormatException("Snappy data of " + o + " bytes, " + out.length + " declared");
        }
        return out;
    }

    private static void need(byte[] in, int at, int bytes) throws IOException {
        if (bytes > in.length - at) {
            throw new ParquetFormatException("Snappy data cut short");
        }
    }

    private static void literal(ByteArrayOutputStream out, byte[] in, int from, int to) {
        int n = to - from;
        if (n == 0) {
            return;
        }
        int m = n - 1;
        if (m < 60) {
            out.write(m << 2);
        } else {
            int bytes = m < 1 << 8 ? 1 : m < 1 << 16 ? 2 : m < 1 << 24 ? 3 : 4;
            out.write((59 + bytes) << 2);
            for (int k = 0; k < bytes; k++) {
                out.write(m >>> (8 * k));
            }
        }
        out.write(in, from, n);
    }

    /** Copies of at most 64 bytes, at least 4: a 2-byte offset each. */
    private static void copy(ByteArrayOutputStream out, int offset, int length) {
        while (length > 0) {
            int n = length > 64 ? (length - 64 < 4 ? 60 : 64) : length;
            out.write((n - 1) << 2 | 2);
            out.write(offset);
            out.write(offset >>> 8);
            length -= n;
        }
    }

    private static int int32(byte[] b, int i) {
        return (b[i] & 0xFF) | (b[i + 1] & 0xFF) << 8 | (b[i + 2] & 0xFF) << 16 | (b[i + 3] & 0xFF) << 24;
    }

    private static void varint(ByteArrayOutputStream out, int value) {
        while ((value & ~0x7F) != 0) {
            out.write(value & 0x7F | 0x80);
            value >>>= 7;
        }
        out.write(value);
    }

    private static long readVarint(byte[] in, int[] position) throws IOException {
        long value = 0;
        for (int shift = 0; shift < 35; shift += 7) {
            if (position[0] >= in.length) {
                throw new ParquetFormatException("Snappy length cut short");
            }
            int b = in[position[0]++] & 0xFF;
            value |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return value;
            }
        }
        throw new ParquetFormatException("Snappy length too long");
    }
}
