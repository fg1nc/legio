package io.fginc.legio.dataset.parquet;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

/**
 * Parquet's RLE / bit-packing hybrid, for definition levels and dictionary indexes: runs, each
 * behind a varint header. An even header is a repeat: {@code header >> 1} times one value, stored in
 * {@code ceil(width / 8)} little-endian bytes. An odd header is bit-packed: {@code header >> 1}
 * groups of 8 values, {@code width} bits each, least significant bit first.
 */
final class Rle {

    private Rle() {}

    /** The bits needed for values up to {@code max}, at least 1. */
    static int width(int max) {
        return Math.max(1, 32 - Integer.numberOfLeadingZeros(max));
    }

    /** {@code values} encoded with {@code width} bits each: repeats of 8 or more as runs, the rest packed. */
    static byte[] encode(int[] values, int count, int width) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int[] packed = new int[count + 8];
        int pending = 0;
        int i = 0;
        while (i < count) {
            int run = 1;
            while (i + run < count && values[i + run] == values[i]) {
                run++;
            }
            if (run >= 8 + (8 - pending % 8) % 8) {
                // Fill the last packed group from the run, then write the rest of it as a repeat.
                while (pending % 8 != 0) {
                    packed[pending++] = values[i++];
                    run--;
                }
                pack(out, packed, pending, width);
                pending = 0;
                varint(out, (long) run << 1);
                int value = values[i];
                for (int b = 0; b < (width + 7) / 8; b++) {
                    out.write(value >>> (8 * b));
                }
                i += run;
            } else {
                for (int k = 0; k < run; k++) {
                    packed[pending++] = values[i++];
                }
            }
        }
        pack(out, packed, pending, width);
        return out.toByteArray();
    }

    private static void pack(ByteArrayOutputStream out, int[] values, int count, int width) {
        if (count == 0) {
            return;
        }
        int groups = (count + 7) / 8;
        varint(out, (long) groups << 1 | 1);
        byte[] bytes = new byte[groups * width];
        for (int v = 0; v < groups * 8; v++) {
            long value = v < count ? values[v] & 0xFFFFFFFFL : 0;
            long bit = (long) v * width;
            for (int b = 0; b < width; b++, bit++) {
                if ((value >>> b & 1) != 0) {
                    bytes[(int) (bit >>> 3)] |= (byte) (1 << (bit & 7));
                }
            }
        }
        out.write(bytes, 0, bytes.length);
    }

    private static void varint(ByteArrayOutputStream out, long value) {
        while ((value & ~0x7FL) != 0) {
            out.write((int) (value & 0x7F) | 0x80);
            value >>>= 7;
        }
        out.write((int) value);
    }

    /**
     * Reads {@code count} values of {@code width} bits from {@code bytes[from, to)} into {@code into}.
     *
     * @throws IOException when the data ends first
     */
    static void decode(byte[] bytes, int from, int to, int width, int count, int[] into) throws IOException {
        int position = from;
        int n = 0;
        while (n < count) {
            if (position >= to) {
                throw new IOException("RLE data ends after " + n + " of " + count + " values");
            }
            long header = 0;
            for (int shift = 0; ; shift += 7) {
                if (position >= to || shift > 35) {
                    throw new IOException("Bad RLE header");
                }
                int b = bytes[position++] & 0xFF;
                header |= (long) (b & 0x7F) << shift;
                if ((b & 0x80) == 0) {
                    break;
                }
            }
            if ((header & 1) == 0) {
                long run = header >>> 1;
                int value = 0;
                for (int b = 0; b < (width + 7) / 8; b++) {
                    if (position >= to) {
                        throw new IOException("RLE value cut short");
                    }
                    value |= (bytes[position++] & 0xFF) << (8 * b);
                }
                for (long k = 0; k < run && n < count; k++) {
                    into[n++] = value;
                }
            } else {
                long values = (header >>> 1) * 8;
                long start = (long) position * 8;
                long end = start + values * width;
                if (end > (long) to * 8) {
                    // A writer may stop the last group's bytes short: read what is there.
                    end = (long) to * 8;
                }
                for (long bit = start; bit + width <= end && n < count; bit += width) {
                    int value = 0;
                    for (int b = 0; b < width; b++) {
                        long at = bit + b;
                        value |= ((bytes[(int) (at >>> 3)] >>> (at & 7)) & 1) << b;
                    }
                    into[n++] = value;
                }
                position = (int) Math.min(to, (start + values * width + 7) / 8);
            }
        }
    }
}
