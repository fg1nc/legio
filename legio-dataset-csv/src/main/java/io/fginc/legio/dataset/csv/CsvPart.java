package io.fginc.legio.dataset.csv;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/// Cuts a file into parts made of whole lines. A part is given by two offsets chosen without reading the file: it
/// holds the lines that start from the first one, included, to the second, excluded. The parts of consecutive
/// offsets therefore hold each line once.
final class CsvPart {
    /// The offset after the last part.
    static final long END = Long.MAX_VALUE;

    private static final int BUFFER = 1 << 16;

    private CsvPart() {}

    /// {@return where each part starts, the first being 0}
    ///
    /// The first line that is not empty is in the first part: it can be the header.
    ///
    /// @param bytes size of a part. A file that is not larger makes only one
    static List<Long> offsets(Path file, long bytes) throws IOException {
        var offsets = new ArrayList<>(List.of(0L));
        long size = Files.size(file);
        if (size <= bytes) return offsets;
        long first = 0;
        try (var in = Files.newInputStream(file)) {
            var buffer = new byte[BUFFER];
            for (int read; (read = in.read(buffer)) >= 0; first += read) {
                int i = 0;
                while (i < read && blank(buffer[i])) i++;
                first += i;
                if (i < read) break;
                first -= i;
            }
        }
        for (long offset = first + bytes; offset < size && offset > 0; offset += bytes) offsets.add(offset);
        return offsets;
    }

    /// Line ends, and the three bytes of a byte order mark.
    private static boolean blank(byte value) {
        return value == '\n' || value == '\r' || value == (byte) 0xEF || value == (byte) 0xBB || value == (byte) 0xBF;
    }

    /// Opens the lines that start in a range of offsets.
    ///
    /// @param longest most bytes to read in search of the end of a line
    /// @return a reader that refuses what is not UTF-8
    static Lines open(Path file, long from, long to, long longest) throws IOException {
        var channel = Files.newByteChannel(file);
        try {
            long start = lineStart(channel, from, longest);
            long end = lineStart(channel, to, longest);
            channel.position(start);
            var decoder = StandardCharsets.UTF_8.newDecoder();
            var reader = new InputStreamReader(new Range(channel, end - start), decoder);
            return new Lines(new BufferedReader(reader), start);
        } catch (IOException | RuntimeException failure) {
            channel.close();
            throw failure;
        }
    }

    /// @param start offset of the first line
    record Lines(BufferedReader reader, long start) {}

    /// {@return the offset of the first line that starts at this offset or after it}
    private static long lineStart(SeekableByteChannel channel, long offset, long longest) throws IOException {
        if (offset == 0) return 0;
        long size = channel.size();
        if (offset >= size) return size;
        long position = offset - 1; // a line can start just at the offset
        channel.position(position);
        var buffer = ByteBuffer.allocate(BUFFER);
        while (position - offset < longest) {
            buffer.clear();
            int read = channel.read(buffer);
            if (read < 0) return size;
            for (int i = 0; i < read; i++) if (buffer.get(i) == '\n') return position + i + 1;
            position += read;
        }
        throw new IOException("no end of line in " + longest + " bytes after byte " + offset
                + ": the file cannot be read in parts, set multiline to true");
    }

    /// {@return the number, from 1, of the line that starts at an offset}
    static long line(Path file, long start) throws IOException {
        long line = 1;
        try (var in = Files.newInputStream(file)) {
            var buffer = new byte[BUFFER];
            for (long left = start; left > 0; ) {
                int read = in.read(buffer, 0, (int) Math.min(buffer.length, left));
                if (read < 0) break;
                for (int i = 0; i < read; i++) if (buffer[i] == '\n') line++;
                left -= read;
            }
        }
        return line;
    }

    /// The next bytes of a channel, which it closes.
    private static final class Range extends InputStream {
        private final SeekableByteChannel channel;
        private long left;

        Range(SeekableByteChannel channel, long left) {
            this.channel = channel;
            this.left = left;
        }

        @Override
        public int read() throws IOException {
            var one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0] & 0xFF;
        }

        @Override
        public int read(byte[] bytes, int offset, int length) throws IOException {
            if (length == 0) return 0;
            if (left <= 0) return -1;
            int read = channel.read(ByteBuffer.wrap(bytes, offset, (int) Math.min(length, left)));
            if (read > 0) left -= read;
            return read;
        }

        @Override
        public void close() throws IOException {
            channel.close();
        }
    }
}
