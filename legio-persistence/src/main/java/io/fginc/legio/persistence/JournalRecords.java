package io.fginc.legio.persistence;

import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.Versioned;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32C;

/**
 * The records of the map journal and of the partition snapshots, and the header of their files.
 *
 * <p>File: {@code magic (4) | format version (1) | partition (int) | generation (long)}, then
 * records. Record: {@code body length (int) | CRC-32C of the body (int) | body}; body: {@code type
 * (byte) | fields}. A reader stops at the first record it cannot trust: cut short (a torn write)
 * or failing its CRC (damaged); it never returns bytes it has not checked.
 */
final class JournalRecords {

    static final int LOG_MAGIC = 0x4C47574C; // "LGWL"
    static final int SNAPSHOT_MAGIC = 0x4C47534E; // "LGSN"
    static final byte FORMAT = 1;
    static final int FILE_HEADER = 4 + 1 + 4 + 8;
    private static final int RECORD_HEADER = 4 + 4;
    /** Largest body a reader accepts: a damaged length must not allocate gigabytes. */
    static final int MAX_BODY = 1 << 30;

    static final byte PUT = 1;
    static final byte FORGET = 2;
    static final byte DROP_MAP = 3;
    /** Last record of a snapshot: the number of entries before it. */
    static final byte END = 4;

    private JournalRecords() {}

    /** A change of a partition, as logged and replayed. */
    sealed interface Change permits Put, Forget, DropMap, End {}

    /** The entry is now {@code value} (a removal marker when {@code value.removed()}). */
    record Put(String map, byte[] key, Versioned value) implements Change {}

    /** The entry is gone, without a removal marker. */
    record Forget(String map, byte[] key) implements Change {}

    /** Every entry of the map in the partition is gone. */
    record DropMap(String map) implements Change {}

    /** End of a snapshot holding {@code count} entries. */
    record End(long count) implements Change {}

    static ByteBuffer fileHeader(int magic, int partition, long generation) {
        return ByteBuffer.allocate(FILE_HEADER)
                .putInt(magic)
                .put(FORMAT)
                .putInt(partition)
                .putLong(generation)
                .flip();
    }

    /** Reads and checks a file header; {@code false} when the file is too short or not the one expected. */
    static boolean readHeader(DataInputStream in, int magic, int partition, long generation) throws IOException {
        byte[] header = new byte[FILE_HEADER];
        if (!readFully(in, header)) {
            return false;
        }
        ByteBuffer b = ByteBuffer.wrap(header);
        return b.getInt() == magic && b.get() == FORMAT && b.getInt() == partition && b.getLong() == generation;
    }

    static ByteBuffer encode(Change change) {
        byte[] body = body(change);
        CRC32C crc = new CRC32C();
        crc.update(body);
        return ByteBuffer.allocate(RECORD_HEADER + body.length)
                .putInt(body.length)
                .putInt((int) crc.getValue())
                .put(body)
                .flip();
    }

    private static byte[] body(Change change) {
        return switch (change) {
            case Put put -> {
                byte[] map = put.map().getBytes(StandardCharsets.UTF_8);
                byte[] writer = put.value().writer().getBytes(StandardCharsets.UTF_8);
                byte[] value = put.value().value();
                ByteBuffer b = ByteBuffer.allocate(1
                        + 4
                        + map.length
                        + 4
                        + put.key().length
                        + 1
                        + (value == null ? 0 : 4 + value.length)
                        + 8
                        + 4
                        + writer.length
                        + 8
                        + 8);
                b.put(PUT);
                putBytes(b, map);
                putBytes(b, put.key());
                b.put((byte) (value == null ? 0 : 1));
                if (value != null) {
                    putBytes(b, value);
                }
                b.putLong(put.value().timestamp());
                putBytes(b, writer);
                b.putLong(put.value().expiry().expiresAtMillis());
                b.putLong(put.value().expiry().maxIdleMillis());
                yield b.array();
            }
            case Forget forget -> {
                byte[] map = forget.map().getBytes(StandardCharsets.UTF_8);
                ByteBuffer b = ByteBuffer.allocate(1 + 4 + map.length + 4 + forget.key().length);
                b.put(FORGET);
                putBytes(b, map);
                putBytes(b, forget.key());
                yield b.array();
            }
            case DropMap drop -> {
                byte[] map = drop.map().getBytes(StandardCharsets.UTF_8);
                ByteBuffer b = ByteBuffer.allocate(1 + 4 + map.length);
                b.put(DROP_MAP);
                putBytes(b, map);
                yield b.array();
            }
            case End end ->
                ByteBuffer.allocate(1 + 8).put(END).putLong(end.count()).array();
        };
    }

    private static void putBytes(ByteBuffer b, byte[] bytes) {
        b.putInt(bytes.length).put(bytes);
    }

    /** What reading the next record gave. */
    sealed interface Read permits Record, Clean, Torn, Damaged {}

    /** A checked record of {@code bytes} bytes (header included). */
    record Record(Change change, int bytes) implements Read {}

    /** The file ends exactly after the previous record. */
    record Clean() implements Read {}

    /** The file ends inside a record: a write the crash cut short. */
    record Torn() implements Read {}

    /** A record that fails its checks: bad length, CRC or content. */
    record Damaged(String reason) implements Read {}

    static Read next(DataInputStream in) throws IOException {
        byte[] header = new byte[RECORD_HEADER];
        int got = in.readNBytes(header, 0, RECORD_HEADER);
        if (got == 0) {
            return new Clean();
        }
        if (got < RECORD_HEADER) {
            return new Torn();
        }
        ByteBuffer h = ByteBuffer.wrap(header);
        int length = h.getInt();
        int expected = h.getInt();
        if (length <= 0 || length > MAX_BODY) {
            return new Damaged("bad record length " + length);
        }
        byte[] body = in.readNBytes(length);
        if (body.length < length) {
            return new Torn();
        }
        CRC32C crc = new CRC32C();
        crc.update(body);
        if ((int) crc.getValue() != expected) {
            return new Damaged("checksum mismatch");
        }
        try {
            return new Record(decode(body), RECORD_HEADER + length);
        } catch (RuntimeException | EOFException e) {
            return new Damaged("unreadable record: " + e);
        }
    }

    private static Change decode(byte[] body) throws EOFException {
        ByteBuffer b = ByteBuffer.wrap(body);
        try {
            byte type = b.get();
            Change change = switch (type) {
                case PUT -> {
                    String map = new String(bytes(b), StandardCharsets.UTF_8);
                    byte[] key = bytes(b);
                    byte[] value = b.get() == 0 ? null : bytes(b);
                    long timestamp = b.getLong();
                    String writer = new String(bytes(b), StandardCharsets.UTF_8);
                    Expiry expiry = new Expiry(b.getLong(), b.getLong());
                    yield new Put(map, key, new Versioned(value, timestamp, writer, expiry));
                }
                case FORGET -> new Forget(new String(bytes(b), StandardCharsets.UTF_8), bytes(b));
                case DROP_MAP -> new DropMap(new String(bytes(b), StandardCharsets.UTF_8));
                case END -> new End(b.getLong());
                default -> throw new IllegalArgumentException("unknown record type " + type);
            };
            if (b.hasRemaining()) {
                throw new IllegalArgumentException(b.remaining() + " byte(s) after the record");
            }
            return change;
        } catch (java.nio.BufferUnderflowException e) {
            throw new EOFException("record ends early");
        }
    }

    private static byte[] bytes(ByteBuffer b) {
        int length = b.getInt();
        if (length < 0 || length > b.remaining()) {
            throw new IllegalArgumentException("bad length " + length);
        }
        byte[] bytes = new byte[length];
        b.get(bytes);
        return bytes;
    }

    private static boolean readFully(InputStream in, byte[] bytes) throws IOException {
        return in.readNBytes(bytes, 0, bytes.length) == bytes.length;
    }
}
