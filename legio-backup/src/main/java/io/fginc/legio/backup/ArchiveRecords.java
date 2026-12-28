package io.fginc.legio.backup;

import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

/// LGBK v1. The archive retains the original snapshot encoding independently of
/// changes to the live journal. Only entries and a final count are legal here.
final class ArchiveRecords {
    private static final byte VERSION = 1;
    private static final byte ENTRY = 1;
    private static final byte END = 4;
    private static final int MAX_BODY = 1 << 30;
    private static final int FRAME = Integer.BYTES * 2;

    private ArchiveRecords() {}

    static ByteBuffer header(int partition, long createdAt) {
        return ByteBuffer.allocate(17)
                .putInt(BackupFiles.BACKUP_MAGIC)
                .put(VERSION)
                .putInt(partition)
                .putLong(createdAt)
                .flip();
    }

    static ByteBuffer entry(StoredEntry entry) throws IOException {
        Versioned version = entry.value();
        byte[] map = entry.map().getBytes(StandardCharsets.UTF_8);
        byte[] writer = version.writer().getBytes(StandardCharsets.UTF_8);
        byte[] value = version.value();
        long length = 2L
                + 3 * Integer.BYTES
                + 3 * Long.BYTES
                + map.length
                + entry.key().length
                + writer.length
                + (value == null ? 0L : 4L + value.length);
        if (length > MAX_BODY) throw new IOException("Entry too large for a backup");
        ByteBuffer out = ByteBuffer.allocate(FRAME + (int) length).position(FRAME);
        out.put(ENTRY).putInt(map.length).put(map).putInt(entry.key().length).put(entry.key());
        if (value == null) out.put((byte) 0);
        else out.put((byte) 1).putInt(value.length).put(value);
        out.putLong(version.timestamp()).putInt(writer.length).put(writer);
        out.putLong(version.expiry().expiresAtMillis()).putLong(version.expiry().maxIdleMillis());
        return frame(out);
    }

    static ByteBuffer end(long count) {
        return frame(ByteBuffer.allocate(FRAME + 1 + Long.BYTES)
                .position(FRAME)
                .put(END)
                .putLong(count));
    }

    private static ByteBuffer frame(ByteBuffer out) {
        int length = out.position() - FRAME;
        CRC32C crc = new CRC32C();
        crc.update(out.array(), FRAME, length);
        return out.putInt(0, length).putInt(4, (int) crc.getValue()).flip();
    }

    static List<StoredEntry> read(DataInputStream in, int partition, long createdAt) throws IOException {
        if (in.readInt() != BackupFiles.BACKUP_MAGIC
                || in.readByte() != VERSION
                || in.readInt() != partition
                || in.readLong() != createdAt) {
            throw new IOException("Not partition " + partition + " of this backup");
        }
        List<StoredEntry> entries = new ArrayList<>();
        try {
            while (true) {
                int length = in.readInt();
                int expected = in.readInt();
                if (length <= 0 || length > MAX_BODY) throw new IOException("Bad record length " + length);
                byte[] bytes = in.readNBytes(length);
                if (bytes.length != length) throw new IOException("Truncated record");
                CRC32C crc = new CRC32C();
                crc.update(bytes);
                if ((int) crc.getValue() != expected) throw new IOException("Checksum mismatch");
                ByteBuffer body = ByteBuffer.wrap(bytes);
                switch (body.get()) {
                    case ENTRY -> entries.add(decode(body));
                    case END -> {
                        if (body.getLong() != entries.size()) throw new IOException("Entry count mismatch");
                        if (body.hasRemaining() || in.read() != -1) throw new IOException("Data after end record");
                        return entries;
                    }
                    default -> throw new IOException("Unexpected record type");
                }
            }
        } catch (BufferUnderflowException | IllegalArgumentException e) {
            throw new IOException("Unreadable entry", e);
        }
    }

    private static StoredEntry decode(ByteBuffer body) throws IOException {
        String map = new String(bytes(body), StandardCharsets.UTF_8);
        byte[] key = bytes(body);
        byte[] value = switch (body.get()) {
            case 0 -> null;
            case 1 -> bytes(body);
            default -> throw new IOException("Invalid value marker");
        };
        long timestamp = body.getLong();
        String writer = new String(bytes(body), StandardCharsets.UTF_8);
        Expiry expiry = new Expiry(body.getLong(), body.getLong());
        if (body.hasRemaining()) throw new IOException("Data after entry");
        return new StoredEntry(map, key, new Versioned(value, timestamp, writer, expiry));
    }

    private static byte[] bytes(ByteBuffer body) throws IOException {
        int length = body.getInt();
        if (length < 0 || length > body.remaining()) throw new IOException("Invalid field length");
        byte[] bytes = new byte[length];
        body.get(bytes);
        return bytes;
    }
}
