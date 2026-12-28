package io.fginc.legio.persistence;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.Versioned;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Fixtures written by a member before this module existed. */
class DiskFormatTest {
    private static final HexFormat HEX = HexFormat.of();
    private static final byte[] PUT = HEX.parseHex(
            "00000034fd1f04e40100000005636166c3a900000002010201000000020304000000000000000c000000016100000000000000320000000000000009");

    @Test
    void journalAndSnapshotKeepTheirHeadersAndRecords() throws IOException {
        var log = HEX.parseHex("4c47574c0100000003000000000000002a");
        var snapshot = HEX.parseHex("4c47534e0100000003000000000000002a");
        var forget = HEX.parseHex("0000000b79bd863f02000000016d0000000105");
        var end = HEX.parseHex("0000000997412993040000000000000001");

        checkHeader(log, JournalRecords.LOG_MAGIC);
        checkHeader(snapshot, JournalRecords.SNAPSHOT_MAGIC);
        var value = new Versioned(new byte[] {3, 4}, 12, "a", new Expiry(50, 9));
        var entry = new JournalRecords.Put("café", new byte[] {1, 2}, value);
        assertEquals(ByteBuffer.wrap(PUT), JournalRecords.encode(entry));
        var decoded = assertInstanceOf(JournalRecords.Put.class, decode(PUT));
        assertEquals(entry.map(), decoded.map());
        assertArrayEquals(entry.key(), decoded.key());
        assertEquals(value.timestamp(), decoded.value().timestamp());
        assertEquals(value.writer(), decoded.value().writer());
        assertEquals(value.expiry(), decoded.value().expiry());
        assertArrayEquals(value.value(), decoded.value().value());

        var removal = new JournalRecords.Forget("m", new byte[] {5});
        assertEquals(ByteBuffer.wrap(forget), JournalRecords.encode(removal));
        var forgotten = assertInstanceOf(JournalRecords.Forget.class, decode(forget));
        assertEquals(removal.map(), forgotten.map());
        assertArrayEquals(removal.key(), forgotten.key());
        assertEquals(ByteBuffer.wrap(end), JournalRecords.encode(new JournalRecords.End(1)));
        assertEquals(new JournalRecords.End(1), decode(end));
    }

    private static void checkHeader(byte[] original, int magic) throws IOException {
        assertEquals(ByteBuffer.wrap(original), JournalRecords.fileHeader(magic, 3, 42));
        assertTrue(JournalRecords.readHeader(new DataInputStream(new ByteArrayInputStream(original)), magic, 3, 42));
    }

    private static JournalRecords.Change decode(byte[] original) throws IOException {
        var in = new DataInputStream(new ByteArrayInputStream(original));
        var record = assertInstanceOf(JournalRecords.Record.class, JournalRecords.next(in));
        assertInstanceOf(JournalRecords.Clean.class, JournalRecords.next(in));
        return record.change();
    }

    @Test
    void blocksKeepTheirHeaderPayloadAndChecksum(@TempDir Path dir) throws IOException {
        var original = HEX.parseHex("4c47424b01000000020102000000020304dd586933");
        var partition = Files.createDirectory(dir.resolve("3"));
        Files.write(partition.resolve("abc"), original);
        try (var blocks = DiskBlockStore.open(dir, Long.MAX_VALUE, true)) {
            assertArrayEquals(new byte[] {3, 4}, blocks.read(3, "abc"));
            blocks.write(3, "def", new byte[] {1, 2}, new byte[] {3, 4});
            assertArrayEquals(original, Files.readAllBytes(partition.resolve("def")));
        }
    }
}
