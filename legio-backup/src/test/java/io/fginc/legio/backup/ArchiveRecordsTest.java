package io.fginc.legio.backup;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ArchiveRecordsTest {
    @Test
    void readsAndWritesTheOriginalPartitionFormat(@TempDir Path dir) throws IOException {
        // Generated with the original JournalRecords encoder.
        byte[] original = HexFormat.of()
                .parseHex("4c47424b0100000003000000000000002a"
                        + "00000034fd1f04e40100000005636166c3a900000002010201000000020304000000000000000c000000016100000000000000320000000000000009"
                        + "000000290296d2c601000000016d000000010500000000000000000d000000016200000000000000000000000000000000"
                        + "000000098411da67040000000000000002");
        var file = dir.resolve("partition-3");
        Files.write(file, original);
        var entries = BackupFiles.readPartition(dir, 3, 42);
        assertEquals(2, entries.size());
        assertEquals("café", entries.getFirst().map());
        assertArrayEquals(new byte[] {1, 2}, entries.getFirst().key());
        assertArrayEquals(new byte[] {3, 4}, entries.getFirst().value().value());
        assertEquals(new Expiry(50, 9), entries.getFirst().value().expiry());
        assertTrue(entries.getLast().value().removed());
        Files.delete(file);
        BackupFiles.writePartition(
                dir,
                3,
                42,
                List.of(
                        new StoredEntry(
                                "café",
                                new byte[] {1, 2},
                                new Versioned(new byte[] {3, 4}, 12, "a", new Expiry(50, 9))),
                        new StoredEntry("m", new byte[] {5}, new Versioned(null, 13, "b"))));
        assertArrayEquals(original, Files.readAllBytes(file));
        assertThrows(IOException.class, () -> BackupFiles.readPartition(dir, 3, 43));
        Files.write(file, new byte[] {1}, java.nio.file.StandardOpenOption.APPEND);
        assertThrows(IOException.class, () -> BackupFiles.readPartition(dir, 3, 42));
    }
}
