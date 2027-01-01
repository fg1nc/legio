package io.fginc.legio.backup;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class BackupFilesTest {
    @TempDir
    Path dir;

    @Test
    void aRecordLargerThanTheWriteBufferKeepsBothNeighbours() throws IOException {
        byte[] large = new byte[2 * 1024 * 1024];
        large[0] = 7;
        large[large.length - 1] = 8;
        var entries = List.of(
                new StoredEntry("m", new byte[] {1}, new Versioned(new byte[] {9}, 1, "a")),
                new StoredEntry("m", new byte[] {2}, new Versioned(large, 2, "a")),
                new StoredEntry("m", new byte[] {3}, new Versioned(null, 3, "a")));
        long bytes = BackupFiles.writePartition(dir, 0, 42, entries);
        BackupFiles.verify(dir, new BackupFiles.Manifest(1, 42, List.of("m"), 3, bytes));
        var read = BackupFiles.readPartition(dir, 0, 42);
        assertArrayEquals(new byte[] {9}, read.getFirst().value().value());
        assertArrayEquals(large, read.get(1).value().value());
        assertTrue(read.getLast().value().removed());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "format=1",
                "format=2\nmapCount=-1",
                "format=2\nmapCount=1",
                "format=2\nmapCount=1\nmap.0=m\ncatalog.0=other",
                "format=2\nmapCount=1\nmap.0=m\ncatalog.0=m\ncatalog.1=m",
                "format=2\nmapCount=NaN",
                "format=999\nmapCount=0"
            })
    void refusesAnInvalidMapOrCatalogueList(String fields) throws IOException {
        Files.writeString(
                dir.resolve(BackupFiles.MANIFEST), "partitions=1\ncreatedAt=42\nentries=1\nbytes=100\n" + fields);
        assertThrows(IOException.class, () -> BackupFiles.readManifest(dir));
    }
}
