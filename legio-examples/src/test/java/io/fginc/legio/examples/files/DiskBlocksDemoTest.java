package io.fginc.legio.examples.files;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DiskBlocksDemoTest {
    @Test
    void reportsRemainingPathsWithoutDeletingThemAgain(@TempDir Path root) throws IOException {
        Path blocks = Files.createDirectories(root.resolve("node-2/blocks"));
        Files.createDirectory(root.resolve("node-1"));
        Path file = Files.createFile(blocks.resolve("repair.tmp"));
        var failure = new DirectoryNotEmptyException(blocks.toString());
        new DiskBlocksDemo.DataDirectory(root).describeRemaining(failure, blocks);
        assertFalse(failure.getSuppressed()[0].getMessage().contains("node-1"));
        assertTrue(failure.getSuppressed()[0]
                .getMessage()
                .contains(root.relativize(file).toString()));
        assertTrue(Files.exists(file));
    }

    @Test
    void aFailedCleanupAndSnapshotPreserveTheFirstFailure(@TempDir Path root) {
        var first = new IOException("shutdown");
        var thrown = assertThrows(IOException.class, () -> {
            try (var _ = new DiskBlocksDemo.DataDirectory(root.resolve("missing"))) {
                throw first;
            }
        });
        assertSame(first, thrown);
        assertTrue(thrown.getSuppressed()[0] instanceof NoSuchFileException);
        assertTrue(thrown.getSuppressed()[0].getSuppressed()[0] instanceof NoSuchFileException);
    }
}
