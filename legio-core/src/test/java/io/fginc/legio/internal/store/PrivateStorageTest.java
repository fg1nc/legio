package io.fginc.legio.internal.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.fginc.legio.backup.BackupFiles;
import io.fginc.legio.spi.PersistenceProvider;
import io.fginc.legio.spi.PrivateFiles;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PrivateStorageTest {
    @Test
    void storageUsesNativeCreationOnAFileSystemWithoutPosixPermissions(@TempDir Path temp) throws Exception {
        Path archive = temp.resolve("storage.zip");
        try (var fs = FileSystems.newFileSystem(archive, Map.of("create", "true"))) {
            assertFalse(fs.supportedFileAttributeViews().contains("posix"));
            Path parent = fs.getPath("/private/shuffle");
            PrivateFiles.createDirectories(parent);
            Path pass = PrivateFiles.createTempDirectory(parent, "pass-");
            assertTrue(Files.isDirectory(pass));
            Path log = pass.resolve("log");
            try (var out = PrivateFiles.newOutputStream(log)) {
                out.write(42);
            }
            assertThrows(FileAlreadyExistsException.class, () -> PrivateFiles.newOutputStream(log));
            assertArrayEquals(new byte[] {42}, Files.readAllBytes(log));

            Path identity = parent.resolve("node.id");
            PrivateFiles.write(identity, new byte[] {1, 2, 3});
            PrivateFiles.write(identity, new byte[] {4});
        }
        try (var reopened = FileSystems.newFileSystem(archive)) {
            assertArrayEquals(new byte[] {4}, Files.readAllBytes(reopened.getPath("/private/shuffle/node.id")));
        }
    }

    @Test
    void newStorageIsPrivateAndExistingParentsKeepTheirPermissions(@TempDir Path temp) throws Exception {
        assumeTrue(
                temp.getFileSystem().supportedFileAttributeViews().contains("posix"), "needs POSIX file permissions");
        Path parent = Files.createDirectory(temp.resolve("existing"));
        var permissions = PosixFilePermissions.fromString("rwxr-x---");
        Files.setPosixFilePermissions(parent, permissions);

        Path log = parent.resolve("state/log");
        FileDisk disk = FileDisk.INSTANCE;
        disk.createDirectories(log);
        disk.lock(log.resolve("lock")).close();
        try (var file = disk.create(log.resolve("journal"))) {
            file.force();
        }
        try (PersistenceProvider.Blocks store =
                PersistenceProvider.load().openBlocks(parent.resolve("blocks"), Long.MAX_VALUE, true)) {
            store.write(3, "a", new byte[] {1}, new byte[] {2});
            store.markAlive(42);
        }
        Path backup = parent.resolve("backup");
        BackupFiles.prepare(backup);
        long bytes = BackupFiles.writePartition(backup, 0, 1, List.of());
        BackupFiles.writeManifest(backup, new BackupFiles.Manifest(1, 1, List.of(), 0, bytes));

        assertEquals(permissions, Files.getPosixFilePermissions(parent));
        try (var tree = Files.walk(parent)) {
            for (Path path : tree.skip(1).toList()) {
                String expected = Files.isDirectory(path) ? "rwx------" : "rw-------";
                assertEquals(
                        expected, PosixFilePermissions.toString(Files.getPosixFilePermissions(path)), path.toString());
            }
        }
    }
}
