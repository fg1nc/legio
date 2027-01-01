package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class LocalMaintenanceFilesTest {
    private static final String URL = "http://127.0.0.1:8080/";

    @Test
    void rechecksPermissionsAndContentOnEveryRead(@TempDir Path home) throws IOException {
        assumeTrue(
                home.getFileSystem().supportedFileAttributeViews().contains("posix"), "needs POSIX file permissions");
        String before = System.setProperty("user.home", home.toString());
        try (var local = LocalMaintenance.open("cluster", "node", 1, URL)) {
            assertTrue(local.accepts(LocalMaintenance.credential("cluster", "node", 1, URL)));
            Path directory = home.resolve(".legio-maintenance");
            Path file;
            try (var files = Files.list(directory)) {
                file = files.findFirst().orElseThrow();
            }
            Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("rwxr-x---"));
            assertThrows(IOException.class, () -> LocalMaintenance.credential("cluster", "node", 1, URL));
            Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("rwx------"));
            Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-r-----"));
            assertThrows(IOException.class, () -> LocalMaintenance.credential("cluster", "node", 1, URL));
            Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
            assertTrue(local.accepts(LocalMaintenance.credential("cluster", "node", 1, URL)));
            Files.writeString(file, "incomplete");
            assertThrows(IOException.class, () -> LocalMaintenance.credential("cluster", "node", 1, URL));
        } finally {
            System.setProperty("user.home", before);
        }
    }
}
