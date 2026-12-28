package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.UserPrincipal;
import java.util.Arrays;
import java.util.EnumSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

/** The access list of the credential directory, where another account owns the home directory. */
@EnabledOnOs(OS.WINDOWS)
class LocalMaintenanceWindowsTest {
    private static final String URL = "http://127.0.0.1:8080/";

    @TempDir
    Path home;

    private final String before = System.getProperty("user.home");
    private Path directory;
    private UserPrincipal account;
    private UserPrincipal other;

    @BeforeEach
    void useTheHome() throws IOException {
        System.setProperty("user.home", home.toString());
        directory = Files.createDirectory(home.resolve(".legio-maintenance"));
        account = Files.getOwner(directory);
        other = Files.getOwner(Path.of(System.getenv("SystemRoot")));
    }

    @AfterEach
    void restoreTheHome() throws IOException {
        System.setProperty("user.home", before);
        allow(account);
    }

    @Test
    void aDirectoryThatKeepsItsOwnerOutIsRepaired() throws IOException {
        allow(other);
        var local = LocalMaintenance.open("c", "m", 1, URL);
        try (local) {
            assertNotNull(LocalMaintenance.credential("c", "m", 1, URL));
        }
    }

    @Test
    void aDirectoryOpenToAnotherAccountIsRefused() throws IOException {
        allow(account, other);
        assertThrows(IOException.class, () -> LocalMaintenance.open("c", "m", 1, URL));
    }

    private void allow(UserPrincipal... accounts) throws IOException {
        Files.getFileAttributeView(directory, AclFileAttributeView.class)
                .setAcl(Arrays.stream(accounts)
                        .map(principal -> AclEntry.newBuilder()
                                .setType(AclEntryType.ALLOW)
                                .setPrincipal(principal)
                                .setPermissions(EnumSet.allOf(AclEntryPermission.class))
                                .build())
                        .toList());
    }
}
