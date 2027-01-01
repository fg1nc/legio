package io.fginc.legio.internal.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.api.LegioException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NodeIdentityTest {

    @TempDir
    Path dir;

    private final AtomicInteger drawn = new AtomicInteger();
    private final Supplier<String> newUuid = () -> "id-" + drawn.incrementAndGet();

    @Test
    void aDataDirectoryKeepsTheIdAcrossStartsAndIsLockedWhileANodeRuns() {
        LegioConfig config = LegioConfig.builder().dataDir(dir.resolve("a")).build();
        String first;
        try (NodeIdentity identity = NodeIdentity.open(config, newUuid, dir)) {
            first = identity.uuid();
            LegioException taken = assertThrows(LegioException.class, () -> NodeIdentity.open(config, newUuid, dir));
            assertTrue(taken.getMessage().contains("in use"), taken.getMessage());
        }
        try (NodeIdentity again = NodeIdentity.open(config, newUuid, dir)) {
            assertEquals(first, again.uuid());
        }
        assertEquals(1, drawn.get());
        assertTrue(Files.exists(dir.resolve("a").resolve(NodeIdentity.ID_FILE)));
    }

    @Test
    void theIdentityDirectoryAndFilesAreReadableByTheNodeUserOnly() throws Exception {
        assumeTrue(dir.getFileSystem().supportedFileAttributeViews().contains("posix"), "needs POSIX file permissions");
        try (NodeIdentity identity = NodeIdentity.open(LegioConfig.builder().build(), newUuid, dir.resolve("home"))) {
            assertEquals(dir.resolve("home").resolve("node-0"), identity.directory());
        }
        try (var tree = Files.walk(dir.resolve("home"))) {
            for (Path path : tree.toList()) {
                String expected = Files.isDirectory(path) ? "rwx------" : "rw-------";
                assertEquals(
                        expected, PosixFilePermissions.toString(Files.getPosixFilePermissions(path)), path.toString());
            }
        }
        assertTrue(Files.exists(dir.resolve("home").resolve("node-0").resolve(NodeIdentity.ID_FILE)));
    }

    @Test
    void withoutADataDirectoryEachRunningNodeTakesTheFirstFreeSlot() {
        LegioConfig config = LegioConfig.builder().build();
        try (NodeIdentity a = NodeIdentity.open(config, newUuid, dir);
                NodeIdentity b = NodeIdentity.open(config, newUuid, dir)) {
            assertEquals(dir.resolve("node-0"), a.directory());
            assertEquals(dir.resolve("node-1"), b.directory());
            assertNotEquals(a.uuid(), b.uuid());
        }
        try (NodeIdentity again = NodeIdentity.open(config, newUuid, dir)) {
            assertEquals("id-1", again.uuid());
        }
    }

    @Test
    void aFixedIdOrAnEphemeralIdentityWritesNothing() {
        try (NodeIdentity fixed =
                NodeIdentity.open(LegioConfig.builder().nodeId("pod-0").build(), newUuid, dir)) {
            assertEquals("pod-0", fixed.uuid());
            assertNull(fixed.directory());
        }
        LegioConfig ephemeral = LegioConfig.builder().persistIdentity(false).build();
        try (NodeIdentity a = NodeIdentity.open(ephemeral, newUuid, dir);
                NodeIdentity b = NodeIdentity.open(ephemeral, newUuid, dir)) {
            assertNotEquals(a.uuid(), b.uuid());
        }
        assertEquals(0, dir.toFile().list().length);
    }
}
