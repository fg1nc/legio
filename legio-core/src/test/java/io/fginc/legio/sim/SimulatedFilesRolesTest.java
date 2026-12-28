package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.internal.data.MapOperation;
import java.net.URI;
import java.nio.file.FileSystemException;
import java.nio.file.FileSystemNotFoundException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Random;
import org.junit.jupiter.api.Test;

/// Neither file client ever holds a partition. Storage changes while no engine is running.
class SimulatedFilesRolesTest {
    private static final String BLOCKS = "__legio.binary:files/docs/@blocks";
    private static final URI URI_PATH = URI.create("legio:/docs/report");

    @Test
    void theOnlyFileClientDiesBeforeTheBlocksMoveAndANewClientReadsThem() {
        Seeds.check(
                builder -> builder.mapsOnly()
                        .nodes(c -> c.partitionCount(7).backupCount(1))
                        .node("node-3", c -> c.liteMember(true).service(LegioFiles.SERVICE))
                        .node("node-5", c -> c.liteMember(true).service(LegioFiles.SERVICE)),
                sim -> {
                    var a = sim.start();
                    var b = sim.start();
                    sim.awaitMembers(2, a, b);
                    assertThrows(LegioException.class, () -> a.files("docs"));
                    assertThrows(LegioException.class, () -> b.fileSystem());
                    var c = sim.start();
                    sim.awaitMembers(3, a, b, c);
                    assertTrue(c.member().lite());
                    var content = new byte[(4 << 20) + 173];
                    new Random(12).nextBytes(content);
                    Files.write(Path.of(URI_PATH), content);
                    assertEquals(2, a.node().blocks().blockCount());
                    assertEquals(2, b.node().blocks().blockCount());
                    assertEquals(0, c.node().blocks().blockCount());
                    var old = c.fileSystem();
                    c.crash();
                    sim.awaitMembers(2, a, b);
                    assertFalse(old.isOpen());
                    assertThrows(FileSystemNotFoundException.class, () -> Path.of(URI_PATH));

                    // Replace a storage member while only storage is installed. Require a real copy
                    // on the newcomer, then remove the last original owner before reading.
                    a.shutdown();
                    sim.awaitMembers(1, b);
                    var replacement = sim.start();
                    sim.awaitMembers(2, b, replacement);
                    assertThrows(LegioException.class, () -> replacement.fileSystem());
                    sim.await(
                            "both blocks copied to fresh storage",
                            () -> replacement.node().blocks().blockCount() == 2,
                            Duration.ofMinutes(1));
                    b.shutdown();
                    sim.awaitMembers(1, replacement);
                    var d = sim.start();
                    sim.awaitMembers(2, replacement, d);
                    assertTrue(d.member().lite());
                    assertEquals(0, d.node().blocks().blockCount());
                    var path = d.fileSystem().getPath("/docs/report");
                    assertEquals(path, Path.of(URI_PATH));
                    assertArrayEquals(content, Files.readAllBytes(path));
                    try (var in = d.files("docs").newInputStream("report")) {
                        assertArrayEquals(content, in.readAllBytes());
                    }

                    // Simulate a bad value with a valid storage checksum, then a lost block.
                    var maps = replacement.node().maps();
                    var block = maps.entries(BLOCKS).getFirst();
                    var bad = block.value().clone();
                    bad[0] ^= 1;
                    maps.invoke(
                            Consistency.AVAILABLE,
                            BLOCKS,
                            block.key(),
                            new MapOperation.Set(bad, MapOperation.DEFAULT_TTL));
                    var corrupt = assertThrows(FileSystemException.class, () -> Files.readAllBytes(path));
                    assertTrue(corrupt.getReason().contains("checksum"), corrupt.getMessage());
                    maps.invoke(Consistency.AVAILABLE, BLOCKS, block.key(), new MapOperation.Delete());
                    var missing = assertThrows(FileSystemException.class, () -> Files.readAllBytes(Path.of(URI_PATH)));
                    assertTrue(missing.getReason().contains("missing block"), missing.getMessage());
                });
    }
}
