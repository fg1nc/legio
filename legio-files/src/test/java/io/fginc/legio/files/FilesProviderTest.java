package io.fginc.legio.files;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.files.api.LegioFiles;
import java.io.IOException;
import java.net.URI;
import java.nio.file.FileSystemNotFoundException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

class FilesProviderTest {
    private static LegioConfig.Builder isolated(String cluster) {
        return LegioConfig.builder()
                .clusterName(cluster)
                .port(TestPorts.one())
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
    }

    @Test
    void theJarAloneDoesNotAttachAClusterToNio() throws IOException {
        URI uri = URI.create("legio:/docs/report");
        try (var storage = LegioNode.start(isolated("storage").build())) {
            assertThrows(LegioException.class, () -> LegioFiles.fileSystem(storage));
            assertThrows(LegioException.class, () -> LegioFiles.trees(storage));
            assertThrows(LegioException.class, () -> LegioFiles.on(storage, "docs"));
            assertThrows(FileSystemNotFoundException.class, () -> Path.of(uri));
            try (var client = LegioNode.start(
                    isolated("writer").service(LegioFiles.SERVICE).build())) {
                Files.writeString(Path.of(uri), "contents");
                assertEquals(
                        "contents",
                        Files.readString(LegioFiles.on(client, "docs").path("report")));
                assertSame(LegioFiles.fileSystem(client), Path.of(uri).getFileSystem());
            }
            assertThrows(FileSystemNotFoundException.class, () -> Path.of(uri));
        }
    }
}
