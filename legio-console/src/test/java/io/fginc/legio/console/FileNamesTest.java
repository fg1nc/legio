package io.fginc.legio.console;

import static io.fginc.legio.console.BackendParityTest.http;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.server.HttpApi;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileNamesTest {
    @Test
    void downloadMustUseTheExactName(@TempDir Path temp) throws Exception {
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                        .clusterName("file-names-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(TestPorts.one())
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var api = HttpApi.local(node)) {
            var source = temp.resolve("source");
            var target = temp.resolve("target");
            Files.writeString(source, "with space");
            http(api, "", "upload", source.toString(), "report ", "--tree", "docs");
            assertContent(api, "report ", "with space", target);

            Files.writeString(source, "plain");
            http(api, "", "upload", source.toString(), "report", "--tree", "docs");
            assertContent(api, "report ", "with space", target);
            assertContent(api, "report", "plain", target);

            http(api, "", "mv", "report", " ", "--tree", "docs");
            assertContent(api, " ", "plain", target);
        }
    }

    private static void assertContent(HttpApi api, String name, String expected, Path target) throws Exception {
        assertEquals(expected + "\n", http(api, "", "cat", name, "--tree", "docs"));
        http(api, "", "download", name, target.toString(), "--tree", "docs");
        assertEquals(expected, Files.readString(target));
    }
}
