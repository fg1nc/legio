package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** {@code persistence}, then the shared {@code backup} and {@code restore}, on a node that keeps a persistent map. */
class PersistenceCommandsTest {

    @TempDir
    Path tmp;

    @Test
    void showsTheJournalBacksUpAndRestores() throws IOException {
        int port = TestPorts.one();
        try (LegioNode legio = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName("console-persistence-" + UUID.randomUUID())
                .bindAddress("127.0.0.1")
                .port(port)
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .persistentMaps("orders")
                .persistenceDir(tmp.resolve("maps"))
                .backupDir(tmp.resolve("backups"))
                .build())) {
            Map<String, String> orders = legio.memberMap("orders");
            orders.put("a", "1");
            orders.put("b", "2");
            Captured captured = new Captured();
            io.fginc.legio.cli.CommandSession session = new io.fginc.legio.cli.CommandSession(
                    new EmbeddedClient(legio), captured.out::println, captured.out::error);
            ConsoleShell shell = new ConsoleShell(session, List.of(), "", captured.out);

            shell.execute("persistence");
            assertEquals("SERVING", captured.lines().getFirst(), String.join("\n", captured.lines()));
            assertTrue(
                    captured.lines().get(1).startsWith("journal "),
                    captured.lines().get(1));
            assertTrue(captured.last().startsWith("recovered 0 entries in "), captured.last());

            shell.execute("backup b1 --json");
            assertTrue(captured.last().startsWith("{\"name\":\"b1\",\"directory\":"), captured.last());
            assertTrue(captured.last().contains("\"maps\":[\"orders\"],\"entries\":2,"), captured.last());
            try (var api = io.fginc.legio.server.HttpApi.local(legio)) {
                assertTrue(
                        BackendParityTest.http(api, "", "persistence", "--json").contains("\"phase\":\"SERVING\""));
                assertTrue(BackendParityTest.http(api, "", "backup", "b2").startsWith("b2  2 entries"));
                assertTrue(BackendParityTest.http(api, "restore b2 --json\n").contains("\"entries\":2"));
            }
            orders.remove("a");
            shell.execute("restore b1 --json");
            assertTrue(captured.last().contains("\"entries\":2,"), captured.last());
            assertEquals(null, orders.get("a"), "the newer removal wins over the backup");
            assertEquals("2", orders.get("b"));
            shell.execute("backup b1");
            assertTrue(captured.last().startsWith("legio: Cannot back up into "), captured.last());
            assertTrue(captured.last().contains("not empty"), captured.last());
        }
    }
}
