package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.server.extension.Fixtures;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** A real server process, with the extensions installed beside it and named by its variables. */
@Timeout(120)
class ExtensionProcessTest {
    private static final String TOKEN = "test-operator-credential";
    private final String cluster = "extension-" + UUID.randomUUID();
    private final int[] ports = TestPorts.free(3);
    private final HttpClient http = HttpClient.newHttpClient();

    @TempDir
    Path dir;

    private Process server;

    @AfterEach
    void stop() throws InterruptedException {
        http.close();
        if (server != null) server.destroyForcibly().waitFor();
    }

    @Test
    void aWorkingExtensionSignsInAuditsAndServesTheCluster() throws Exception {
        Path audit = dir.resolve("audit");
        start("good", audit);
        assertEquals(200, status("GET", "/health/ready", null));
        assertEquals(401, status("GET", "/members", null));
        assertEquals(200, status("GET", "/members", "Person root"));
        assertEquals(403, status("GET", "/members", "Person alice"));
        assertEquals(200, status("PUT", "/cluster/state?value=ACTIVE", "Person root"));
        try (var peer = peer()) {
            var directory = peer.serviceDirectory();
            for (int i = 0; i < 1_000 && directory.targets(Fixtures.GREETER).isEmpty(); i++) Thread.sleep(20);
            byte[] hello = {1, 2};
            assertEquals(
                    2,
                    directory
                            .request(directory.targets(Fixtures.GREETER).getFirst(), "greet", hello)
                            .get(10, TimeUnit.SECONDS)
                            .length);
        }
        server.destroy();
        assertTrue(server.waitFor(30, TimeUnit.SECONDS), this::log);
        // On Windows, destroy() ends the process at once: nothing is closed.
        String closed = server.supportsNormalTermination() ? "closed\n" : "";
        assertEquals("good:root state.active accepted\n" + closed, Files.readString(audit));
    }

    /** The accounts of the JDBC service, then the sign-in of the extension, both audited. */
    @Test
    void jdbcGoesThroughTheSameExtensionAsHttp() throws Exception {
        Path audit = dir.resolve("audit");
        String desk = "jdbc-desk-password";
        start(
                "directory",
                audit,
                "LEGIO_JDBC",
                "true",
                "LEGIO_JDBC_PORT",
                Integer.toString(ports[2]),
                "LEGIO_JDBC_READERS",
                "desk:" + desk + ":orders:write=orders");
        for (int i = 0; i < 1_500 && !log().contains("JDBC listening"); i++) Thread.sleep(20);
        String url = "jdbc:legio://127.0.0.1:" + ports[2];
        try (var c = DriverManager.getConnection(url, "desk", desk);
                var s = c.createStatement()) {
            s.executeUpdate("CREATE TABLE orders (id BIGINT PRIMARY KEY, city VARCHAR)");
            s.executeUpdate("INSERT INTO orders VALUES (1, 'Lyon')");
        }
        assertTrue(Files.exists(audit), "no JDBC operation reached the audit");
        assertEquals("""
                desk data.sql.connect accepted
                desk table.create accepted
                desk data.sql.ddl accepted
                desk data.sql.write accepted
                """, Files.readString(audit));
        Files.delete(audit);
        try (var c = DriverManager.getConnection(url, "alice", "alice-password");
                var s = c.createStatement();
                var rows = s.executeQuery("SELECT city FROM orders")) {
            assertTrue(rows.next());
            assertEquals("Lyon", rows.getString(1));
        }
        assertEquals(
                "28000",
                assertThrows(SQLException.class, () -> DriverManager.getConnection(url, "alice", "wrong-password"))
                        .getSQLState());
        for (int i = 0; i < 500 && !Files.readString(audit).contains("refused"); i++) Thread.sleep(20);
        assertEquals("""
                directory:alice data.sql.connect accepted
                directory:alice data.sql.read accepted
                unauthenticated data.sql.connect refused
                """, Files.readString(audit));
        assertFalse(log().contains("password"), this::log);
    }

    @Test
    void aServiceThatCannotStartCostsItsExtensionAndNotTheMember() throws Exception {
        start("unstartable,absent", dir.resolve("audit"));
        assertEquals(401, status("GET", "/members", null), "closed, although no token is set");
        try (var peer = peer()) {
            for (int i = 0; i < 1_000 && peer.members().size() < 2; i++) Thread.sleep(20);
            peer.<String, String>map("prices").put("bread", "2");
            assertEquals(2, peer.members().size(), this::log);
        }
        assertTrue(log().contains("Extension unstartable left out"), this::log);
        assertTrue(log().contains("Extension absent left out"), this::log);
        assertFalse(log().contains("Not started"), this::log);
    }

    @Test
    void theOperatorTokenIsTheWayInWhenAnExtensionIsUnreadable() throws Exception {
        start("unreadable", dir.resolve("audit"), "LEGIO_HTTP_TOKEN", TOKEN);
        assertEquals(200, status("GET", "/members", "Bearer " + TOKEN));
        assertEquals(401, status("GET", "/members", "Person root"), "installed but not named");
    }

    @Test
    void aMistakeInTheListStopsTheServerAndNamesTheVariable() throws Exception {
        launch("good,good", dir.resolve("audit"));
        assertTrue(server.waitFor(30, TimeUnit.SECONDS), this::log);
        assertEquals(1, server.exitValue());
        assertTrue(log().contains("LEGIO_EXTENSIONS") || log().contains("--extensions"), this::log);
    }

    private void start(String extensions, Path audit, String... settings) throws Exception {
        launch(extensions, audit, settings);
        for (int i = 0; i < 1_500; i++) {
            if (!server.isAlive()) break;
            try {
                if (status("GET", "/health/ready", null) == 200) return;
            } catch (IOException starting) {
                // not bound yet
            }
            Thread.sleep(20);
        }
        throw new AssertionError(log());
    }

    private void launch(String extensions, Path audit, String... settings) throws IOException {
        var builder = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        System.getProperty("java.class.path"),
                        LegioServer.class.getName(),
                        "--cluster-name=" + cluster,
                        "--multicast=false",
                        "--bind-address=127.0.0.1",
                        "--public-address=127.0.0.1",
                        "--port=" + ports[0],
                        "--http-port=" + ports[1],
                        "--extensions=" + extensions)
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(dir.resolve("server.log").toFile());
        var env = builder.environment();
        env.keySet().removeIf(k -> k.startsWith("LEGIO_"));
        env.put("LEGIO_TEST_AUDIT", audit.toString());
        for (int i = 0; i < settings.length; i += 2) env.put(settings[i], settings[i + 1]);
        server = builder.start();
    }

    private LegioNode peer() {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .multicast(false)
                .persistIdentity(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(ports[2])
                .seeds("127.0.0.1:" + ports[0])
                .banner(false)
                .build());
    }

    private int status(String method, String path, String authorization) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + ports[1] + path))
                .method(method, HttpRequest.BodyPublishers.noBody());
        if (authorization != null) request.header("Authorization", authorization);
        return http.send(request.build(), HttpResponse.BodyHandlers.discarding())
                .statusCode();
    }

    private String log() {
        try {
            return Files.readString(dir.resolve("server.log"));
        } catch (IOException e) {
            return e.toString();
        }
    }
}
