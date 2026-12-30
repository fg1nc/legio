package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TestPorts;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** A real server whose only client, read from a secret file, collects its metrics. */
@Timeout(120)
class MetricsAccessProcessTest {
    private static final String OLD = "test-first-metrics-credential";
    private static final String NEW = "test-second-metrics-credential";
    private final int[] ports = TestPorts.free(2);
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
    void aRestartRotatesAndWithdrawsTheRightAndNoCredentialIsLogged() throws Exception {
        Path clients = Files.writeString(dir.resolve("clients"), "prometheus:" + OLD + ":metrics\n");
        start(clients);
        assertTrue(get("/metrics", OLD).body().contains("legio_ready 1\n"));
        assertEquals(403, get("/info", OLD).statusCode());
        assertEquals(401, get("/metrics", NEW).statusCode());
        assertEquals(401, get("/metrics", null).statusCode());

        // Both tokens for the time of the change, so that no scrape is missed.
        Files.writeString(clients, "prometheus:" + OLD + ":metrics\nprometheus-next:" + NEW + ":metrics\n");
        assertEquals(401, get("/metrics", NEW).statusCode(), "the file is read at startup only");
        restart(clients);
        assertEquals(200, get("/metrics", OLD).statusCode());
        assertEquals(200, get("/metrics", NEW).statusCode());

        Files.writeString(clients, "prometheus-next:" + NEW + ":metrics\n");
        restart(clients);
        assertEquals(401, get("/metrics", OLD).statusCode(), "withdrawn");
        assertEquals(200, get("/metrics", NEW).statusCode());

        for (String credential : new String[] {OLD, NEW}) {
            assertFalse(log().contains(credential), this::log);
            assertFalse(get("/metrics", NEW).body().contains(credential));
        }
    }

    @Test
    void anUnknownRuleStopsTheServerWithoutShowingTheToken() throws Exception {
        launch(Files.writeString(dir.resolve("clients"), "prometheus:" + OLD + ":metric\n"));
        assertTrue(server.waitFor(30, TimeUnit.SECONDS), this::log);
        assertEquals(1, server.exitValue());
        assertTrue(log().contains("LEGIO_HTTP_CLIENTS"), this::log);
        assertFalse(log().contains(OLD), this::log);
    }

    private void restart(Path clients) throws Exception {
        server.destroy();
        assertTrue(server.waitFor(30, TimeUnit.SECONDS), this::log);
        start(clients);
    }

    private void start(Path clients) throws Exception {
        launch(clients);
        for (int i = 0; i < 1_500 && server.isAlive(); i++) {
            try {
                if (get("/health/ready", null).statusCode() == 200) return;
            } catch (IOException starting) {
                // not bound yet
            }
            Thread.sleep(20);
        }
        throw new AssertionError(log());
    }

    private void launch(Path clients) throws IOException {
        var builder = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        System.getProperty("java.class.path"),
                        LegioServer.class.getName(),
                        "--cluster-name=metrics-access-" + UUID.randomUUID(),
                        "--multicast=false",
                        "--bind-address=127.0.0.1",
                        "--public-address=127.0.0.1",
                        "--log-level=DEBUG",
                        "--port=" + ports[0],
                        "--http-port=" + ports[1])
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(
                        dir.resolve("server.log").toFile()));
        var env = builder.environment();
        env.keySet().removeIf(k -> k.startsWith("LEGIO_"));
        env.put("LEGIO_HTTP_CLIENTS_FILE", clients.toString());
        server = builder.start();
    }

    private HttpResponse<String> get(String path, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + ports[1] + path));
        if (token != null) request.header("Authorization", "Bearer " + token);
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private String log() {
        try {
            return Files.readString(dir.resolve("server.log"));
        } catch (IOException e) {
            return e.toString();
        }
    }
}
