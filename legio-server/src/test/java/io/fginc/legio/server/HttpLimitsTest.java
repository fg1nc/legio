package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TestPorts;
import io.fginc.legio.reports.HttpLimits;
import java.io.IOException;
import java.net.BindException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Requests that never end and connections beyond the limit, against a real {@code legio-server}
 * process: the JDK reads the limits once per process, so this test needs its own.
 */
class HttpLimitsTest {

    private static final int MAX_CONNECTIONS = 16;
    private static final int TIMEOUT_SECONDS = 2;

    @Test
    void unfinishedRequestsAreClosedAndConnectionsBounded(@TempDir Path dir) throws Exception {
        int[] ports = TestPorts.free(2);
        Process server = start(dir, ports[0], ports[1], Map.of());
        List<Socket> slow = new ArrayList<>();
        try {
            awaitLive(ports[1], dir);
            // Headers never finished, before any authentication.
            for (int i = 0; i < 3 * MAX_CONNECTIONS; i++) {
                Socket socket = new Socket(InetAddress.getLoopbackAddress(), ports[1]);
                socket.getOutputStream()
                        .write("GET /maps/x HTTP/1.1\r\nHost: x\r\n".getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().flush();
                slow.add(socket);
            }
            Thread.sleep(500);
            long held = slow.stream().filter(HttpLimitsTest::open).count();
            assertTrue(held <= MAX_CONNECTIONS, "connections held at once: " + held + "/" + slow.size());
            long deadline = System.nanoTime() + 15_000_000_000L;
            while (slow.stream().anyMatch(HttpLimitsTest::open) && System.nanoTime() < deadline) Thread.sleep(250);
            assertEquals(
                    0,
                    slow.stream().filter(HttpLimitsTest::open).count(),
                    "unfinished requests still open after " + TIMEOUT_SECONDS + " s and the timer");
            assertEquals(200, status(ports[1], "/health/live"), "the API serves again");
        } finally {
            for (Socket socket : slow) socket.close();
            server.destroy();
            server.waitFor();
        }
    }

    /** An orchestrator gets its answer whatever the number of clients of the API. */
    @Test
    void theProbePortHasConnectionsOfItsOwn(@TempDir Path dir) throws Exception {
        int[] ports = TestPorts.free(3);
        Process server = start(dir, ports[0], ports[1], Map.of("LEGIO_HTTP_PROBE_PORT", Integer.toString(ports[2])));
        List<Socket> clients = new ArrayList<>();
        try {
            awaitLive(ports[1], dir);
            for (int i = 0; i < MAX_CONNECTIONS; i++) {
                clients.add(new Socket(InetAddress.getLoopbackAddress(), ports[1]));
            }
            assertThrows(IOException.class, () -> status(ports[1], "/health/live"), "the API has all its clients");
            assertEquals(200, status(ports[2], "/health/live"));
            assertEquals(200, status(ports[2], "/health/ready"));
            assertEquals(503, status(ports[2], "/health/safe/1"), "a member alone has no backup copy");
            assertEquals(404, status(ports[2], "/members"), "the probes alone");
        } finally {
            for (Socket client : clients) client.close();
            server.destroy();
            server.waitFor();
        }
    }

    @Test
    void theProbePortIsOptionalAndExact() throws Exception {
        assertNull(HealthProbes.port(Map.of()));
        assertNull(HealthProbes.port(Map.of(HealthProbes.PORT, " ")));
        assertEquals(8081, HealthProbes.port(Map.of(HealthProbes.PORT, "8081")));
        var wrong = assertThrows(
                IllegalArgumentException.class, () -> HealthProbes.port(Map.of(HealthProbes.PORT, "http")));
        assertTrue(wrong.getMessage().startsWith("LEGIO_HTTP_PROBE_PORT: "), wrong.getMessage());
        try (var other = new ServerSocket(TestPorts.one())) {
            var busy = assertThrows(
                    BindException.class, () -> HealthProbes.start(null, null, other.getLocalPort(), HttpSecurity.NONE));
            assertTrue(busy.getMessage().contains("LEGIO_HTTP_PROBE_PORT"), busy.getMessage());
        }
    }

    @Test
    void aWrongLimitStopsTheStart() {
        var refused = assertThrows(
                IllegalArgumentException.class, () -> HttpLimits.install(Map.of("LEGIO_HTTP_MAX_CONNECTIONS", "many")));
        assertTrue(refused.getMessage().startsWith("LEGIO_HTTP_MAX_CONNECTIONS"), refused.getMessage());
        assertThrows(
                IllegalArgumentException.class, () -> HttpLimits.install(Map.of("LEGIO_HTTP_REQUEST_TIMEOUT", "0")));
    }

    private static Process start(Path dir, int port, int httpPort, Map<String, String> settings) throws IOException {
        ProcessBuilder builder = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Xmx256m",
                        "-cp",
                        System.getProperty("java.class.path"),
                        LegioServer.class.getName())
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(dir.resolve("server.log").toFile());
        Map<String, String> env = builder.environment();
        env.keySet().removeIf(k -> k.startsWith("LEGIO_"));
        env.put("LEGIO_CLUSTER_NAME", "http-limits-" + System.nanoTime());
        env.put("LEGIO_BIND_ADDRESS", "127.0.0.1");
        env.put("LEGIO_PUBLIC_ADDRESS", "127.0.0.1");
        env.put("LEGIO_PORT", Integer.toString(port));
        env.put("LEGIO_MULTICAST", "false");
        env.put("LEGIO_PERSIST_IDENTITY", "false");
        env.put("LEGIO_BANNER", "false");
        env.put("LEGIO_HTTP_PORT", Integer.toString(httpPort));
        env.put("LEGIO_LOG_COLOR", "never");
        env.put("LEGIO_HTTP_MAX_CONNECTIONS", Integer.toString(MAX_CONNECTIONS));
        env.put("LEGIO_HTTP_REQUEST_TIMEOUT", Integer.toString(TIMEOUT_SECONDS));
        env.putAll(settings);
        return builder.start();
    }

    private static void awaitLive(int httpPort, Path dir) throws Exception {
        long deadline = System.nanoTime() + 120_000_000_000L;
        while (System.nanoTime() < deadline) {
            try {
                if (status(httpPort, "/health/live") == 200) return;
            } catch (IOException notYet) {
                // starting
            }
            Thread.sleep(200);
        }
        throw new AssertionError("server not live: " + Files.readString(dir.resolve("server.log")));
    }

    private static int status(int port, String path) throws IOException {
        try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), port)) {
            socket.setSoTimeout(10_000);
            socket.getOutputStream()
                    .write(("GET " + path + " HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                            .getBytes(StandardCharsets.US_ASCII));
            String status = new String(socket.getInputStream().readNBytes(12), StandardCharsets.US_ASCII);
            if (status.length() < 12) throw new IOException("closed: " + status);
            return Integer.parseInt(status.substring(9, 12));
        }
    }

    /** True while the server keeps the connection: a read neither ends nor fails. */
    private static boolean open(Socket socket) {
        try {
            socket.setSoTimeout(50);
            return socket.getInputStream().read() != -1;
        } catch (SocketTimeoutException waiting) {
            return true;
        } catch (IOException closed) {
            return false;
        }
    }
}
