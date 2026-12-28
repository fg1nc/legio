package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TestPorts;
import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Four server processes with a small heap and the default settings, sent more files than they can hold. */
class FileStorageFullTest {

    private static final int NODES = 4;
    private static final int FILES = 20;
    private static final int FILE_BYTES = 16 << 20;
    private static final String HEAP = "-Xmx192m";

    @TempDir
    Path dir;

    private final List<Process> servers = new ArrayList<>();
    private final HttpClient http = HttpClient.newHttpClient();

    @AfterEach
    void stopServers() throws InterruptedException {
        for (Process server : servers) {
            server.destroyForcibly().waitFor();
        }
    }

    @Test
    void uploadsPastTheHeapAreRefusedAndNoNodeRunsOutOfMemory() throws Exception {
        int[] ports = TestPorts.free(2 * NODES);
        int[] httpPorts = Arrays.copyOfRange(ports, NODES, 2 * NODES);
        String seeds = Arrays.stream(ports)
                .limit(NODES)
                .mapToObj(p -> "127.0.0.1:" + p)
                .collect(Collectors.joining(","));
        String cluster = "full-" + UUID.randomUUID();
        for (int i = 0; i < NODES; i++) {
            servers.add(startServer(i, cluster, ports[i], httpPorts[i], seeds));
        }
        for (int port : httpPorts) {
            awaitMembers(port);
        }

        int stored = 0;
        int refused = 0;
        for (int i = 0; i < FILES; i++) {
            HttpResponse<String> answer = http.send(
                    request(httpPorts[0], "/file-ops/upload?tree=docs&path=f" + i)
                            .PUT(HttpRequest.BodyPublishers.ofByteArray(content(i)))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            if (answer.statusCode() == 200) {
                stored++;
            } else {
                assertEquals(507, answer.statusCode(), answer.body());
                assertTrue(answer.body().contains("LEGIO_FILES_MAX_BYTES"), answer.body());
                refused++;
            }
        }

        assertTrue(stored > 0, "the first files fit");
        assertTrue(refused > 0, "the last ones do not");
        for (int i = 0; i < NODES; i++) {
            assertTrue(servers.get(i).isAlive(), "node " + i + " runs");
            assertFalse(Files.readString(log(i)).contains("OutOfMemoryError"), "node " + i + " kept enough memory");
        }
        HttpResponse<byte[]> first = http.send(
                request(httpPorts[NODES - 1], "/api/files/docs/download?path=f0")
                        .build(),
                HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(200, first.statusCode());
        assertArrayEquals(content(0), first.body());
    }

    /** Different bytes for each file: equal blocks would be stored once. */
    private static byte[] content(int seed) {
        byte[] bytes = new byte[FILE_BYTES];
        new Random(seed).nextBytes(bytes);
        return bytes;
    }

    private static HttpRequest.Builder request(int port, String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofMinutes(1));
    }

    private Path log(int node) {
        return dir.resolve("node-" + node + ".log");
    }

    private void awaitMembers(int port) throws IOException, InterruptedException {
        long deadline = System.nanoTime() + Duration.ofMinutes(1).toNanos();
        String last = "";
        while (System.nanoTime() < deadline) {
            try {
                last = http.send(request(port, "/members").build(), HttpResponse.BodyHandlers.ofString())
                        .body();
                if (last.split("127\\.0\\.0\\.1:", -1).length > NODES) {
                    return;
                }
            } catch (ConnectException notYet) {
                last = notYet.toString();
            }
            Thread.sleep(100);
        }
        throw new AssertionError("port " + port + " does not see " + NODES + " members: " + last);
    }

    private Process startServer(int node, String cluster, int port, int httpPort, String seeds) throws IOException {
        ProcessBuilder builder = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        HEAP,
                        "-cp",
                        System.getProperty("java.class.path"),
                        LegioServer.class.getName())
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(log(node).toFile());
        Map<String, String> env = builder.environment();
        env.keySet().removeIf(k -> k.startsWith("LEGIO_"));
        env.put("LEGIO_CLUSTER_NAME", cluster);
        env.put("LEGIO_BIND_ADDRESS", "127.0.0.1");
        env.put("LEGIO_PUBLIC_ADDRESS", "127.0.0.1");
        env.put("LEGIO_PORT", Integer.toString(port));
        env.put("LEGIO_SEEDS", seeds);
        env.put("LEGIO_MULTICAST", "false");
        env.put("LEGIO_PERSIST_IDENTITY", "false");
        env.put("LEGIO_BANNER", "false");
        env.put("LEGIO_HTTP_PORT", Integer.toString(httpPort));
        env.put("LEGIO_JMX", "false");
        env.put("LEGIO_LOG_COLOR", "never");
        return builder.start();
    }
}
