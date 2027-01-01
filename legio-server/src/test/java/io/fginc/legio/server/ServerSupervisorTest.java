package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.TestPorts;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Exercise the actual parent, child, operator API, durable marker and exit codes together. */
class ServerSupervisorTest {
    private static final String TOKEN = "test-operator-credential";
    private final String cluster = "maintenance-" + UUID.randomUUID();
    private URI base;
    private HttpClient client;

    @Test
    void guardedRestartAndUnexpectedExitDifferFromStop(@TempDir Path dir) throws Exception {
        int[] ports = TestPorts.free(4);
        base = URI.create("http://127.0.0.1:" + ports[3]);
        Path log = dir.resolve("server.log");
        try (var a = peer(ports[0], ports[0]);
                var b = peer(ports[1], ports[0]);
                var http = HttpClient.newHttpClient()) {
            assertTrue(a.isReady() && b.isReady());
            client = http;
            Process parent = supervise(ports, dir, log, "");
            try {
                String original = await("ACTIVE", null);
                // On Windows a console host is a child too.
                ProcessHandle first = parent.children()
                        .filter(child -> !child.info().command().orElse("").endsWith("conhost.exe"))
                        .findFirst()
                        .orElseThrow();
                assertTrue(first.destroyForcibly());
                String target = await("ACTIVE", original);
                await("DRAINING", "start", target);
                assertEquals(503, get("/health/ready").statusCode());
                assertEquals(200, get("/health/live").statusCode());
                assertEquals(503, put("/maps/orders/k").statusCode());
                assertEquals(503, put("/v1/maps/orders/entries/k").statusCode());
                await("READY", null);
                assertEquals(200, change("restart", target).statusCode());
                String next = await("BLOCKED", target);
                assertEquals(original.split("@")[0], next.split("@")[0]);
                assertEquals(409, change("resume", target).statusCode());
                assertEquals(200, change("resume", next).statusCode());
                await("DRAINING", "start", next);
                await("READY", null);
                assertEquals(200, change("stop", next).statusCode());
                assertTrue(parent.waitFor(20, TimeUnit.SECONDS));
                assertEquals(0, parent.exitValue());
            } catch (Exception | AssertionError error) {
                throw new AssertionError(Files.readString(log), error);
            } finally {
                kill(parent);
            }
        }
    }

    @Test
    void aRestartTakesAnotherHeapAndGivesUpOneThatDoesNotStart(@TempDir Path dir) throws Exception {
        int[] ports = TestPorts.free(4);
        base = URI.create("http://127.0.0.1:" + ports[3]);
        Path log = dir.resolve("server.log"), kept = dir.resolve("node").resolve("server.heap");
        // No JVM starts with a maximum heap below its initial one.
        String jvm = "-Xms200m -Xmx256m";
        try (var a = peer(ports[0], ports[0]);
                var b = peer(ports[1], ports[0]);
                var http = HttpClient.newHttpClient()) {
            assertTrue(a.isReady() && b.isReady());
            client = http;
            Process parent = supervise(ports, dir, log, jvm);
            try {
                String first = await("ACTIVE", null);
                assertEquals(256, heap(a, first));
                await("DRAINING", "start", first);
                await("READY", null);
                for (String refused : List.of("", "8", "64m", "9999999g", "320m%20-XX:%2BUseZGC"))
                    assertEquals(409, change("restart&heap=" + refused, first).statusCode(), refused);
                assertEquals(400, change("stop&heap=320m", first).statusCode());
                assertEquals(first, await("READY", null), "a refused size stops nothing");

                assertEquals(200, change("restart&heap=320M", first).statusCode());
                String second = await("BLOCKED", first);
                assertEquals(320, heap(a, second));
                awaitContent(kept, "320m");

                assertEquals(200, change("resume", second).statusCode());
                await("DRAINING", "start", second);
                await("READY", null);
                assertEquals(200, change("restart&heap=128m", second).statusCode());
                String third = await("BLOCKED", second);
                assertEquals(320, heap(a, third), "the previous size is back");
                assertEquals("128m", attributes(a, third).get("legio.heap.refused"));
                assertEquals("320m", Files.readString(kept));

                assertEquals(200, change("resume", third).statusCode());
                await("DRAINING", "start", third);
                await("READY", null);
                assertEquals(200, change("stop", third).statusCode());
                assertTrue(parent.waitFor(20, TimeUnit.SECONDS));
                parent = supervise(ports, dir, log, jvm);
                String fourth = await("BLOCKED", third);
                assertEquals(320, heap(a, fourth), "another supervisor finds the size in the data directory");
                assertNull(attributes(a, fourth).get("legio.heap.refused"));
                assertEquals(200, change("resume", fourth).statusCode());
            } catch (Exception | AssertionError error) {
                throw new AssertionError(Files.readString(log), error);
            } finally {
                kill(parent);
            }
        }
    }

    private Process supervise(int[] ports, Path dir, Path log, String jvm) throws IOException {
        var builder = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                LegioServer.class.getName(),
                "--supervise",
                "--bind-address=127.0.0.1",
                "--public-address=127.0.0.1",
                "--multicast=false",
                "--port=" + ports[2],
                "--http-port=" + ports[3],
                "--seeds=127.0.0.1:" + ports[0],
                "--cluster-name=" + cluster,
                "--partition-count=31",
                "--data-dir=" + dir.resolve("node"));
        builder.environment().keySet().removeIf(k -> k.startsWith("LEGIO_"));
        builder.environment().put("LEGIO_HTTP_TOKEN", TOKEN);
        if (!jvm.isEmpty()) builder.environment().put("JAVA_TOOL_OPTIONS", jvm);
        return builder.redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()))
                .start();
    }

    private static void kill(Process parent) throws InterruptedException {
        var children = parent.children().toList();
        parent.destroy();
        if (!parent.waitFor(10, TimeUnit.SECONDS)) parent.destroyForcibly();
        children.forEach(ProcessHandle::destroyForcibly);
    }

    /** The attributes of this start of the server, once a peer sees its heap. */
    private static Map<String, String> attributes(LegioNode peer, String server) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < end) {
            for (MemberInfo m : peer.info().members())
                if (server.equals(m.member().uuid() + "@" + m.generation())
                        && m.attributes().containsKey("legio.heap")) return m.attributes();
            Thread.sleep(50);
        }
        return fail("No heap published by " + server);
    }

    /** Maximum heap of this start of the server, in MiB. */
    private static long heap(LegioNode peer, String server) throws InterruptedException {
        return Long.parseLong(attributes(peer, server).get("legio.heap")) >> 20;
    }

    private LegioNode peer(int port, int seed) {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .multicast(false)
                .persistIdentity(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .partitionCount(31)
                .seeds("127.0.0.1:" + seed)
                .build());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return client.send(
                HttpRequest.newBuilder(base.resolve(path))
                        .timeout(Duration.ofSeconds(5))
                        .header("Authorization", "Bearer " + TOKEN)
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> put(String path) throws Exception {
        return client.send(
                HttpRequest.newBuilder(base.resolve(path))
                        .timeout(Duration.ofSeconds(15))
                        .header("Authorization", "Bearer " + TOKEN)
                        .PUT(HttpRequest.BodyPublishers.noBody())
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> change(String action, String key) throws Exception {
        return put("/cluster/maintenance?format=text&key=" + key + "&value=" + action);
    }

    /** The server keeps its size just after its API first answers. */
    private static void awaitContent(Path file, String expected) throws Exception {
        long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!Files.exists(file) && System.nanoTime() < end) Thread.sleep(20);
        assertEquals(expected, Files.readString(file));
    }

    private String await(String phase, String previous) throws Exception {
        return await(phase, null, previous);
    }

    private String await(String phase, String action, String previous) throws Exception {
        long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        String last = "";
        do {
            try {
                var response = action == null ? get("/cluster/maintenance?format=text") : change(action, previous);
                last = response.body();
                if (response.statusCode() == 200) {
                    var fields = last.split(" ");
                    var key = fields[0] + "@" + fields[1];
                    if (fields[2].equals(phase) && (action != null || !key.equals(previous))) return key;
                }
            } catch (IOException unavailable) {
                last = unavailable.toString();
            }
            Thread.sleep(100);
        } while (System.nanoTime() < end);
        return fail("Expected " + phase + ", last response " + last);
    }
}
