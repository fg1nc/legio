package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Compute.Aggregate;
import io.fginc.legio.api.Compute.Destination;
import io.fginc.legio.api.Compute.Query;
import io.fginc.legio.api.Compute.Target;
import io.fginc.legio.api.Compute.Task;
import io.fginc.legio.nuntius.Nuntius;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * What Community promises on its own: compute, read, export and recover on real servers that hold nothing
 * but the distribution, with no extension, account or licence to set.
 */
@Timeout(180)
class CommunityProcessTest {
    // Chosen by the operator of the cluster, and known to nobody else.
    private static final String TOKEN = "community-operator-credential";
    private static final Task TASK = new Task("community", "example.MemberName");

    private final List<Process> servers = new ArrayList<>();
    private final Map<String, String> orders = new TreeMap<>();

    @TempDir
    Path dir;

    @BeforeEach
    void orders() {
        for (int i = 0; i < 500; i++) orders.put("order-" + i, i % 5 == 0 ? "Lyon" : "Paris");
    }

    @AfterEach
    void kill() throws InterruptedException {
        for (Process server : servers) server.destroyForcibly().waitFor();
        servers.clear();
    }

    @Test
    void aClusterComputesReadsExportsAndRecoversOnItsOwn() throws Exception {
        try (var client = start("first")) {
            String output = Files.readString(log(0));
            assertTrue(output.contains("   binary     "), output);
            assertTrue(output.contains("   memory     "), output);
            assertTrue(output.contains("--multicast=false"), output);
            assertFalse(output.contains(TOKEN));
            orders.forEach(client.map("orders")::put);

            assertTrue(client.admin().deploy(TASK.application(), application()));
            var answers = client.compute().execute(TASK, new Destination(Target.ALL, null, null, null));
            assertEquals(2, answers.stream().map(a -> a.value()).distinct().count(), "one result per server");
            var perCity = new Query("orders", "*", List.of(), Aggregate.COUNT, null, "this");
            var counts = client.compute().query(perCity, null, 10).rows().stream()
                    .collect(Collectors.toMap(
                            row -> row.values().getFirst().value(),
                            row -> row.values().getLast().value()));
            assertEquals(Map.of("Lyon", "100", "Paris", "400"), counts);

            assertEquals(orders, export(client));
            Path report = Files.writeString(dir.resolve("report.csv"), "Lyon;100\nParis;400\n");
            Path copy = dir.resolve("copy.csv");
            client.files("reports").upload("/cities.csv", report);
            client.files("reports").download("/cities.csv", copy);
            assertEquals(-1, Files.mismatch(report, copy));

            assertEquals(500, client.admin().backupMaps("nightly").entries());
        }
        kill(); // every server at once, without a clean stop

        try (var client = start("first")) {
            assertEquals(orders, export(client), "recovered from the disks");
        }
        kill();

        try (var client = start("second")) {
            assertTrue(export(client).isEmpty(), "new disks");
            assertEquals(500, client.admin().restoreMaps("nightly").entries());
            assertEquals(orders, export(client), "recovered from the backup alone");
        }
    }

    /** Two servers of a cluster, on the disks of that name. */
    private Nuntius start(String cluster) throws Exception {
        int[] ports = TestPorts.free(4);
        String seeds = "127.0.0.1:" + ports[0] + ",127.0.0.1:" + ports[1];
        for (int i = 0; i < 2; i++) {
            var builder = new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java")
                                    .toString(),
                            "-cp",
                            System.getProperty("legio.server.test.runtime"),
                            LegioServer.class.getName(),
                            "--cluster-name=" + cluster + "-" + ports[0],
                            "--multicast=false",
                            "--bind-address=127.0.0.1",
                            "--public-address=127.0.0.1",
                            "--seeds=" + seeds,
                            "--port=" + ports[i],
                            "--http-port=" + ports[2 + i],
                            "--persistent-maps=orders",
                            "--data-dir=" + dir.resolve(cluster + "-" + i),
                            "--backup-dir=" + dir.resolve("backups"))
                    .directory(dir.toFile())
                    .redirectErrorStream(true)
                    .redirectOutput(log(i).toFile());
            builder.environment().keySet().removeIf(name -> name.startsWith("LEGIO_") || name.startsWith("JAVA_"));
            builder.environment().put("LEGIO_HTTP_TOKEN", TOKEN);
            servers.add(builder.start());
        }
        var client = Nuntius.connect(URI.create("http://127.0.0.1:" + ports[2]), TOKEN);
        for (int i = 0; i < 2; i++) awaitReady(ports[2 + i]);
        for (int i = 0; i < 1_500 && client.observe().clusterInfo().members().size() < 2; i++) Thread.sleep(20);
        assertEquals(2, client.observe().clusterInfo().members().size(), this::logs);
        return client;
    }

    private void awaitReady(int port) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health/ready"))
                .build();
        try (var http = HttpClient.newHttpClient()) {
            for (int i = 0; i < 3_000; i++) {
                assertTrue(servers.stream().allMatch(Process::isAlive), this::logs);
                try {
                    if (http.send(request, HttpResponse.BodyHandlers.discarding())
                                    .statusCode()
                            == 200) return;
                } catch (IOException starting) {
                    // not bound yet
                }
                Thread.sleep(20);
            }
        }
        throw new AssertionError(logs());
    }

    /** The whole map, page by page, as a user takes the data out. */
    private static Map<String, String> export(Nuntius client) {
        var entries = new TreeMap<String, String>();
        String cursor = null;
        do {
            var page = client.map("orders").page(cursor, 64);
            for (var entry : page.items()) assertFalse(entries.containsKey(entry.getKey()));
            page.items().forEach(entry -> entries.put(entry.getKey(), entry.getValue()));
            cursor = page.next();
        } while (cursor != null);
        return entries;
    }

    private Path application() throws IOException {
        Path jar = dir.resolve("community.jar");
        try (var out = new JarOutputStream(Files.newOutputStream(jar));
                var in = example.MemberName.class.getResourceAsStream("/example/MemberName.class")) {
            out.putNextEntry(new JarEntry("example/MemberName.class"));
            in.transferTo(out);
        }
        return jar;
    }

    private Path log(int server) {
        return dir.resolve("server-" + server + ".log");
    }

    private String logs() {
        try {
            return Files.readString(log(0)) + Files.readString(log(1));
        } catch (IOException e) {
            return e.toString();
        }
    }
}
