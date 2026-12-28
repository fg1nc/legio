package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterJobs;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.batch.Batch;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Server processes configured by {@code LEGIO_CP_VOTERS} alone hand a batch over to each other. */
@Timeout(180)
class BatchCoordinationTest {
    private static final List<String> VOTERS = List.of("A", "B", "C");
    private static final int SEGMENT = 256;

    @TempDir
    Path dir;

    private final Map<String, Process> servers = new HashMap<>();

    /** Notes each index it starts in {@code calls}; past the first segment, waits for the file {@code gate}. */
    private record Gated(String calls, String gate) implements Batch.Function<Long> {
        @Override
        public Long apply(long index) throws Exception {
            Files.createFile(Path.of(calls, index + "-" + UUID.randomUUID()));
            while (index >= SEGMENT && !Files.exists(Path.of(gate))) Thread.sleep(20);
            return index * index;
        }
    }

    @AfterEach
    void stopServers() throws InterruptedException {
        for (Process server : servers.values()) server.destroyForcibly().waitFor();
    }

    @Test
    void anotherServerFinishesTheBatchOfALostCoordinator() throws Exception {
        String cluster = "batch-" + UUID.randomUUID();
        int[] ports = TestPorts.free(4);
        for (int i = 0; i < 3; i++) servers.put(VOTERS.get(i), startServer(cluster, VOTERS.get(i), ports, i));
        Path calls = Files.createDirectory(dir.resolve("calls"));
        Path gate = dir.resolve("gate");
        try (var client = join(cluster, ports)) {
            await("four members", () -> client.isReady() && client.members().size() == 4);
            var job = new Batch<>(0, SEGMENT + 20, new Gated(calls.toString(), gate.toString()))
                    .coordinated(new Batch.Credits(2, 1_000_000, 100_000), "output", "pages");
            client.jobs().submitDetached("job", job);
            await("second segment", () -> count(calls, SEGMENT) > 0);

            String coordinator = client.jobs().status("job").owner();
            assertTrue(servers.containsKey(coordinator), () -> "a server runs the batch, not " + coordinator);
            servers.get(coordinator).destroyForcibly().waitFor();
            Files.createFile(gate);

            await("end of the batch", () -> client.jobs().status("job").state().terminal());
            var status = client.jobs().status("job");
            assertEquals(ClusterJobs.State.SUCCEEDED, status.state(), status.error());
            var rows = client.<Long, Batch.Result<Long>>memberMap("output");
            for (long i = 0; i < SEGMENT + 20; i++) assertEquals(new Batch.Value<>(i, i * i), rows.get(i));
            assertEquals(SEGMENT, count(calls, 0) - count(calls, SEGMENT), "the first segment is not computed again");
        }
    }

    /** Calls noted for the indices from {@code first} on. */
    private static long count(Path calls, int first) throws IOException {
        try (var files = Files.list(calls)) {
            return files.map(file -> file.getFileName().toString())
                    .filter(name -> Integer.parseInt(name.substring(0, name.indexOf('-'))) >= first)
                    .count();
        }
    }

    private void await(String what, Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!condition.call()) {
            for (String name : VOTERS) {
                if (!servers.get(name).isAlive() && what.equals("four members")) {
                    throw new AssertionError(name + " stopped: " + Files.readString(log(name)));
                }
            }
            if (System.nanoTime() > deadline) throw new AssertionError("Timed out waiting for " + what);
            Thread.sleep(50);
        }
    }

    private static LegioNode join(String cluster, int[] ports) {
        var config = LegioConfig.builder()
                .service(Batch.COORDINATION)
                .clusterName(cluster)
                .nodeId("client")
                .liteMember(true)
                .cpVoters(VOTERS.toArray(String[]::new))
                .port(ports[3])
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
        for (int port : ports) config.seeds("127.0.0.1:" + port);
        return LegioNode.start(config.build());
    }

    private Path log(String name) {
        return dir.resolve(name + ".log");
    }

    private Process startServer(String cluster, String name, int[] ports, int index) throws IOException {
        ProcessBuilder builder = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        System.getProperty("java.class.path"),
                        LegioServer.class.getName())
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(log(name).toFile());
        Map<String, String> env = builder.environment();
        env.keySet().removeIf(k -> k.startsWith("LEGIO_"));
        env.put("LEGIO_CLUSTER_NAME", cluster);
        env.put("LEGIO_NODE_ID", name);
        env.put("LEGIO_CP_VOTERS", String.join(",", VOTERS));
        env.put("LEGIO_BIND_ADDRESS", "127.0.0.1");
        env.put("LEGIO_PUBLIC_ADDRESS", "127.0.0.1");
        env.put("LEGIO_PORT", Integer.toString(ports[index]));
        env.put("LEGIO_SEEDS", "127.0.0.1:" + ports[0] + ",127.0.0.1:" + ports[1] + ",127.0.0.1:" + ports[2]);
        env.put("LEGIO_MULTICAST", "false");
        env.put("LEGIO_BANNER", "false");
        env.put("LEGIO_HTTP_PORT", "0");
        env.put("LEGIO_LOG_COLOR", "never");
        return builder.start();
    }
}
