package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TestPorts;
import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The compute commands with a real {@code legio-server} as data member, started in a JVM of its own
 * on the server's class path: it has the core but none of the console's classes. The console must
 * ship its tasks; a task it does not ship fails there with {@link ClassNotFoundException}.
 */
class ServerMemberTest {

    private static final int ORDERS = 1_000;
    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    @TempDir
    Path dir;

    private Process server;
    private final List<LegioNode> started = new ArrayList<>();

    @AfterEach
    void stop() throws InterruptedException {
        if (server != null) {
            server.destroy(); // SIGTERM: the server leaves the cluster gracefully
            if (!server.waitFor(TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
                server.destroyForcibly();
            }
        }
        started.forEach(LegioNode::shutdown);
    }

    @Test
    void computeCommandsRunOnALegioServerWithoutTheConsoleClasses() throws Exception {
        String classPath = System.getProperty("legio.console.test.server-classpath");
        assertTrue(classPath != null && !classPath.isBlank(), "legio.console.test.server-classpath is not set");
        assertFalse(
                Arrays.stream(classPath.split(File.pathSeparator))
                        .anyMatch(e -> Path.of(e).getFileName().toString().startsWith("legio-console")),
                "the server's class path must not hold the console: " + classPath);

        int[] ports = TestPorts.free(4);
        String cluster = "server-member-" + UUID.randomUUID();
        LegioNode console = start(cluster, false, ports[0], ports[1]);
        LegioNode lite = start(cluster, true, ports[2], ports[0], ports[1]);
        server = startServer(classPath, cluster, ports[1], ports[3], ports[0]);
        await(
                "the server to join",
                () -> started.stream()
                        .allMatch(l -> l.isReady()
                                && l.members().size() == 3
                                && l.serviceDirectory()
                                                .targets(io.fginc.legio.ClusterExecutor.SERVICE)
                                                .size()
                                        == 2));
        Member serverMember = console.members().stream()
                .filter(m -> !m.equals(console.localMember()) && !m.equals(lite.localMember()))
                .findFirst()
                .orElseThrow();

        await(
                "the launcher type even with the web UI disabled",
                () -> console.info().members().stream()
                        .anyMatch(m -> m.member().equals(serverMember)
                                && "Server".equals(m.attributes().get("legio.type"))));

        // The isolation is real: a task of the console that is not shipped cannot run on the server.
        ExecutionException unshipped = assertThrows(
                ExecutionException.class,
                () -> console.executor()
                        .submitToMember(serverMember, ComputeTasks.nodeTask("cities", "orders"))
                        .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS));
        assertInstanceOf(ClassNotFoundException.class, unshipped.getCause(), unshipped.toString());

        Captured out = new Captured();
        ConsoleShell onConsole = out.compute(console);
        Captured outLite = new Captured();
        ConsoleShell onLite = outLite.compute(lite);

        onConsole.execute("fill " + ORDERS);
        assertTrue(out.last().startsWith("1,000 orders written to map orders in "), out.last());
        BigDecimal sum = OrderGenerator.generate(ORDERS, ComputeCommands.DEFAULT_SEED).stream()
                .map(Order::amount)
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        // total: partitions computed on the server too, one share line per data member.
        for (Captured captured : List.of(out, outLite)) {
            captured.clear();
            (captured == out ? onConsole : onLite).execute("total");
            List<String> total = captured.lines();
            assertEquals(3, total.size(), String.join("\n", total));
            assertTrue(
                    total.get(0).startsWith("total: 1,000 orders, " + ComputeCommands.euros(sum) + " EUR, "),
                    total.get(0));
            assertTrue(total.get(0).contains(" partitions computed on 2 data members"), total.get(0));
            assertTrue(total.stream().anyMatch(l -> l.startsWith("  " + serverMember + ": ")), total.toString());
        }

        // top: the per-city maps come back from the server.
        out.clear();
        onConsole.execute("top 3");
        assertEquals(4, out.lines().size(), String.join("\n", out.lines()));
        assertTrue(out.lines().get(0).startsWith("top 3 of "), out.lines().get(0));

        // where: a key whose primary is the server.
        Map<String, String> cities = console.memberMap("cities");
        String onServer = null;
        for (int i = 0; onServer == null; i++) {
            cities.put("key-" + i, "value-" + i);
            if (!console.memberMap("cities").localKeySet().contains("key-" + i)) {
                onServer = "key-" + i;
            }
        }
        onConsole.execute("where cities " + onServer);
        assertTrue(out.last().startsWith(onServer + " is on " + serverMember + ": read there"), out.last());

        // nodes: a line for every executor, excluding the lite console.
        outLite.clear();
        onLite.execute("nodes");
        List<String> nodes = outLite.lines();
        assertEquals(2, nodes.size(), String.join("\n", nodes));
        assertTrue(nodes.stream().anyMatch(l -> l.startsWith(serverMember + ": ")), nodes.toString());
        assertTrue(nodes.stream().anyMatch(l -> l.startsWith(console.localMember() + ": ")), nodes.toString());
        assertTrue(server.isAlive(), "the server still runs");
    }

    /**
     * The full-screen console of a node whose only other member is a {@code legio-server}: the
     * server's SWIM state and partitions in the panels, the console's tasks deployed to it.
     */
    @Test
    void fullScreenShowsALegioServerMember() throws Exception {
        String classPath = System.getProperty("legio.console.test.server-classpath");
        assertTrue(classPath != null && !classPath.isBlank(), "legio.console.test.server-classpath is not set");
        Path logFile = dir.resolve("legio-console.log");
        ConsoleLogs logs = ConsoleLogs.install(logFile, line -> {}, false);
        try {
            int[] ports = TestPorts.free(3);
            String cluster = "server-tui-" + UUID.randomUUID();
            LegioNode console = start(cluster, false, ports[0], ports[1]);
            server = startServer(classPath, cluster, ports[1], ports[2], ports[0]);
            await(
                    "the server to join",
                    () -> console.isReady() && console.members().size() == 2);
            Member serverMember = console.members().stream()
                    .filter(m -> !m.equals(console.localMember()))
                    .findFirst()
                    .orElseThrow();
            String address = serverMember.host() + ":" + serverMember.port();
            try (VirtualScreen screen =
                    new VirtualScreen(console, logs, logFile, dir.resolve(".legio_history"), 120, 36)) {
                screen.start();
                screen.await(
                        "the server, alive and holding partitions",
                        s -> s.stream().anyMatch(l -> l.matches(".*" + address + " +ALIVE +data +[1-9]\\d* .*")));
                screen.awaitText("redundancy SAFE");
                screen.awaitText("2 members");

                screen.type("fill 200\r");
                screen.awaitText("200 orders written to map orders");
                screen.type("total\r");
                screen.awaitText("total: 200 orders");
                screen.awaitText("legio-console-");
                screen.await("the orders map", s -> s.stream().anyMatch(l -> l.matches(".*orders +200 .*")));
                screen.type("queue offer jobs build --capacity 10\r");
                screen.awaitText("queue jobs: 1/10");

                screen.type("\004"); // Ctrl-D on the empty command line
                screen.awaitExit();
            }
            assertTrue(server.isAlive(), "the server still runs");
        } finally {
            ((ch.qos.logback.classic.LoggerContext) org.slf4j.LoggerFactory.getILoggerFactory()).reset();
        }
    }

    private Process startServer(String classPath, String cluster, int port, int httpPort, int seed) throws IOException {
        Path log = dir.resolve("legio-server.log");
        ProcessBuilder builder = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-XX:TieredStopAtLevel=1",
                        "-cp",
                        classPath,
                        "io.fginc.legio.server.LegioServer")
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(log.toFile());
        Map<String, String> env = builder.environment();
        env.keySet().removeIf(k -> k.startsWith("LEGIO_"));
        env.put("LEGIO_CLUSTER_NAME", cluster);
        env.put("LEGIO_BIND_ADDRESS", "127.0.0.1");
        env.put("LEGIO_PUBLIC_ADDRESS", "127.0.0.1");
        env.put("LEGIO_PORT", Integer.toString(port));
        env.put("LEGIO_SEEDS", "127.0.0.1:" + seed);
        env.put("LEGIO_MULTICAST", "false");
        env.put("LEGIO_PERSIST_IDENTITY", "false");
        env.put("LEGIO_BANNER", "false");
        env.put("LEGIO_HTTP_PORT", Integer.toString(httpPort));
        env.put("LEGIO_UI", "false");
        env.put("LEGIO_JMX", "false");
        env.put("LEGIO_LOG_COLOR", "never");
        return builder.start();
    }

    private LegioNode start(String cluster, boolean lite, int port, int... seeds) {
        LegioConfig.Builder b = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .computeWorker(!lite)
                .liteMember(lite);
        for (int s : seeds) {
            b.seeds("127.0.0.1:" + s);
        }
        LegioNode legio = LegioNode.start(b.build());
        started.add(legio);
        return legio;
    }

    private void await(String what, BooleanSupplier condition) throws IOException, InterruptedException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!condition.getAsBoolean()) {
            if (!server.isAlive() || System.nanoTime() > deadline) {
                fail("timed out waiting for " + what + (server.isAlive() ? "" : ": the server exited") + "; its log:\n"
                        + Files.readString(dir.resolve("legio-server.log")));
            }
            Thread.sleep(50);
        }
    }
}
