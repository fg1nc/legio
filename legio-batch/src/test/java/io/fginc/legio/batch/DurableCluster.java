package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.assertEquals;

import app.pricing.Position;
import io.fginc.legio.ClusterJobs;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.LegioNode;
import io.fginc.legio.PersistenceInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.TestCrash;
import io.fginc.legio.TestPorts;
import io.fginc.legio.Topology;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.UnaryOperator;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/// Three voters on disk, and the application they compute.
@Timeout(180)
abstract class DurableCluster {
    static final Batch.Credits CREDITS = new Batch.Credits(2, 1000000, 100000);
    static final List<String> VOTERS = List.of("A", "B", "C");

    final String cluster = UUID.randomUUID().toString();
    final List<LegioNode> nodes = new ArrayList<>();
    int[] ports;
    /// Prefix of the data directories: another one gives machines without any data.
    String home = "";

    @TempDir
    Path tmp;

    @BeforeEach
    void reservePorts() throws Exception {
        ports = TestPorts.free(3);
    }

    @AfterEach
    void stop() {
        nodes.forEach(LegioNode::close);
    }

    LegioNode start(String name, UnaryOperator<LegioConfig.Builder> settings) {
        return start(name, settings, member -> {});
    }

    LegioNode start(
            String name,
            UnaryOperator<LegioConfig.Builder> settings,
            java.util.function.Consumer<LegioNode> beforeJoin) {
        var config = LegioConfig.builder()
                .service(Batch.COORDINATION)
                .clusterName(cluster)
                .nodeId(name)
                .cpVoters("A", "B", "C")
                .partitionCount(7)
                .taskConcurrency(2)
                .port(ports[VOTERS.indexOf(name)])
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .dataDir(tmp.resolve(home + name))
                .topology(Topology.of("", "machine-" + name))
                .registerType(Position.class, 100)
                .persistentMaps("objects*", "results*")
                .persistenceSync(PersistenceSync.ALWAYS);
        for (int port : ports) config.seeds("127.0.0.1:" + port);
        var node = TestCrash.restart(settings.apply(config).build(), beforeJoin);
        nodes.add(node);
        return node;
    }

    LegioNode startAll() throws Exception {
        for (String name : VOTERS) start(name, config -> config);
        awaitCopies();
        return nodes.getFirst();
    }

    /// Until every copy is complete: a request that needs two copies is refused before.
    void awaitCopies() throws Exception {
        awaitMembers();
        await(
                "copies",
                () -> nodes.stream()
                        .allMatch(node -> node.persistence().phase() == PersistenceInfo.Phase.SERVING
                                && node.info().redundancy() == Redundancy.SAFE));
    }

    void awaitMembers() throws Exception {
        await(
                "members",
                () -> nodes.stream()
                        .allMatch(node -> node.isReady() && node.members().size() == nodes.size()));
    }

    static void await(String what, Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!condition.call()) {
            if (System.nanoTime() > deadline) throw new AssertionError("Timed out waiting for " + what);
            Thread.sleep(20);
        }
    }

    Path jar(String name, Map<String, byte[]> files) throws Exception {
        Path jar = tmp.resolve(name);
        try (var out = new ZipOutputStream(Files.newOutputStream(jar))) {
            for (var file : files.entrySet()) {
                out.putNextEntry(new ZipEntry(file.getKey()));
                out.write(file.getValue());
            }
        }
        return jar;
    }

    Path classes(String name, Class<?>... types) throws Exception {
        var files = new HashMap<String, byte[]>();
        for (var type : types) {
            String path = type.getName().replace('.', '/') + ".class";
            try (var in = type.getClassLoader().getResourceAsStream(path)) {
                files.put(path, in.readAllBytes());
            }
        }
        return jar(name, files);
    }

    Path rate(String name, String percent) throws Exception {
        return jar(name, Map.of("app/pricing/rate.txt", percent.getBytes(StandardCharsets.UTF_8)));
    }

    static void load(LegioNode node) {
        var positions = node.<String, Position>memberMap("positions");
        for (int i = 0; i < 10; i++) positions.put("p" + i, new Position("book", 1000L * (i + 1)));
    }

    static ClusterJobs.Status finished(LegioNode node, String id) throws Exception {
        await("end of " + id, () -> node.jobs().status(id).state().terminal());
        return node.jobs().status(id);
    }

    static void assertResults(LegioNode node, long from, long to, long factor) {
        var rows = node.<Long, Batch.Result<Long>>memberMap("results");
        for (long i = from; i < to; i++) {
            assertEquals(new Batch.Value<>(i, 1000 * (i % 10 + 1) * factor), rows.get(i));
        }
    }

    void awaitJob(String id) throws Exception {
        var node = nodes.getFirst();
        await("return of " + id, () -> node.jobs().status(id) != null);
    }
}
