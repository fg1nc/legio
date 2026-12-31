package io.fginc.legio.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;

import app.flow.Above;
import app.flow.Amount;
import app.flow.Both;
import app.flow.Broken;
import app.flow.Calls;
import app.flow.Converted;
import app.flow.Desk;
import app.flow.FileRate;
import app.flow.Gap;
import app.flow.Joined;
import app.flow.Lines;
import app.flow.Position;
import app.flow.Rate;
import app.flow.Read;
import app.flow.Stamped;
import app.flow.Sum;
import app.flow.Tens;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.LegioNode;
import io.fginc.legio.PersistenceInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.TestCrash;
import io.fginc.legio.TestPorts;
import io.fginc.legio.Topology;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.workflow.WorkflowStatus.State;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/// Three voters on disk that run workflows, and the application they compute.
@Timeout(240)
abstract class WorkflowCluster {
    static final Batch.Credits CREDITS = new Batch.Credits(2, 1_000_000, 100_000);
    static final List<String> VOTERS = List.of("A", "B", "C");
    static final long NEVER = Long.MAX_VALUE;

    private static final List<Class<?>> CODE = List.of(
            Above.class,
            Amount.class,
            Both.class,
            Broken.class,
            Calls.class,
            Converted.class,
            Desk.class,
            FileRate.class,
            Gap.class,
            Joined.class,
            Lines.class,
            Position.class,
            Rate.class,
            Read.class,
            Read.Line.class,
            Read.Lines.class,
            Stamped.class,
            Sum.class,
            Tens.class);

    private final String cluster = UUID.randomUUID().toString();
    final List<LegioNode> nodes = new ArrayList<>();
    private int[] ports;
    String calls;
    /// Tasks a member runs at once. Freezing and publishing a map need one of these places on each member, which
    /// blocked indices keep.
    int slots = 4;
    /// Set to another prefix, it gives blank disks to the members that start.
    String home = "";

    @TempDir
    Path tmp;

    @BeforeEach
    void prepare() throws Exception {
        ports = TestPorts.free(3);
        calls = tmp.resolve("calls").toString();
    }

    @AfterEach
    void stop() {
        nodes.forEach(LegioNode::close);
    }

    LegioNode start(String name, Capability... services) {
        var config = LegioConfig.builder()
                .clusterName(cluster)
                .nodeId(name)
                .cpVoters("A", "B", "C")
                .partitionCount(7)
                .taskConcurrency(slots)
                .port(ports[VOTERS.indexOf(name)])
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .dataDir(tmp.resolve(home + name))
                .topology(Topology.of("", "machine-" + name))
                .registerType(Position.class, 100)
                .registerType(Desk.class, 101)
                .persistentMaps("objects*")
                .persistenceSync(PersistenceSync.ALWAYS);
        for (var service : services) config.service(service);
        for (int port : ports) config.seeds("127.0.0.1:" + port);
        var node = TestCrash.restart(config.build(), member -> {});
        nodes.add(node);
        return node;
    }

    LegioNode startAll() throws Exception {
        for (String name : VOTERS) start(name, Workflows.COORDINATION, Datasets.SERVICE);
        awaitCopies();
        return nodes.getFirst();
    }

    void crashAll() {
        nodes.forEach(TestCrash::crash);
        nodes.clear();
    }

    void awaitCopies() throws Exception {
        await(
                "copies",
                () -> nodes.stream()
                        .allMatch(node -> node.isReady()
                                && node.members().size() == nodes.size()
                                && node.persistence().phase() == PersistenceInfo.Phase.SERVING
                                && node.info().redundancy() == Redundancy.SAFE));
    }

    static void await(String what, Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        while (!condition.call()) {
            if (System.nanoTime() > deadline) throw new AssertionError("Timed out waiting for " + what);
            Thread.sleep(20);
        }
    }

    // --- application

    static void load(LegioNode node) {
        var positions = node.<String, Position>memberMap("positions");
        for (int i = 0; i < 10; i++) positions.put("p" + i, new Position("book", 1000L * (i + 1)));
    }

    /// The same classes in every call. `version` changes the code without changing what it does.
    FrozenCode code(LegioNode node, String version) throws Exception {
        var files = new HashMap<String, byte[]>();
        files.put("version.txt", version.getBytes());
        files.put("rate.txt", "2.5".getBytes());
        files.put("META-INF/services/app.flow.Rate", "app.flow.FileRate".getBytes());
        for (var type : CODE) {
            String path = type.getName().replace('.', '/') + ".class";
            try (var in = type.getClassLoader().getResourceAsStream(path)) {
                files.put(path, in.readAllBytes());
            }
        }
        return DurableBatches.on(node, "objects").freezeCode(jar("app-" + version + ".jar", files));
    }

    private Path jar(String name, Map<String, byte[]> files) throws IOException {
        Path jar = tmp.resolve(name);
        try (var out = new ZipOutputStream(Files.newOutputStream(jar))) {
            for (var file : files.entrySet()) {
                out.putNextEntry(new ZipEntry(file.getKey()));
                out.write(file.getValue());
            }
        }
        return jar;
    }

    /// Lets the blocked indices of a step go on.
    void open(String step) throws IOException {
        Files.createFile(Path.of(calls + "." + step + ".open"));
    }

    /// Times each index of a step was computed.
    Map<Long, Integer> calls(String step) throws IOException {
        var counts = new HashMap<Long, Integer>();
        if (!Files.exists(Path.of(calls))) return counts;
        for (String line : Files.readAllLines(Path.of(calls))) {
            var parts = line.split(" ");
            if (parts[0].equals(step)) counts.merge(Long.parseLong(parts[1]), 1, Integer::sum);
        }
        return counts;
    }

    void awaitCall(String step, long index) throws Exception {
        await(step + " " + index, () -> calls(step).containsKey(index));
    }

    void assertCalledOnce(String step, long indices) throws IOException {
        var counts = calls(step);
        assertEquals(indices, counts.size(), step);
        counts.forEach((index, count) -> assertEquals(1, count, step + " " + index));
    }

    // --- workflows

    static Workflows workflows(LegioNode node) {
        return Workflows.on(node, "objects");
    }

    /// The status, however long the maps take to answer after a restart.
    static WorkflowStatus status(LegioNode node, String id) throws Exception {
        var seen = new WorkflowStatus[1];
        await("an answer", () -> {
            try {
                seen[0] = workflows(node).status(id);
                return true;
            } catch (LegioException notYet) {
                return false;
            }
        });
        return seen[0];
    }

    static WorkflowStatus awaitState(LegioNode node, String id, State state) throws Exception {
        var seen = new WorkflowStatus[1];
        try {
            await(id + " " + state, () -> {
                seen[0] = status(node, id);
                if (seen[0].state().terminal()) assertEquals(state, seen[0].state(), seen[0].toString());
                return seen[0].state() == state;
            });
        } catch (AssertionError late) {
            throw new AssertionError(late.getMessage() + ": " + seen[0], late);
        }
        return seen[0];
    }

    static void awaitStep(LegioNode node, String id, String step, StepState state) throws Exception {
        await(step + " " + state, () -> status(node, id).step(step).state() == state);
    }

    /// The value of one index of a step that succeeded.
    static Object value(LegioNode node, WorkflowStatus status, String step, long index) {
        var row = node.<Long, Batch.Result<?>>memberMap(status.step(step).output())
                .get(index);
        assertEquals(Batch.Value.class, row.getClass(), row.toString());
        return ((Batch.Value<?>) row).value();
    }
}
