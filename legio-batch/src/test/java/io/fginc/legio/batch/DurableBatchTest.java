package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.*;

import app.pricing.BookKey;
import app.pricing.Failing;
import app.pricing.Position;
import app.pricing.Rates;
import app.pricing.Scenario;
import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.ClusterJobs;
import io.fginc.legio.ClusterState;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.PersistenceInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.TestCrash;
import io.fginc.legio.TestPorts;
import io.fginc.legio.Topology;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.batch.internal.BatchLog;
import io.fginc.legio.batch.internal.BatchProvider;
import io.fginc.legio.batch.internal.DiskAnswer;
import io.fginc.legio.compute.protocol.BatchStatus;
import io.fginc.legio.compute.protocol.DurableJobs;
import io.fginc.legio.compute.protocol.DurableJobs.Decision;
import io.fginc.legio.metrics.NodeMetrics;
import io.fginc.legio.operations.DetachedBatches;
import io.fginc.legio.operations.DetachedBatches.BatchAction;
import io.fginc.legio.operations.DetachedBatches.DurableProgress;
import io.fginc.legio.operations.DetachedBatches.Margin;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(180)
class DurableBatchTest {
    private static final Batch.Credits CREDITS = new Batch.Credits(2, 1000000, 100000);
    private static final List<String> VOTERS = List.of("A", "B", "C");

    private final String cluster = UUID.randomUUID().toString();
    private final List<LegioNode> nodes = new ArrayList<>();
    private int[] ports;
    /// Prefix of the data directories: another one gives machines without any data.
    private String home = "";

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

    private LegioNode start(String name, UnaryOperator<LegioConfig.Builder> settings) {
        return start(name, settings, member -> {});
    }

    private LegioNode start(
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

    private LegioNode startAll() throws Exception {
        for (String name : VOTERS) start(name, config -> config);
        awaitCopies();
        return nodes.getFirst();
    }

    /// Until every copy is complete: a request that needs two copies is refused before.
    private void awaitCopies() throws Exception {
        awaitMembers();
        await(
                "copies",
                () -> nodes.stream()
                        .allMatch(node -> node.persistence().phase() == PersistenceInfo.Phase.SERVING
                                && node.info().redundancy() == Redundancy.SAFE));
    }

    private void awaitMembers() throws Exception {
        await(
                "members",
                () -> nodes.stream()
                        .allMatch(node -> node.isReady() && node.members().size() == nodes.size()));
    }

    private static void await(String what, Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!condition.call()) {
            if (System.nanoTime() > deadline) throw new AssertionError("Timed out waiting for " + what);
            Thread.sleep(20);
        }
    }

    private Path jar(String name, Map<String, byte[]> files) throws Exception {
        Path jar = tmp.resolve(name);
        try (var out = new ZipOutputStream(Files.newOutputStream(jar))) {
            for (var file : files.entrySet()) {
                out.putNextEntry(new ZipEntry(file.getKey()));
                out.write(file.getValue());
            }
        }
        return jar;
    }

    private Path classes(String name, Class<?>... types) throws Exception {
        var files = new HashMap<String, byte[]>();
        for (var type : types) {
            String path = type.getName().replace('.', '/') + ".class";
            try (var in = type.getClassLoader().getResourceAsStream(path)) {
                files.put(path, in.readAllBytes());
            }
        }
        return jar(name, files);
    }

    private Path rate(String name, String percent) throws Exception {
        return jar(name, Map.of("app/pricing/rate.txt", percent.getBytes(StandardCharsets.UTF_8)));
    }

    private static void load(LegioNode node) {
        var positions = node.<String, Position>memberMap("positions");
        for (int i = 0; i < 10; i++) positions.put("p" + i, new Position("book", 1000L * (i + 1)));
    }

    private static ClusterJobs.Status finished(LegioNode node, String id) throws Exception {
        await("end of " + id, () -> node.jobs().status(id).state().terminal());
        return node.jobs().status(id);
    }

    private static void assertResults(LegioNode node, long from, long to, long factor) {
        var rows = node.<Long, Batch.Result<Long>>memberMap("results");
        for (long i = from; i < to; i++) {
            assertEquals(new Batch.Value<>(i, 1000 * (i % 10 + 1) * factor), rows.get(i));
        }
    }

    @Test
    void computesOnTheFrozenCodeAndInputs() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var classes = classes("app.jar", Scenario.class, Position.class, Rates.class);
        var code = batches.freezeCode(classes, rate("rate.jar", "200"));
        assertEquals(code, batches.freezeCode(rate("again.jar", "200"), classes));
        assertNotEquals(code, batches.freezeCode(classes, rate("other.jar", "300")));

        var positions = batches.freeze("positions/v1", "positions");
        assertEquals(10, positions.entries());
        assertEquals(positions, batches.freeze("positions/v1", "positions"));
        assertThrows(IllegalArgumentException.class, () -> batches.freeze("nothing", "empty"));
        var store = new ObjectStore(node, "objects");
        var versions = store.versions("positions");
        assertEquals(10, versions.count());
        assertEquals(versions.value(), store.versions("positions").value());
        var live = node.<String, Position>memberMap("positions");
        live.put("p0", live.put("p0", new Position("book", 5)));
        assertNotEquals(versions.value(), store.versions("positions").value(), "a value set back is a write");
        assertEquals(positions, batches.freeze("positions/v1", "positions"));

        // Neither the live map nor a later snapshot reaches the batch.
        node.<String, Position>memberMap("positions").put("p0", new Position("book", 7));
        var changed = assertThrows(IllegalStateException.class, () -> batches.freeze("positions/v1", "positions"));
        assertTrue(changed.getMessage().contains("positions/v1"), changed.getMessage());
        assertEquals(positions, DurableBatches.on(nodes.get(1), "objects").snapshot("positions/v1"));
        assertThrows(MissingArtifactException.class, () -> batches.snapshot("positions/v2"));

        var batch = new DurableBatch<>(0, 300, new Scenario(3), code, CREDITS, "results").reading(positions);
        var receipt = batches.submit("job", batch);
        assertTrue(receipt.created());
        var status = finished(node, "job");
        assertEquals(ClusterJobs.State.SUCCEEDED, status.state(), status.error());
        assertResults(nodes.get(2), 0, 300, 6);

        var again = DurableBatches.on(nodes.get(1), "objects").submit("job", batch);
        assertFalse(again.created());
        assertEquals(receipt.definition(), again.definition());
        assertEquals(receipt.acceptedAt(), again.acceptedAt());
        var other = new DurableBatch<>(0, 300, new Scenario(4), code, CREDITS, "results").reading(positions);
        var conflict = assertThrows(JobRefusedException.class, () -> batches.submit("job", other));
        assertEquals(JobRefusedException.Reason.CONFLICT, conflict.reason());

        // A batch accepted by another version waits for it.
        String former = "Legio 0 on Java 1";
        var registry = MemberContext.of(node).engine(BatchProvider.class).mandates();
        registry.create(
                Catalog.key("former"),
                new Catalog.Acceptance(receipt.definition(), 1, former, "A", "objects").encode(),
                new Manifest(0, "", "", 0, Manifest.Counts.NONE).encode());
        var blocked = assertThrows(JobRefusedException.class, () -> batches.submit("former", batch));
        assertEquals(JobRefusedException.Reason.UNAVAILABLE, blocked.reason());
        assertTrue(blocked.getMessage().contains(former), blocked.getMessage());
        assertNull(node.jobs().status("former"));
        var packet = new Plan.Frozen<Long>("objects", receipt.definition(), former);
        assertTrue(assertThrows(IllegalStateException.class, () -> packet.bind(node))
                .getMessage()
                .contains(former));

        var keyed = node.<BookKey, Long>memberMap("keyed");
        for (long i = 0; i < 5; i++) keyed.put(new BookKey("fr", i), i);
        var lookup = batches.freezeCode(classes("lookup.jar", BookKey.class, BookKey.Lookup.class));
        batches.submit(
                "keyed",
                new DurableBatch<>(0, 5, new BookKey.Lookup("keyed"), lookup, CREDITS, "results-keyed")
                        .reading(batches.freeze("keyed", "keyed")));
        status = finished(node, "keyed");
        assertEquals(ClusterJobs.State.SUCCEEDED, status.state(), status.error());
        for (long i = 0; i < 5; i++) {
            assertEquals(
                    new Batch.Value<>(i, 10 + i),
                    node.memberMap("results-keyed").get(i));
        }
    }

    @Test
    void refusesWhatTheFrozenCodeLacks() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var positions = batches.freeze("positions", "positions");
        var rate = rate("rate.jar", "100");
        assertThrows(IllegalArgumentException.class, () -> batches.freezeCode(rate));
        assertThrows(IllegalArgumentException.class, () -> batches.freezeCode(classes("legio.jar", Batch.class)));
        assertThrows(
                IllegalArgumentException.class,
                () -> batches.freezeCode(classes("app.jar", Scenario.class), rate, rate("other.jar", "300")));

        var noFunction = batches.freezeCode(classes("nofunction.jar", Position.class, Rates.class), rate);
        var refused = assertThrows(
                RuntimeException.class,
                () -> batches.submit("a", new DurableBatch<>(0, 10, new Scenario(1), noFunction, CREDITS, "results")));
        assertTrue(refused.getMessage().contains("app.pricing.Scenario"), refused.getMessage());

        var noValue = batches.freezeCode(classes("novalue.jar", Scenario.class, Rates.class), rate);
        assertThrows(
                RuntimeException.class,
                () -> batches.submit(
                        "b",
                        new DurableBatch<>(0, 10, new Scenario(1), noValue, CREDITS, "results").reading(positions)));
        assertNull(node.jobs().status("a"));
        assertNull(node.jobs().status("b"));

        // A class only the computation reaches stops the batch instead of failing its indices one by one.
        var noRates = batches.freezeCode(classes("norates.jar", Scenario.class, Position.class), rate);
        batches.submit("c", new DurableBatch<>(0, 10, new Scenario(1), noRates, CREDITS, "results").reading(positions));
        var status = finished(node, "c");
        assertEquals(ClusterJobs.State.FAILED, status.state());
        assertTrue(status.error().contains("Rates"), status.error());

        var code = batches.freezeCode(classes("whole.jar", Scenario.class, Position.class, Rates.class), rate);
        batches.submit("d", new DurableBatch<>(0, 10, new Scenario(1), code, CREDITS, "results"));
        status = finished(node, "d");
        assertEquals(ClusterJobs.State.FAILED, status.state());
        assertTrue(status.error().contains("positions"), status.error());
    }

    @Test
    void anAlteredObjectStopsTheBatchUntilItIsRestored() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(
                classes("app.jar", Scenario.class, Position.class, Rates.class), rate("rate.jar", "100"));
        var positions = batches.freeze("positions", "positions");
        var calls = tmp.resolve("calls");
        var batch = new DurableBatch<>(0, 270, new Scenario(1, calls.toString(), 256), code, CREDITS, "results")
                .reading(positions);
        batches.submit("job", batch);
        await(
                "second segment",
                () -> Files.exists(calls)
                        && Files.readAllLines(calls).stream().anyMatch(line -> Long.parseLong(line) >= 256));
        var control = DetachedBatches.on(node);
        control.controlBatch("job", control.batch("job").revision(), BatchAction.PAUSE);

        var objects = node.<String, byte[]>memberMap("objects");
        String chunk = objects.keySet().stream()
                .filter(key -> key.startsWith("code/" + code.digest() + "/"))
                .findFirst()
                .orElseThrow();
        byte[] kept = objects.get(chunk);
        byte[] damaged = kept.clone();
        damaged[damaged.length / 2] ^= 1;
        objects.put(chunk, damaged);
        Files.createFile(Path.of(calls + ".open"));
        control.controlBatch("job", control.batch("job").revision(), BatchAction.RESUME);
        var status = finished(node, "job");
        assertEquals(ClusterJobs.State.FAILED, status.state());
        assertTrue(status.error().contains("code " + code.digest()), status.error());

        // The committed segment is checked before its results leave it.
        objects.put(chunk, kept);
        var pages = node.<String, byte[]>memberMap(ObjectStore.pages("objects", "job"));
        // Not the segment the paused attempt may have left: nothing names it, and the batch writes it again.
        String page = pages.keySet().stream()
                .filter(key ->
                        key.endsWith("/0") && Segment.decode(pages.get(key)).start() == 0)
                .findFirst()
                .orElseThrow();
        byte[] segment = pages.get(page);
        byte[] forged = segment.clone();
        forged[forged.length - 1] ^= 1;
        pages.put(page, forged);
        assertTrue(node.jobs().remove("job"));
        batches.submit("job", batch);
        status = finished(node, "job");
        assertEquals(ClusterJobs.State.FAILED, status.state());
        assertTrue(
                status.error()
                        .contains(page.substring(0, "segment/".length() + 64).replace('/', ' ')),
                status.error());

        pages.put(page, segment);
        assertTrue(node.jobs().remove("job"));
        assertFalse(batches.submit("job", batch).created());
        status = finished(node, "job");
        assertEquals(ClusterJobs.State.SUCCEEDED, status.state(), status.error());
        assertResults(node, 0, 270, 1);
        var counts = Files.readAllLines(calls).stream()
                .map(Long::valueOf)
                .filter(index -> index < 256)
                .collect(Collectors.groupingBy(index -> index, Collectors.counting()));
        assertEquals(256, counts.size());
        assertTrue(counts.values().stream().allMatch(count -> count == 1), "a committed segment is not computed again");

        // A copy that lost an entry is refused too, at submission this time.
        var rows = node.<byte[], byte[]>memberMap(
                new ObjectStore(node, "objects").header("positions").rows());
        rows.remove(rows.keySet().iterator().next());
        var missing = assertThrows(MissingArtifactException.class, () -> batches.submit("other", batch));
        assertEquals("snapshot positions", missing.artifact());
        assertTrue(missing.getMessage().contains("9 of 10"), missing.getMessage());
    }

    @Test
    void refusesAClusterThatWouldNotKeepTheBatch() throws Exception {
        start("A", config -> config);
        start("B", config -> config.persistenceSync(PersistenceSync.INTERVAL).topology(Topology.NONE));
        start("C", config -> config.persistentMaps("objects*").topology(Topology.of("", "machine-A")));
        awaitMembers();
        var node = nodes.getFirst();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var refused = assertThrows(LegioException.class, () -> batches.freeze("positions", "positions"));
        assertTrue(refused.getMessage().contains("B: persistenceSync is not ALWAYS"), refused.getMessage());
        assertTrue(
                refused.getMessage().contains("A and C: these voters declare the same machine")
                        || refused.getMessage().contains("C and A: these voters declare the same machine"),
                refused.getMessage());
        assertTrue(refused.getMessage().contains("B: its machine is not declared"), refused.getMessage());
        assertFalse(refused.getMessage().contains("; C: "), refused.getMessage());
        assertTrue(node.<String, byte[]>memberMap("objects").isEmpty());

        // A member that only computes needs no disk, but must be able to open the frozen code.
        var worker = LegioConfig.builder()
                .service(ClusterExecutor.SERVICE)
                .clusterName(cluster)
                .nodeId("worker")
                .cpVoters("A", "B", "C")
                .liteMember(true)
                .partitionCount(7)
                .port(TestPorts.free(1)[0])
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
        for (int port : ports) worker.seeds("127.0.0.1:" + port);
        nodes.add(LegioNode.start(worker.build()));
        awaitMembers();
        await(
                "worker announcement",
                () -> node.serviceDirectory().targets(ClusterExecutor.SERVICE).size() == 4);
        refused = assertThrows(LegioException.class, () -> batches.freeze("positions", "positions"));
        assertTrue(refused.getMessage().contains("worker: Batch.COORDINATION is not enabled"), refused.getMessage());
        nodes.removeLast().close();

        nodes.remove(1).close();
        awaitMembers();
        refused = assertThrows(LegioException.class, () -> batches.freeze("positions", "positions"));
        assertTrue(refused.getMessage().contains("B: this voter is absent"), refused.getMessage());
    }

    @Test
    void aMemberRestartedWithoutTheDiskStopsTheDecisions() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(
                classes("app.jar", Scenario.class, Position.class, Rates.class), rate("rate.jar", "100"));
        var calls = tmp.resolve("calls");
        var batch = new DurableBatch<>(0, 10, new Scenario(1, calls.toString(), 0), code, CREDITS, "results")
                .reading(batches.freeze("positions", "positions"));
        batches.submit("job", batch);
        await("first segment", () -> Files.exists(calls));
        var control = DetachedBatches.on(node);
        control.controlBatch("job", control.batch("job").revision(), BatchAction.PAUSE);

        nodes.remove(1).close();
        awaitMembers();
        start("B", config -> config.persistenceSync(PersistenceSync.INTERVAL));
        awaitMembers();
        Files.createFile(Path.of(calls + ".open"));
        control.controlBatch("job", control.batch("job").revision(), BatchAction.RESUME);
        var status = finished(node, "job");
        assertEquals(ClusterJobs.State.FAILED, status.state());
        assertTrue(
                status.error().contains("B would not keep its copies, persistenceSync is not ALWAYS"), status.error());
        var registry = MemberContext.of(node).engine(BatchProvider.class).mandates();
        assertEquals(0, Manifest.of(registry.read(Catalog.key("job"))).next());

        nodes.removeLast().close();
        awaitMembers();
        start("B", config -> config);
        awaitMembers();
        assertTrue(node.jobs().remove("job"));
        assertFalse(batches.submit("job", batch).created());
        status = finished(node, "job");
        assertEquals(ClusterJobs.State.SUCCEEDED, status.state(), status.error());
        assertResults(node, 0, 10, 1);
    }

    @Test
    void theDecisionAndItsObjectsSurviveTheStopOfEveryMember() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(
                classes("app.jar", Scenario.class, Position.class, Rates.class), rate("rate.jar", "100"));
        var positions = batches.freeze("positions", "positions");
        var calls = tmp.resolve("calls");
        var batch = new DurableBatch<>(0, 270, new Scenario(1, calls.toString(), 256), code, CREDITS, "results")
                .reading(positions);
        var receipt = batches.submit("job", batch);
        await(
                "second segment",
                () -> Files.exists(calls)
                        && Files.readAllLines(calls).stream().anyMatch(line -> Long.parseLong(line) >= 256));

        nodes.forEach(TestCrash::crash);
        nodes.clear();
        node = startAll();
        batches = DurableBatches.on(node, "objects");
        assertEquals(positions, batches.snapshot("positions"));
        Files.createFile(Path.of(calls + ".open"));

        // Nobody asks: the members find the batch and go on. Asking again gives the first receipt.
        awaitJob("job");
        var status = finished(node, "job");
        assertEquals(ClusterJobs.State.SUCCEEDED, status.state(), status.error());
        assertResults(node, 0, 270, 1);
        assertComputedOnce(calls, 256);
        var again = batches.submit("job", batch);
        assertFalse(again.created());
        assertEquals(receipt.definition(), again.definition());
        assertEquals(receipt.acceptedAt(), again.acceptedAt());

        nodes.forEach(TestCrash::crash);
        nodes.clear();
        node = startAll();
        Thread.sleep(3_000);
        assertNull(node.jobs().status("job"), "a finished batch has nothing left to do");
        assertResults(node, 0, 270, 1);
    }

    @Test
    void aBatchAnotherMemberPutsBackWhileItIsSubmittedIsAnnouncedOnce() throws Exception {
        var events = new ConcurrentLinkedQueue<String>();
        var node = startAll();
        nodes.forEach(member -> member.jobs().onExecution((execution, event) -> events.add(execution + " " + event)));
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(
                classes("app.jar", Scenario.class, Position.class, Rates.class), rate("rate.jar", "100"));
        var positions = batches.freeze("positions", "positions");
        var batch = new DurableBatch<>(0, 10, new Scenario(1), code, CREDITS, "results").reading(positions);
        // What a member does after another one came or left.
        var over = new AtomicBoolean();
        var others = nodes.subList(1, 3).stream()
                .map(other -> CompletableFuture.runAsync(() -> {
                    while (!over.get()) DurableBatches.resume(other);
                }))
                .toList();
        var submitted = new ArrayList<String>();
        try {
            for (int i = 0; i < 30; i++) {
                batches.submit("job" + i, batch);
                submitted.add(node.jobs().executionId("job" + i).orElseThrow() + " SUBMITTED");
            }
        } finally {
            over.set(true);
        }
        for (var other : others) other.get(30, TimeUnit.SECONDS);

        await("every announcement", () -> events.containsAll(submitted));
        var announced = events.stream().filter(event -> event.endsWith(" SUBMITTED"));
        assertEquals(submitted.stream().sorted().toList(), announced.sorted().toList());
        for (int i = 0; i < 30; i++) finished(node, "job" + i);
    }

    @Test
    void aBatchResumedAfterTheStopOfEveryMemberKeepsItsExecution() throws Exception {
        var events = new ConcurrentLinkedQueue<String>();
        var node = startAll();
        nodes.forEach(member -> member.jobs().onExecution((execution, event) -> events.add(execution + " " + event)));
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(
                classes("app.jar", Scenario.class, Position.class, Rates.class), rate("rate.jar", "100"));
        var positions = batches.freeze("positions", "positions");
        var calls = tmp.resolve("calls");
        var batch = new DurableBatch<>(0, 270, new Scenario(1, calls.toString(), 256), code, CREDITS, "results")
                .reading(positions);
        batches.submit("job", batch);
        UUID execution = node.jobs().executionId("job").orElseThrow();
        await(
                "second segment",
                () -> Files.exists(calls)
                        && Files.readAllLines(calls).stream().anyMatch(line -> Long.parseLong(line) >= 256));

        nodes.forEach(TestCrash::crash);
        nodes.clear();
        assertEquals(List.of(execution + " SUBMITTED"), List.copyOf(events));
        events.clear();
        for (String name : VOTERS) {
            start(
                    name,
                    config -> config,
                    member -> member.jobs().onExecution((resumed, event) -> events.add(resumed + " " + event)));
        }
        awaitCopies();
        node = nodes.getFirst();
        Files.createFile(Path.of(calls + ".open"));
        awaitJob("job");
        assertEquals(
                execution, node.jobs().executionId("job").orElseThrow(), "the resumed batch is the same execution");
        assertEquals(ClusterJobs.State.SUCCEEDED, finished(node, "job").state());
        await("outcome", () -> events.contains(execution + " SUCCEEDED"));
        // Several members can report the outcome. None should announce another submission.
        assertTrue(events.stream().allMatch(event -> event.equals(execution + " SUCCEEDED")), events::toString);

        // Sent again once the job is removed, the batch only publishes its results again: a new execution.
        assertTrue(node.jobs().remove("job"));
        batches = DurableBatches.on(node, "objects");
        batches.submit("job", batch);
        UUID again = node.jobs().executionId("job").orElseThrow();
        assertNotEquals(execution, again);
        assertEquals(ClusterJobs.State.SUCCEEDED, finished(node, "job").state());
        await("second outcome", () -> events.contains(again + " SUCCEEDED"));
        assertTrue(events.contains(again + " SUBMITTED"));
    }

    private void awaitJob(String id) throws Exception {
        var node = nodes.getFirst();
        await("return of " + id, () -> node.jobs().status(id) != null);
    }

    private static void assertComputedOnce(Path calls, long below) throws Exception {
        assertEquals(
                below,
                Files.readAllLines(calls).stream()
                        .filter(line -> Long.parseLong(line) < below)
                        .count(),
                "a committed segment is not computed again");
    }

    /// A batch that starts or changes member in between refuses the request: ask again, as an operator would.
    private static void control(LegioNode node, String id, BatchAction action) throws Exception {
        var batches = DetachedBatches.on(node);
        await(action + " of " + id, () -> {
            try {
                batches.controlBatch(id, batches.batch(id).revision(), action);
                return true;
            } catch (IllegalStateException changed) {
                return false;
            }
        });
    }

    @Test
    void aRefusedPauseOrALateCancellationLeavesNothingOnDisk() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(
                classes("app.jar", Scenario.class, Position.class, Rates.class), rate("rate.jar", "100"));
        var calls = tmp.resolve("calls");
        batches.submit(
                "job",
                new DurableBatch<>(0, 10, new Scenario(1, calls.toString(), 0), code, CREDITS, "results")
                        .reading(batches.freeze("positions", "positions"))
                        .controlledBy("B"));
        await("the first index", () -> Files.exists(calls));

        // Between the decision of A and its effect, something else happens to the batch.
        var log = BatchLog.of(node, "objects");
        var meanwhile = new ArrayDeque<Callable<Void>>();
        MemberContext.of(node).engine(DurableJobs.class).recordWith((store, id, decision) -> {
            log.ask(id, decision);
            var event = meanwhile.poll();
            if (event == null) return;
            try {
                event.call();
            } catch (Exception failure) {
                throw new IllegalStateException(failure);
            }
        });
        meanwhile.add(() -> {
            control(nodes.get(1), "job", BatchAction.PAUSE);
            control(nodes.get(1), "job", BatchAction.RESUME);
            return null;
        });
        var control = DetachedBatches.on(node);
        String revision = control.batch("job").revision();
        assertThrows(IllegalStateException.class, () -> control.controlBatch("job", revision, BatchAction.PAUSE));
        assertEquals(Decision.RUN, log.asked("job"));

        meanwhile.add(() -> {
            Files.createFile(Path.of(calls + ".open"));
            finished(nodes.get(1), "job");
            return null;
        });
        assertFalse(node.jobs().cancel("job"));
        assertEquals(ClusterJobs.State.SUCCEEDED, node.jobs().status("job").state());
        assertEquals(Decision.RUN, log.asked("job"));
    }

    @Test
    void whatMembersAskedSurvivesTheStopOfEveryMember() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(
                classes("app.jar", Scenario.class, Position.class, Rates.class), rate("rate.jar", "100"));
        var positions = batches.freeze("positions", "positions");
        var calls = tmp.resolve("calls");
        for (String id : List.of("paused", "cancelled", "removed", "resumed")) {
            batches.submit(
                    id,
                    new DurableBatch<>(0, 10, new Scenario(1, calls.toString(), 0), code, CREDITS, "results-" + id)
                            .reading(positions)
                            .controlledBy("B"));
        }
        // Any member allowed to control a batch records what it asks.
        control(nodes.get(1), "paused", BatchAction.PAUSE);
        control(nodes.get(1), "resumed", BatchAction.PAUSE);
        control(nodes.get(1), "resumed", BatchAction.RESUME);
        assertTrue(nodes.get(1).jobs().cancel("cancelled"));
        assertTrue(nodes.get(1).jobs().cancel("removed"));
        assertTrue(nodes.get(1).jobs().remove("removed"));

        nodes.forEach(TestCrash::crash);
        nodes.clear();
        node = startAll();
        Files.createFile(Path.of(calls + ".open"));
        awaitJob("resumed");
        assertEquals(ClusterJobs.State.SUCCEEDED, finished(node, "resumed").state());
        awaitJob("paused");
        Thread.sleep(2_000);
        assertEquals(ClusterJobs.State.SUSPENDED, node.jobs().status("paused").state());
        assertNull(node.jobs().status("cancelled"));
        assertNull(node.jobs().status("removed"));

        control(nodes.get(1), "paused", BatchAction.RESUME);
        assertEquals(ClusterJobs.State.SUCCEEDED, finished(node, "paused").state());
        batches = DurableBatches.on(node, "objects");
        var again = new DurableBatch<>(0, 10, new Scenario(1, calls.toString(), 0), code, CREDITS, "results-cancelled")
                .reading(positions)
                .controlledBy("B");
        assertFalse(batches.submit("cancelled", again).created(), "asked again, it goes on");
        assertEquals(ClusterJobs.State.SUCCEEDED, finished(node, "cancelled").state());
    }

    @Test
    void aBackupRestartsTheBatchOnBlankMachines() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(
                classes("app.jar", Scenario.class, Position.class, Rates.class), rate("rate.jar", "100"));
        var calls = tmp.resolve("calls");
        var batch = new DurableBatch<>(0, 540, new Scenario(1, calls.toString(), 256), code, CREDITS, "results")
                .reading(batches.freeze("positions", "positions"));
        var receipt = batches.submit("job", batch);
        var small = new DurableBatch<>(0, 5, new Scenario(1), code, CREDITS, "results-over")
                .reading(batches.snapshot("positions"));
        batches.submit("over", small);
        assertEquals(ClusterJobs.State.SUCCEEDED, finished(node, "over").state());
        var sent = batches.submit("sent again", small);
        assertEquals(ClusterJobs.State.SUCCEEDED, finished(node, "sent again").state());
        await(
                "second segment",
                () -> Files.exists(calls)
                        && Files.readAllLines(calls).stream().anyMatch(line -> Long.parseLong(line) >= 256));
        node.backupMaps(tmp.resolve("backup"));

        // The batch waits while a backup refuses the writes, then goes further than the archive.
        node.setClusterState(ClusterState.PASSIVE);
        await(
                "every member to refuse the writes",
                () -> nodes.stream().allMatch(member -> member.clusterState() == ClusterState.PASSIVE));
        Files.createFile(Path.of(calls + ".open"));
        Thread.sleep(2_000);
        assertEquals(ClusterJobs.State.RUNNING, node.jobs().status("job").state());
        node.setClusterState(ClusterState.ACTIVE);
        var status = finished(node, "job");
        assertEquals(ClusterJobs.State.SUCCEEDED, status.state(), status.error());
        nodes.forEach(TestCrash::crash);
        nodes.clear();

        home = "blank-";
        node = startAll();
        var blank = DurableBatches.on(node, "objects");
        assertEquals(List.of(), blank.recover());
        node.restoreMaps(tmp.resolve("backup"));
        var again = blank.submit("sent again", small);
        assertFalse(again.created(), "the archive knows it");
        assertEquals(sent.acceptedAt(), again.acceptedAt());
        assertEquals(List.of("job"), blank.recover());
        assertEquals(List.of(), blank.recover());
        status = finished(node, "job");
        assertEquals(ClusterJobs.State.SUCCEEDED, status.state(), status.error());
        assertResults(node, 0, 540, 1);
        assertComputedOnce(calls, 256);
        assertEquals(receipt.acceptedAt(), blank.submit("job", batch).acceptedAt());
        assertNull(node.jobs().status("over"));
        assertTrue(blank.forget("over"));
    }

    @Test
    void cleaningKeepsWhatABatchNeeds() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var application = classes("app.jar", Scenario.class, Position.class, Rates.class);
        var code = batches.freezeCode(application, rate("rate.jar", "100"));
        var unused = batches.freezeCode(application, rate("other.jar", "200"));
        var positions = batches.freeze("positions", "positions");
        batches.freeze("unused", "positions");
        var calls = tmp.resolve("calls");
        var batch = new DurableBatch<>(0, 270, new Scenario(1, calls.toString(), 256), code, CREDITS, "results")
                .reading(positions);
        batches.submit("job", batch);
        await(
                "second segment",
                () -> Files.exists(calls)
                        && Files.readAllLines(calls).stream().anyMatch(line -> Long.parseLong(line) >= 256));

        // What two interrupted writers leave: a copy without a name, and chunks without a header.
        var objects = node.<String, byte[]>memberMap("objects");
        objects.put("copy/lost", new byte[8]);
        node.<byte[], byte[]>memberMap("objects/rows/lost").put(new byte[1], new byte[1]);
        String chunk = "code/" + "0".repeat(64) + "/1-lost/0";
        objects.put(chunk, new byte[1]);

        var store = new ObjectStore(node, "objects");
        var catalog = new Catalog(node, "objects", store);
        assertEquals(List.of(), batches.clean(Duration.ofHours(1)), "everything was used a moment ago");
        assertFalse(objects.containsKey(chunk));
        assertFalse(objects.containsKey("copy/lost"));
        assertTrue(node.memberMap("objects/rows/lost").isEmpty());
        assertThrows(IllegalArgumentException.class, () -> batches.clean(Duration.ofMinutes(59)));
        long future = System.currentTimeMillis() + 60_000;
        assertEquals(List.of("code " + unused.digest(), "snapshot unused"), catalog.clean(future));
        assertThrows(MissingArtifactException.class, () -> batches.snapshot("unused"));
        assertThrows(IllegalStateException.class, () -> batches.forget("job"));

        // An object asked for between the reading of the dates and the deletion stays.
        batches.freezeCode(application, rate("other.jar", "200"));
        assertEquals(List.of(), store.clean(future, () -> {
            store.touch(Plan.CODE, unused.digest());
            return Set.of(
                    "code/" + code.digest(),
                    "snapshot/positions",
                    objects.keySet().stream()
                            .filter(key -> key.matches("plan/[0-9a-f]{64}"))
                            .findFirst()
                            .orElseThrow());
        }));

        Files.createFile(Path.of(calls + ".open"));
        var status = finished(node, "job");
        assertEquals(ClusterJobs.State.SUCCEEDED, status.state(), status.error());
        assertEquals(List.of("code " + unused.digest()), catalog.clean(future), "a finished batch keeps its objects");

        assertThrows(
                SecurityException.class,
                () -> DurableBatches.on(nodes.get(1), "objects").forget("job"));
        assertTrue(batches.forget("job"));
        assertFalse(batches.forget("job"));
        assertNull(node.jobs().status("job"));
        assertTrue(node.memberMap(ObjectStore.pages("objects", "job")).isEmpty());
        assertResults(node, 0, 270, 1);
        assertEquals(3, catalog.clean(future).size(), "code, plan and snapshot");
        assertTrue(objects.isEmpty(), () -> objects.keySet().toString());

        // The identifier can serve again.
        load(node);
        var next = batches.freezeCode(application, rate("rate.jar", "100"));
        var other = new DurableBatch<>(0, 10, new Scenario(2), next, CREDITS, "results-next")
                .reading(batches.freeze("positions", "positions"));
        assertTrue(batches.submit("job", other).created());
        assertEquals(ClusterJobs.State.SUCCEEDED, finished(node, "job").state());
    }

    @Test
    void aBlankMachineCanReplaceALostOne() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(
                classes("app.jar", Scenario.class, Position.class, Rates.class), rate("rate.jar", "100"));
        var calls = tmp.resolve("calls");
        var batch = new DurableBatch<>(0, 270, new Scenario(1, calls.toString(), 256), code, CREDITS, "results")
                .reading(batches.freeze("positions", "positions"));
        batches.submit("job", batch);
        await(
                "second segment",
                () -> Files.exists(calls)
                        && Files.readAllLines(calls).stream().anyMatch(line -> Long.parseLong(line) >= 256));

        nodes.forEach(TestCrash::crash);
        nodes.clear();
        start("A", config -> config);
        start("B", config -> config.dataDir(tmp.resolve("new-B")));
        start("C", config -> config);
        awaitCopies();
        Files.createFile(Path.of(calls + ".open"));
        awaitJob("job");
        var status = finished(nodes.getFirst(), "job");
        assertEquals(ClusterJobs.State.SUCCEEDED, status.state(), status.error());
        assertResults(nodes.get(1), 0, 270, 1);
        assertComputedOnce(calls, 256);
    }

    @Test
    void saysWhatIsSavedAndWhatAStopWouldCost() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(
                classes("app.jar", Failing.class, Scenario.class, Position.class, Rates.class),
                rate("rate.jar", "100"));
        var calls = tmp.resolve("calls");
        var function = new Failing(new Scenario(1, calls.toString(), 280), 250);
        batches.submit(
                "job",
                new DurableBatch<>(0, 600, function, code, CREDITS, "results")
                        .reading(batches.freeze("positions", "positions"))
                        .controlledBy("A", "B", "C"));
        // The functions wait past the first segment: the measures settle once every free one waits.
        long[] seen = {-1, 0};
        await("computed and not saved after a segment", () -> {
            var now = progress(node, "job");
            if (now == null || now.saved() != 256 || now.unsaved() <= 0 || now.unsaved() >= 256) return false;
            if (now.unsaved() != seen[0]) {
                seen[0] = now.unsaved();
                seen[1] = System.nanoTime();
            }
            return System.nanoTime() - seen[1] > 500_000_000L;
        });
        var before = progress(node, "job");
        String owner = node.jobs().status("job").owner();
        assertEquals("RUNNING", before.state());
        assertEquals(owner, before.owner());
        assertEquals(1, before.attempt());
        assertEquals(256, before.saved());
        assertTrue(before.unsaved() < 256, before.toString());
        assertEquals(6, before.failed());
        assertEquals(0, before.redone());
        assertEquals(0, before.written());
        assertEquals("results", before.output());
        assertTrue(Math.abs(System.currentTimeMillis() - before.savedAt()) < 60_000, before.toString());
        assertEquals(Margin.PROTECTED, before.protection().margin());
        assertEquals(256, measured("batch_saved_indices_total"));
        assertEquals(6, measured("batch_failed_indices_total"));
        assertEquals(before.unsaved(), measured("batch_unsaved_indices"));
        assertEquals(1, measured("batch_running"));

        // Its member stops: another one resumes, without margin.
        var lost = nodes.stream()
                .filter(member -> member.localMember().uuid().equals(owner))
                .findFirst()
                .orElseThrow();
        nodes.remove(lost);
        TestCrash.crash(lost);
        awaitMembers();
        var survivor = nodes.getFirst();
        await("another attempt", () -> progress(survivor, "job").attempt() == 2);
        var after = progress(survivor, "job");
        assertEquals(256, after.saved());
        assertEquals(6, after.failed());
        assertEquals(256, after.redone(), "at most the segment in progress");
        assertEquals(256, measured("batch_redone_indices_total"));
        assertEquals(List.of(owner), after.protection().absent());
        assertEquals(Margin.NO_MARGIN, after.protection().margin());
        assertEquals(0, measured("batch_spare_machines"));
        assertEquals(2, measured("voters_absent"), "both survivors miss it");

        // One voter left: nothing can be decided, and what is saved still shows.
        var next =
                nodes.stream().filter(member -> member != survivor).findFirst().orElseThrow();
        nodes.remove(next);
        TestCrash.crash(next);
        await("the loss to be seen", () -> survivor.members().size() == 1);
        var alone = BatchStatus.read(survivor.serviceDirectory(), "job").get().getFirst();
        assertEquals(256, alone.saved());
        assertEquals(Margin.WAITING, alone.protection().margin());
    }

    @Test
    void openingAPlanWaitsForItsCopies() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(
                classes("app.jar", Scenario.class, Position.class, Rates.class), rate("rate.jar", "100"));
        var batch = new DurableBatch<>(0, 10, new Scenario(1), code, CREDITS, "results")
                .reading(batches.freeze("positions", "positions"));
        batches.submit("job", batch);
        assertEquals(ClusterJobs.State.SUCCEEDED, finished(node, "job").state());
        // The same plan under another digest: no member opened it.
        var store = new ObjectStore(node, "objects");
        var accepted = Catalog.Acceptance.decode(BatchLog.of(node, "objects").acceptance("job"));
        var plan = Plan.decode(store.get(Plan.KIND, accepted.digest()));
        var other = new Plan(
                plan.start(),
                plan.end(),
                plan.function(),
                plan.code(),
                plan.sources(),
                plan.formats(),
                plan.credits(),
                plan.output(),
                plan.readers(),
                plan.controllers(),
                plan.retentionMillis() + 1);
        var frozen = new Plan.Frozen<Long>("objects", store.put(Plan.KIND, other.encode()), DiskAnswer.running());

        // One machine at a time, so that the last one holds every copy.
        for (int left = 2; left > 0; left--) {
            await("copies", () -> node.info().redundancy() == Redundancy.SAFE);
            TestCrash.crash(nodes.removeLast());
            awaitMembers();
        }
        var opening = CompletableFuture.supplyAsync(() -> {
            try {
                var opened = frozen.open(node);
                opened.checkArtifacts();
                return opened;
            } catch (InterruptedException stopped) {
                throw new CompletionException(stopped);
            }
        });
        assertThrows(TimeoutException.class, () -> opening.get(2, TimeUnit.SECONDS));
        start("B", config -> config);
        assertEquals(other.output(), opening.get(60, TimeUnit.SECONDS).plan().output());

        // An object nobody has is not worth waiting for.
        var absent = new Plan.Frozen<Long>("objects", "0".repeat(64), DiskAnswer.running());
        assertThrows(MissingArtifactException.class, () -> absent.open(node));
    }

    private static DurableProgress progress(LegioNode node, String id) throws Exception {
        return DetachedBatches.on(node).durableProgress(id);
    }

    /// Sum of one measure over the members.
    private double measured(String name) {
        return nodes.stream()
                .flatMap(member -> new NodeMetrics(member).measures().stream())
                .filter(measure -> measure.name().equals(name))
                .mapToDouble(measure -> measure.value().doubleValue())
                .sum();
    }

    @Test
    void aFinishedBatchHasNothingAtRisk() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(
                classes("app.jar", Scenario.class, Position.class, Rates.class), rate("rate.jar", "100"));
        batches.submit(
                "job",
                new DurableBatch<>(0, 300, new Scenario(1), code, CREDITS, "results")
                        .reading(batches.freeze("positions", "positions")));
        finished(node, "job");
        var end = progress(node, "job");
        assertEquals("SUCCEEDED", end.state());
        assertEquals(300, end.saved());
        assertEquals(0, end.unsaved());
        assertEquals(300, end.written());
        assertNull(end.owner());
        // An observer without the batch service, as the web console, sees the same.
        try (var observer = LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .cpVoters("A", "B", "C")
                .partitionCount(7)
                .liteMember(true)
                .port(TestPorts.one())
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .seeds("127.0.0.1:" + ports[0])
                .build())) {
            await("the observer", () -> observer.isReady() && observer.members().size() == 4);
            var directory = observer.serviceDirectory();
            await("the batch", () -> !BatchStatus.read(directory, null).get().isEmpty());
            assertEquals(end, BatchStatus.read(directory, null).get().getFirst());
        }
        assertNull(progress(node, "unknown"));
        assertEquals(0, measured("batch_running"));
    }

    @Test
    void theLossOfAWorkerDoesNotStopTheBatch() throws Exception {
        var node = startAll();
        load(node);
        var batches = DurableBatches.on(node, "objects");
        var code = batches.freezeCode(
                classes("app.jar", Scenario.class, Position.class, Rates.class), rate("rate.jar", "100"));
        var calls = tmp.resolve("calls");
        var credits = new Batch.Credits(6, 1_000_000, 100_000);
        batches.submit(
                "job",
                new DurableBatch<>(0, 200, new Scenario(1, calls.toString(), 0), code, credits, "results")
                        .reading(batches.freeze("positions", "positions")));
        // Three packets of eight indices wait: one per member.
        await(
                "a packet on each member",
                () -> Files.exists(calls) && Files.readAllLines(calls).size() == 3);
        String owner = node.jobs().status("job").owner();
        var lost = nodes.stream()
                .filter(member -> member != node && !member.localMember().uuid().equals(owner))
                .findFirst()
                .orElseThrow();
        nodes.remove(lost);
        TestCrash.crash(lost);
        awaitMembers();
        Files.createFile(Path.of(calls + ".open"));
        var status = finished(node, "job");
        assertEquals(ClusterJobs.State.SUCCEEDED, status.state(), status.error());
        assertEquals(1, status.attempts() - 1, "one attempt for each step");
        assertResults(node, 0, 200, 1);
    }
}
