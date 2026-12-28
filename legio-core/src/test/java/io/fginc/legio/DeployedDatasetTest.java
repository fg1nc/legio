package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.compute.ComputeAccess;
import io.fginc.legio.dataset.api.Datasets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Dataset actions started by a task, on real nodes with a single compute slot each: the task must
 * leave its slot to the tasks of its own action, and those must find the classes of its application.
 */
class DeployedDatasetTest {

    /** Compiled apart: no member has these classes, but through the deployed application. */
    private static final String SOURCE = """
            package closing;

            import io.fginc.legio.*;
            import io.fginc.legio.dataset.api.*;
            import java.util.*;

            public class Report implements Mandatum<Object> {
                public record Payment(String city, long cents) implements java.io.Serializable {}

                public static class Rejected extends RuntimeException {
                    public Rejected(String message) { super(message); }
                }

                static Dataset<Payment> payments(TaskContext ctx) {
                    List<Payment> all = new ArrayList<>();
                    for (int i = 1; i <= 40; i++) all.add(new Payment(i % 4 == 0 ? "Lyon" : "Paris", i));
                    return Datasets.on(ctx.legio()).fromCollection(all, 4);
                }

                @Override
                public Object call(TaskContext ctx) {
                    Dataset<Payment> payments = payments(ctx);
                    List<String> results = new ArrayList<>();
                    results.add("paris=" + payments.filter(p -> p.city().equals("Paris")).count());
                    // Application values cross a shuffle, then come back to this task.
                    results.add("max=" + new TreeMap<>(payments
                            .toKeyed(p -> p.city(), p -> p)
                            .reduceByKey((a, b) -> a.cents() > b.cents() ? a : b)
                            .collectAsMap()));
                    results.add("top=" + payments.takeOrdered(2, (a, b) -> Long.compare(b.cents(), a.cents())));
                    // Stored by the first action, read back by the second.
                    Dataset<Payment> cached = payments.map(p -> new Payment(p.city(), p.cents() * 2)).cache();
                    results.add("cached=" + cached.count() + "," + cached.collect().size());
                    // Application values copied to every member, then paired there.
                    KeyedDataset<String, Payment> fees = Datasets.on(ctx.legio())
                            .fromCollection(List.of(new Payment("Lyon", 7)), 1)
                            .keyBy(Payment::city);
                    results.add("fees=" + payments.keyBy(Payment::city)
                            .broadcastLeftJoin(fees)
                            .values()
                            .map(j -> j.right().present() ? j.right().value().cents() : 0L)
                            .reduce(Long::sum)
                            .get());
                    try {
                        payments.foreach(p -> { throw new Rejected("closed"); });
                    } catch (Rejected e) {
                        results.add("rejected=" + e.getMessage());
                    }
                    return String.join(" ", results);
                }
            }
            """;

    private static final String EXPECTED = "paris=30 max={Lyon=Payment[city=Lyon, cents=40], Paris=Payment[city=Paris,"
            + " cents=39]} top=[Payment[city=Lyon, cents=40], Payment[city=Paris, cents=39]] cached=40,40 fees=70"
            + " rejected=closed";

    private static final CountDownLatch INSIDE = new CountDownLatch(1);
    private static final CountDownLatch INTERRUPTED = new CountDownLatch(1);

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "deployed-dataset-" + UUID.randomUUID();

    @TempDir
    Path directory;

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void aDetachedJobRunsDatasetActionsWithClassesOnlyItsApplicationHas() throws Exception {
        LegioNode[] nodes = cluster(2);
        assertThrows(ClassNotFoundException.class, () -> Class.forName("closing.Report"));
        assertTrue(nodes[0].applications().deploy("closing-v1", compile()));

        Mandatum<Object> report = nodes[0].applications().task("closing-v1", "closing.Report");
        nodes[0].jobs().submitDetached("report", JobDefinition.of(report));
        await("report", () -> nodes[0].jobs().status("report").state().terminal());
        assertEquals(
                State.SUCCEEDED,
                nodes[0].jobs().status("report").state(),
                () -> nodes[0].jobs().status("report").error());
        assertEquals(EXPECTED, nodes[0].jobs().result("report"));
        // Both members computed partitions, so both opened the application.
        for (LegioNode node : nodes) {
            assertTrue(ComputeAccess.openLoaders(node.applications()).contains("closing-v1"));
        }
    }

    @Test
    void asManyJobsAsSlotsFinishAlthoughEachWaitsForItsOwnDatasetTasks() {
        LegioNode[] nodes = cluster(2);
        int jobs = 6;
        for (int i = 0; i < jobs; i++) {
            nodes[i % 2]
                    .jobs()
                    .submitDetached(
                            "count-" + i,
                            JobDefinition.of(ctx -> Datasets.on(ctx.legio())
                                    .range(0, 1_000, 8)
                                    .filter(n -> n % 2 == 0)
                                    .count()));
        }
        for (int i = 0; i < jobs; i++) {
            String id = "count-" + i;
            LegioNode submitter = nodes[i % 2];
            await(id, () -> submitter.jobs().status(id).state().terminal());
            assertEquals(State.SUCCEEDED, submitter.jobs().status(id).state());
        }
    }

    @Test
    void cancellingATaskThatWaitsForItsActionStopsTheActionAndLeavesTheSlotUsable() throws Exception {
        LegioNode node = cluster(1)[0];
        var waiting = node.executor().submit(ctx -> {
            Datasets.on(ctx.legio()).range(0, 1, 1).foreach(n -> {
                INSIDE.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException e) {
                    INTERRUPTED.countDown();
                    throw new IllegalStateException(e);
                }
            });
            return null;
        });
        assertTrue(INSIDE.await(20, TimeUnit.SECONDS), "the action runs in the slot its task yielded");
        waiting.cancel(true);
        assertTrue(INTERRUPTED.await(20, TimeUnit.SECONDS), "the action's task is cancelled too");
        assertEquals("free", node.executor().submit(ctx -> "free").get(20, TimeUnit.SECONDS));
    }

    @Test
    void anActionOfAnUndeployedApplicationFailsWithItsName() throws Exception {
        LegioNode[] nodes = cluster(2);
        assertTrue(nodes[0].applications().deploy("closing-v1", compile()));
        Mandatum<Object> report = nodes[0].applications().task("closing-v1", "closing.Report");
        assertTrue(nodes[0].applications().undeploy("closing-v1"));
        await("removal seen", () -> nodes[1].applications().list().isEmpty());
        ExecutionException e = assertThrows(
                ExecutionException.class,
                () -> nodes[0].executor().submit(report).get(20, TimeUnit.SECONDS));
        assertInstanceOf(io.fginc.legio.api.LegioException.class, e.getCause());
        assertTrue(
                e.getCause().getMessage().contains("closing-v1"), e.getCause().getMessage());
    }

    private Map<String, byte[]> compile() throws Exception {
        Path source = Files.writeString(directory.resolve("Report.java"), SOURCE);
        Path out = Files.createDirectories(directory.resolve("classes"));
        assertEquals(
                0,
                ToolProvider.getSystemJavaCompiler()
                        .run(
                                null,
                                null,
                                null,
                                "-proc:none",
                                "-cp",
                                classPath(LegioNode.class, io.fginc.legio.api.LegioException.class, Datasets.class),
                                "-d",
                                out.toString(),
                                source.toString()));
        Map<String, byte[]> classes = new HashMap<>();
        try (var files = Files.walk(out)) {
            for (Path file : files.filter(Files::isRegularFile).toList()) {
                String name = out.relativize(file).toString().replace(java.io.File.separatorChar, '.');
                classes.put(name.substring(0, name.length() - ".class".length()), Files.readAllBytes(file));
            }
        }
        return classes;
    }

    private static String classPath(Class<?>... types) throws Exception {
        StringBuilder path = new StringBuilder();
        for (Class<?> type : types) {
            if (!path.isEmpty()) path.append(java.io.File.pathSeparatorChar);
            path.append(Path.of(
                    type.getProtectionDomain().getCodeSource().getLocation().toURI()));
        }
        return path.toString();
    }

    private LegioNode[] cluster(int size) {
        int[] ports = TestPorts.free(size);
        LegioNode[] nodes = new LegioNode[size];
        for (int i = 0; i < size; i++) {
            LegioConfig.Builder config = LegioConfig.builder()
                    .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                    .clusterName(cluster)
                    .bindAddress("127.0.0.1")
                    .publicAddress("127.0.0.1")
                    .persistIdentity(false)
                    .port(ports[i])
                    .portAutoIncrement(false)
                    .multicast(false)
                    .banner(false)
                    .taskConcurrency(1)
                    .probeInterval(Duration.ofMillis(100))
                    .probeTimeout(Duration.ofMillis(50))
                    .suspicionTimeout(Duration.ofSeconds(1))
                    .syncInterval(Duration.ofMillis(300))
                    .operationTimeout(Duration.ofSeconds(10));
            for (int port : ports) config.seeds("127.0.0.1:" + port);
            nodes[i] = LegioNode.start(config.build());
            started.add(nodes[i]);
        }
        await(
                size + " members",
                () -> started.stream().allMatch(n -> n.isReady() && n.members().size() == size));
        return nodes;
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) return;
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted");
            }
        }
        fail("Timed out waiting for " + what);
    }
}
