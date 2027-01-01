package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.ClusterJobs;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.Compute.JobResult;
import io.fginc.legio.api.Compute.Task;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.operations.DurableTasks;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(120)
class DurableTasksTest {
    private static final String OP = "operator-durable-123456";
    private static final String RESTRICTED = "restricted-durable-123456";
    private final String cluster = UUID.randomUUID().toString();
    private final int[] ports = TestPorts.free(3);
    private final String seed = "127.0.0.1:" + ports[0];

    private LegioNode start(String id, int index) {
        return LegioNode.start(LegioConfig.builder()
                .service(ClusterExecutor.SERVICE)
                .clusterName(cluster)
                .nodeId(id)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(ports[index])
                .seeds(seed)
                .portAutoIncrement(false)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build());
    }

    private static HttpApi http(LegioNode node) throws Exception {
        return HttpApi.local(
                node,
                HttpSecurity.fromEnvironment(
                        Map.of("LEGIO_HTTP_TOKEN", OP, "LEGIO_HTTP_CLIENTS", "reader:" + RESTRICTED + ":read=cities")),
                false);
    }

    private static URI url(HttpApi server) {
        return URI.create("http://127.0.0.1:" + server.port());
    }

    private interface Probe {
        boolean done() throws Exception;
    }

    private static void await(Probe p) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        while (!p.done()) {
            if (System.nanoTime() > deadline) fail("Timed out waiting for task or cluster");
            Thread.sleep(25);
        }
    }

    private static Task deploy(LegioNode node, Class<?> type) throws Exception {
        var name = type.getName();
        try (var bytes = type.getResourceAsStream("/" + name.replace('.', '/') + ".class")) {
            node.applications().deploy("tasks", Map.of(name, bytes.readAllBytes()));
        }
        return new Task("tasks", name);
    }

    @Test
    void anotherClientRetrievesTheResultAfterTheOwningJvmIsKilled(@TempDir Path dir) throws Exception {
        try (var a = start("first", 0);
                var b = start("next", 1);
                var one = http(a);
                var two = http(b)) {
            var builder = new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java")
                                    .toString(),
                            "-cp",
                            System.getProperty("legio.server.test.runtime"),
                            LegioServer.class.getName(),
                            "--cluster-name=" + cluster,
                            "--multicast=false",
                            "--seeds=" + seed,
                            "--bind-address=127.0.0.1",
                            "--public-address=127.0.0.1",
                            "--port=" + ports[2],
                            "--http-port=0")
                    .directory(dir.toFile())
                    .redirectErrorStream(true)
                    .redirectOutput(dir.resolve("owner.log").toFile());
            builder.environment().keySet().removeIf(k -> k.startsWith("LEGIO_"));
            builder.environment().put("LEGIO_NODE_ID", "victim");
            Process owner = builder.start();
            try {
                await(() -> a.members().size() == 3 && a.isReady() && b.isReady());
                var signals = a.<String, String>memberMap("task-signals");
                Supplier<Optional<String>> owned = () -> IntStream.range(0, 1000)
                        .mapToObj(i -> "work-" + i)
                        .filter(key -> signals.ownerOf(key)
                                .filter(member -> member.uuid().equals("victim"))
                                .isPresent())
                        .findFirst();
                // A member has joined before it owns any partition.
                await(() -> owned.get().isPresent());
                String id = owned.get().orElseThrow();
                var task = deploy(a, example.RecoveringTask.class);
                try (var submitter = Nuntius.connect(url(one), OP)) {
                    assertTrue(submitter.capabilities().contains(Capabilities.DURABLE_TASKS));
                    var jobs = DurableTasks.on(submitter);
                    assertTrue(jobs.submitTask(id, task, List.of(), List.of("next"), Duration.ofHours(1))
                            .created());
                    await(() -> "victim".equals(signals.get("running")));
                    assertEquals("victim", jobs.taskStatus(id).owner());
                }
                owner.destroyForcibly().waitFor();
                await(() -> b.members().size() == 2 && b.isReady());
                try (var client = Nuntius.connect(url(two), OP)) {
                    var jobs = DurableTasks.on(client);
                    await(() -> jobs.taskStatus(id).state().equals("SUCCEEDED"));
                    assertTrue(jobs.taskStatus(id).attempts() >= 2);
                    assertFalse(jobs.submitTask(id, task, List.of(), List.of("next"), Duration.ofHours(1))
                            .created());
                    var answer = jobs.readResult(id);
                    assertTrue(List.of("first", "next").contains(answer.value()));
                    assertEquals(answer, jobs.takeResult(id));
                    assertNull(a.jobs().status(id));
                }
            } finally {
                owner.destroyForcibly().waitFor();
            }
        }
    }

    @Test
    void readersCanShareAResultButOnlyOneControllerCanTakeIt() throws Exception {
        try (var a = start("first", 0);
                var b = start("next", 1);
                var one = http(a);
                var two = http(b);
                var client = Nuntius.connect(url(one), OP);
                var other = Nuntius.connect(url(two), OP);
                var restricted = Nuntius.connect(url(one), RESTRICTED);
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            await(() -> a.members().size() == 2 && a.isReady() && b.isReady());
            var jobs = DurableTasks.on(client);
            var peer = DurableTasks.on(other);
            var task = deploy(a, example.MemberName.class);
            assertEquals(
                    403,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> DurableTasks.on(restricted).submitTask("work", task))
                            .statusCode());
            assertTrue(jobs.submitTask("work", task, List.of(), List.of("next"), Duration.ofMinutes(2))
                    .created());
            await(() -> jobs.taskStatus("work").state().equals("SUCCEEDED"));
            var expected = jobs.readResult("work");
            var readers = IntStream.range(0, 8)
                    .mapToObj(i -> pool.submit(() -> (i % 2 == 0 ? jobs : peer).readResult("work")))
                    .toList();
            for (var reader : readers) assertEquals(expected, reader.get());
            var gate = new CountDownLatch(1);
            var takers = IntStream.range(0, 8)
                    .mapToObj(i -> pool.submit(() -> {
                        gate.await();
                        try {
                            return (i % 2 == 0 ? jobs : peer).takeResult("work");
                        } catch (HttpStatusException refused) {
                            assertTrue(
                                    refused.statusCode() == 400 || refused.statusCode() == 409, refused.getMessage());
                            return null;
                        }
                    }))
                    .toList();
            gate.countDown();
            int successes = 0;
            for (var attempt : takers) {
                var response = attempt.get();
                if (response != null) {
                    successes++;
                    assertEquals(expected, response);
                }
            }
            assertEquals(1, successes);
            assertNull(peer.taskStatus("work"));
            assertFalse(jobs.releaseResult("work"));
            var local = DurableTasks.on(a);
            assertTrue(local.submitTask("private", task, List.of("next"), List.of(), Duration.ofHours(1))
                    .created());
            await(() -> peer.taskStatus("private").state().equals("SUCCEEDED"));
            assertEquals(peer.readResult("private"), local.readResult("private"));
            assertEquals(
                    403,
                    assertThrows(HttpStatusException.class, () -> peer.takeResult("private"))
                            .statusCode());
            assertEquals(
                    403,
                    assertThrows(HttpStatusException.class, () -> peer.releaseResult("private"))
                            .statusCode());
            assertTrue(local.releaseResult("private"));
            assertNull(peer.taskStatus("private"));
        }
    }

    @Test
    void retentionCancellationAndDisposalAreDistinctFromSchedules() throws Exception {
        try (var a = start("first", 0);
                var b = start("next", 1);
                var one = http(a);
                var client = Nuntius.connect(url(one), OP)) {
            await(() -> a.members().size() == 2 && a.isReady() && b.isReady());
            var jobs = DurableTasks.on(client);
            var local = DurableTasks.on(a);
            var task = deploy(a, example.MemberName.class);
            jobs.submitTask("short", task, List.of(), List.of(), Duration.ofMillis(100));
            await(() -> jobs.taskStatus("short").state().equals("EXPIRED"));
            assertEquals(
                    410,
                    assertThrows(HttpStatusException.class, () -> jobs.takeResult("short"))
                            .statusCode());
            assertTrue(jobs.releaseResult("short"));
            a.jobs().submitDetached("waiting", JobDefinition.of(ctx -> {
                Thread.sleep(60_000);
                return null;
            }));
            await(() -> jobs.taskStatus("waiting").state().equals("RUNNING"));
            assertThrows(IllegalStateException.class, () -> local.releaseResult("waiting"));
            assertThrows(IllegalStateException.class, () -> local.takeResult("waiting"));
            assertTrue(jobs.cancelTask("waiting"));
            assertTrue(jobs.cancelTask("waiting"));
            assertEquals("CANCELLED", jobs.taskStatus("waiting").state());
            assertTrue(jobs.releaseResult("waiting"));
            a.jobs().submitDetached("failure", JobDefinition.of(ctx -> {
                throw new IllegalArgumentException("bad");
            }));
            await(() -> jobs.taskStatus("failure").state().equals("FAILED"));
            assertEquals(
                    409,
                    assertThrows(HttpStatusException.class, () -> jobs.takeResult("failure"))
                            .statusCode());
            assertTrue(jobs.releaseResult("failure"));
            a.jobs().schedule("night", "0 0 * * *", ctx -> 1);
            assertThrows(IllegalArgumentException.class, () -> local.cancelTask("night"));
            assertThrows(IllegalArgumentException.class, () -> local.releaseResult("night"));
            assertThrows(IllegalArgumentException.class, () -> local.takeResult("night"));
            assertNotNull(a.jobs().status("night"));
        }
    }

    private record DelayedValue(String contents) {
        private static final CountDownLatch PROJECTING = new CountDownLatch(1);
        private static final CountDownLatch RESUME = new CountDownLatch(1);

        @Override
        public String toString() {
            PROJECTING.countDown();
            try {
                if (!RESUME.await(20, TimeUnit.SECONDS)) throw new IllegalStateException("Timed out projecting result");
                return contents;
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(stopped);
            }
        }
    }

    @Test
    void aSlowTakeCannotRemoveAnotherExecutionThatReusedTheName() throws Exception {
        try (var a = start("first", 0);
                var b = start("next", 1);
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            await(() -> a.members().size() == 2 && a.isReady() && b.isReady());
            var jobs = DurableTasks.on(a);
            var peer = DurableTasks.on(b);
            a.jobs()
                    .submitDetached(
                            "name",
                            JobDefinition.of(ctx -> new DelayedValue("old")).controlledBy("next"));
            await(() -> jobs.taskStatus("name").state().equals("SUCCEEDED"));
            var slow = pool.submit(() -> assertThrows(IllegalStateException.class, () -> jobs.takeResult("name")));
            try {
                assertTrue(DelayedValue.PROJECTING.await(10, TimeUnit.SECONDS));
                assertTrue(peer.releaseResult("name"));
                a.jobs().submitDetached("name", JobDefinition.of(ctx -> {
                    ctx.<String, String>map("report").put("city", "Lyon");
                    return new ClusterJobs.MapOutput("report", 1);
                }));
                await(() -> jobs.taskStatus("name").state().equals("SUCCEEDED"));
            } finally {
                DelayedValue.RESUME.countDown();
            }
            slow.get();
            assertEquals(new JobResult(null, "report", 1), jobs.takeResult("name"));
            assertEquals("Lyon", a.map("report").get("city"));
            assertNull(jobs.taskStatus("name"));
        }
    }

    @Test
    void aLostTakeResponseIsNeverRetried() throws Exception {
        try (var a = start("first", 0);
                var b = start("next", 1)) {
            await(() -> a.members().size() == 2 && a.isReady() && b.isReady());
            var jobs = DurableTasks.on(a);
            jobs.submitTask("value", deploy(a, example.MemberName.class));
            await(() -> jobs.taskStatus("value").state().equals("SUCCEEDED"));
            var upstream = new CompletableFuture<JobResult>();
            var calls = new AtomicInteger();
            var relay = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            relay.createContext("/portable/task/take", ex -> {
                try (ex) {
                    calls.incrementAndGet();
                    ex.getRequestBody().readAllBytes();
                    upstream.complete(jobs.takeResult("value"));
                    ex.sendResponseHeaders(200, 0);
                    ex.getResponseBody().write('+');
                } catch (Exception failure) {
                    upstream.completeExceptionally(failure);
                }
            });
            relay.start();
            try (var client = Nuntius.connect(
                    URI.create("http://127.0.0.1:" + relay.getAddress().getPort()), OP)) {
                assertThrows(
                        UnknownOutcomeException.class,
                        () -> DurableTasks.on(client).takeResult("value"));
            } finally {
                relay.stop(0);
            }
            assertNotNull(upstream.get(5, TimeUnit.SECONDS).value());
            assertNull(jobs.taskStatus("value"));
            assertEquals(1, calls.get());
        }
    }
}
