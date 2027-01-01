package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Compute.*;
import io.fginc.legio.api.Coordination;
import io.fginc.legio.api.Legio;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.operations.BatchOperations;
import io.fginc.legio.operations.BatchOperations.Action;
import io.fginc.legio.operations.DetachedBatches;
import io.fginc.legio.operations.DetachedBatches.BatchAction;
import io.fginc.legio.operations.StreamingOperations;
import io.fginc.legio.operations.StreamingOperations.Pipeline;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(90)
class PortableComputeTest {
    private static final String OP = "operator-compute-123456", READER = "reader-compute-123456";

    private static LegioConfig.Builder member(String cluster, int port) {
        return LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .service(io.fginc.legio.stream.api.Streams.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
    }

    private static HttpApi http(LegioNode node) throws Exception {
        return HttpApi.local(
                node,
                HttpSecurity.fromEnvironment(
                        Map.of("LEGIO_HTTP_TOKEN", OP, "LEGIO_HTTP_CLIENTS", "reader:" + READER + ":read=cities")),
                false);
    }

    private static URI url(HttpApi server) {
        return URI.create("http://127.0.0.1:" + server.port());
    }

    @FunctionalInterface
    interface Probe {
        boolean done() throws Exception;
    }

    private static void await(Probe p) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        while (!p.done()) {
            if (System.nanoTime() > deadline) fail("Timed out");
            Thread.sleep(25);
        }
    }

    private static final CountDownLatch RELEASE = new CountDownLatch(1);

    private record Gated() implements io.fginc.legio.batch.Batch.Function<Long> {
        @Override
        public Long apply(long index) throws InterruptedException {
            RELEASE.await();
            if (index == 6) throw new IllegalArgumentException("six");
            return index * 2;
        }
    }

    @Test
    void batchRightsRevisionAndPages() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = UUID.randomUUID().toString();
        String credentials = "read:" + READER + ":batch-read=run\ncontrol:" + OP + ":batch-control=run";
        var auth = HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_CLIENTS", credentials));
        try (var node = LegioNode.start(
                        member(cluster, ports[0]).nodeId("worker").build());
                var lite = LegioNode.start(member(cluster, ports[1])
                        .liteMember(true)
                        .computeWorker(false)
                        .seeds("127.0.0.1:" + ports[0])
                        .build());
                var server = HttpApi.local(node, auth, false);
                var remote = Nuntius.connect(url(server), OP);
                var reader = Nuntius.connect(url(server), READER)) {
            await(() -> node.members().size() == 2 && lite.isReady());
            var credits = new io.fginc.legio.batch.Batch.Credits(1, 1000000, 100000);
            var batch = new io.fginc.legio.batch.Batch<>(5, 8, new Gated());
            var job = batch.detached(credits, "rows").controlledBy("worker");
            lite.jobs().submitDetached("run", job);
            var read = DetachedBatches.on(reader);
            var control = DetachedBatches.on(remote);
            await(() -> read.batch("run").state().equals("RUNNING"));
            var view = read.batch("run");
            var denied = assertThrows(
                    HttpStatusException.class, () -> read.controlBatch("run", view.revision(), BatchAction.PAUSE));
            assertEquals(403, denied.statusCode());
            var paused = control.controlBatch("run", view.revision(), BatchAction.PAUSE);
            assertEquals("PAUSED", paused.state());
            var stale = assertThrows(
                    HttpStatusException.class, () -> control.controlBatch("run", view.revision(), BatchAction.CANCEL));
            assertEquals(409, stale.statusCode());
            var other = batch.detached(credits, "other-rows").controlledBy("worker");
            lite.jobs().submitDetached("other", other);
            var local = DetachedBatches.on(node);
            await(() -> local.batch("other").state().equals("RUNNING"));
            String current = local.batch("other").revision();
            var cancelled = local.controlBatch("other", current, BatchAction.CANCEL);
            assertEquals("CANCELLED", cancelled.state());
            var resumed = control.controlBatch("run", paused.revision(), BatchAction.RESUME);
            assertEquals(2, resumed.history().size());
            RELEASE.countDown();
            await(() -> read.batch("run").state().equals("SUCCEEDED"));
            String revision = read.batch("run").revision();
            var page = read.batchPage("run", revision, 5, 2);
            assertEquals("10", page.getFirst().value());
            assertEquals("six", page.getLast().message());
            assertEquals(1, read.batchPage("run", revision, 7, 2).size());
            assertTrue(read.batchPage("run", revision, 8, 2).isEmpty());
            assertThrows(HttpStatusException.class, () -> read.batchPage("run", revision, 5, 257));
            assertThrows(HttpStatusException.class, () -> read.batch("other"));
            assertThrows(HttpStatusException.class, () -> read.durableProgress("other"));
            assertNull(read.durableProgress("run"), "this batch stays in memory");
            var endpoint = url(server).resolve("/batches/open?id=run");
            var request = java.net.http.HttpRequest.newBuilder(endpoint)
                    .header("Authorization", "Bearer " + READER)
                    .build();
            try (var http = java.net.http.HttpClient.newHttpClient()) {
                var response = http.send(request, java.net.http.HttpResponse.BodyHandlers.ofString());
                assertEquals(200, response.statusCode());
                assertTrue(response.body().contains(revision));
            }
        } finally {
            RELEASE.countDown();
        }
    }

    @Test
    void plansRunOnTheMemberAndReturnTheSameTypedResults() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = UUID.randomUUID().toString();
        try (var node = LegioNode.start(member(cluster, ports[0]).build());
                var lite = LegioNode.start(member(cluster, ports[1])
                        .liteMember(true)
                        .seeds("127.0.0.1:" + ports[0])
                        .build());
                var server = http(node);
                var client = Nuntius.connect(url(server), OP);
                var reader = Nuntius.connect(url(server), READER)) {
            await(() -> node.members().size() == 2 && lite.isReady());
            node.map("cities").putAll(Map.of("FR", "Paris", "UK", "London", "FR2", "Paris"));
            var plan = new Query("cities", "this = 'Paris'", List.of("__key"), null, null, null);
            Table table = node.compute().query(plan, null, 1);
            assertEquals(1, table.rows().size());
            assertNotNull(table.next());
            for (Legio target : List.of(node, lite, client)) {
                var calc = target.compute();
                assertEquals(table, calc.query(plan, null, 1));
                assertEquals(1, calc.query(plan, table.next(), 1).rows().size());
                assertEquals(
                        1, calc.describe("cities", "London", null, 5).items().size());
                var aggregate = new Query("cities", "*", List.of(), Aggregate.COUNT, null, "this");
                assertEquals(node.compute().query(aggregate, null, 5), calc.query(aggregate, null, 5));
                assertEquals(
                        3,
                        BatchOperations.on(target).count("cities", Action.COUNT).count());
                assertEquals(
                        2,
                        BatchOperations.on(target)
                                .count("cities", Action.DISTINCT)
                                .count());
                String name = "edit-" + target.nextId();
                var edit = new Processor(Mutation.APPEND, "été\n");
                assertNull(calc.executeOnKey(name, "a", edit).previous());
                assertEquals(
                        List.of(new Change("a", "été\n"), new Change("b", null)),
                        calc.executeOnKeys(name, List.of("a", "b"), edit));
                assertEquals("été\nété\n", node.map(name).get("a"));
                assertEquals(
                        2,
                        calc.executeOnEntries(name, new Processor(Mutation.REMOVE, null))
                                .size());
                assertEquals(0, node.map(name).size());
            }
            assertEquals(table, reader.compute().query(plan, null, 1));
            assertEquals(
                    403,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> reader.compute()
                                            .executeOnKey("cities", "FR", new Processor(Mutation.REMOVE, null)))
                            .statusCode());
            assertEquals(
                    403,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> reader.compute()
                                            .query(new Query("private", "*", List.of(), null, null, null), null, 1))
                            .statusCode());
            assertEquals("Paris", node.map("cities").get("FR"));
            assertEquals(
                    400,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> client.compute()
                                            .query(
                                                    new Query("cities", "this.getClass()", List.of(), null, null, null),
                                                    null,
                                                    1))
                            .statusCode());
            var id = BatchOperations.on(client).startDataset("cities", Action.DISTINCT);
            await(() -> {
                var v = BatchOperations.on(client).outcome(id);
                return v != null && v.status().equals("SUCCEEDED");
            });
            assertEquals("2", BatchOperations.on(client).outcome(id).result());
            assertFalse(BatchOperations.on(client).cancelDataset(id));
            assertFalse(BatchOperations.on(client).datasets().isEmpty());
        }
    }

    @Test
    void submissionsUseOnlyClassesInTheNamedDeployment() throws Exception {
        try (var node = LegioNode.start(
                        member(UUID.randomUUID().toString(), TestPorts.one()).build());
                var server = http(node);
                var remote = Nuntius.connect(url(server), OP);
                var reader = Nuntius.connect(url(server), READER)) {
            var task = new Task("test-v1", "example.MemberName");
            try (var input = example.MemberName.class.getResourceAsStream("/example/MemberName.class")) {
                node.applications().deploy(task.application(), Map.of(task.className(), input.readAllBytes()));
            }
            var calc = remote.compute();
            assertEquals(node.compute().applications(), calc.applications());
            String uuid = node.localMember().uuid();
            for (var target : List.of(
                    new Destination(Target.MEMBER, uuid, null, null),
                    new Destination(Target.ALL, null, null, null),
                    new Destination(Target.KEY, null, "cities", "FR"),
                    new Destination(Target.ANY, null, null, null))) {
                assertEquals(uuid, calc.execute(task, target).getFirst().value());
            }
            assertThrows(
                    HttpStatusException.class,
                    () -> calc.execute(
                            new Task(task.application(), "java.lang.String"),
                            new Destination(Target.ANY, null, null, null)));
            assertEquals(
                    403,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> reader.compute().submit("job", task))
                            .statusCode());
            assertTrue(calc.submit("job", task));
            await(() -> calc.job("job").state().equals("SUCCEEDED"));
            assertEquals(uuid, calc.result("job").value());
            assertEquals(1, calc.jobs().size());
            assertFalse(calc.cancel("job"));
            assertTrue(calc.removeJob("job"));
            assertNull(calc.job("job"));
            assertTrue(calc.schedule("weekly", "0 1 * * *", task));
            assertTrue(calc.removeJob("weekly"));
            var waiting = new Task("service-v1", "example.WaitingTask");
            try (var input = example.WaitingTask.class.getResourceAsStream("/example/WaitingTask.class")) {
                node.applications().deploy(waiting.application(), Map.of(waiting.className(), input.readAllBytes()));
            }
            assertTrue(calc.service("watch", waiting));
            await(() -> "started".equals(node.map("signals").get("state")));
            assertTrue(calc.removeJob("watch"));
            await(() -> "stopped".equals(node.map("signals").get("state")));
            assertTrue(calc.undeploy(waiting.application()));
            assertTrue(calc.undeploy(task.application()));
            assertTrue(calc.applications().isEmpty());
        }
    }

    @Test
    void theResultOfAFailedJobIsItsErrorNotAServerFailure() throws Exception {
        try (var node = LegioNode.start(
                        member(UUID.randomUUID().toString(), TestPorts.one()).build());
                var server = http(node);
                var remote = Nuntius.connect(url(server), OP)) {
            var task = new Task("failing-v1", "example.FailingTask");
            try (var input = example.FailingTask.class.getResourceAsStream("/example/FailingTask.class")) {
                node.applications().deploy(task.application(), Map.of(task.className(), input.readAllBytes()));
            }
            var calc = remote.compute();
            assertTrue(calc.submit("boom", task));
            await(() -> calc.job("boom").state().equals("FAILED"));
            var recorded = assertThrows(
                    io.fginc.legio.JobFailedException.class, () -> node.jobs().result("boom"));
            assertTrue(recorded.getMessage().contains("boom"));
            try (var reader = Nuntius.connect(url(server), READER)) {
                var denied = assertThrows(
                        HttpStatusException.class, () -> reader.compute().result("boom"));
                assertEquals(403, denied.statusCode());
                assertFalse(denied.body().contains(recorded.getMessage()));
            }
            var failed = assertThrows(HttpStatusException.class, () -> calc.result("boom"));
            assertEquals(409, failed.statusCode());
            assertTrue(failed.body().contains("\"jobState\":\"FAILED\""), failed.body());
            assertTrue(failed.body().contains("Job failed: "), failed.body());
            assertTrue(failed.body().contains("boom"), failed.body());
            assertTrue(calc.removeJob("boom"));
            assertEquals(
                    400,
                    assertThrows(HttpStatusException.class, () -> calc.result("boom"))
                            .statusCode());
        }
    }

    @Test
    void topicPipelineFiltersAndCancels() throws Exception {
        try (var node = LegioNode.start(
                        member(UUID.randomUUID().toString(), TestPorts.one()).build());
                var server = http(node);
                var client = Nuntius.connect(url(server), OP)) {
            var calc = StreamingOperations.on(client);
            var stream = calc.startStream(new Pipeline("copy", "in", 8, "out", 8, "keep:"));
            assertTrue(calc.streams().stream().anyMatch(j -> j.id().equals(stream.id())));
            client.topic("in", 8).publish("skip");
            client.topic("in", 8).publish("keep:ok");
            try (var feed = node.topic("out", 8).subscribe()) {
                await(() -> {
                    var event = feed.poll();
                    if (event == null) return false;
                    assertEquals("keep:ok", event.value());
                    return true;
                });
            }
            calc.cancelStream(stream.id());
            await(() -> calc.stream(stream.id()).status().equals("CANCELLED"));
        }
    }

    private static LegioNode voter(String cluster, int port, int[] seeds) {
        var b = member(cluster, port).cpMemberCount(3).operationTimeout(Duration.ofSeconds(10));
        for (int seed : seeds) b.seeds("127.0.0.1:" + seed);
        return LegioNode.start(b.build());
    }

    @Test
    void independentOwnersReleasePermitsAndFencesOnExpiryAndClose() throws Exception {
        int[] ports = TestPorts.free(3);
        String cluster = UUID.randomUUID().toString();
        try (var a = voter(cluster, ports[0], ports);
                var b = voter(cluster, ports[1], ports);
                var c = voter(cluster, ports[2], ports);
                var server = http(a);
                var first = Nuntius.connect(url(server), OP);
                var second = Nuntius.connect(url(server), OP);
                var reader = Nuntius.connect(url(server), READER)) {
            Duration lease = Duration.ofSeconds(30);
            assertEquals(
                    403,
                    assertThrows(HttpStatusException.class, () -> reader.openSession(lease))
                            .statusCode());
            await(() -> c.members().size() == 3
                    && a.cp().groups().size() >= 2
                    && a.cp().groups().stream().allMatch(g -> g.leader() != null));
            try (var local = b.openSession(lease);
                    var other = second.openSession(lease)) {
                assertEquals(3, local.addAndGet("count", 3));
                assertTrue(other.compareAndSet("count", 3, 12));
                assertEquals(12, other.getAndAdd("count", -2));
                assertEquals(10, local.get("count"));
                assertTrue(other.initSemaphore("seats", 2));
                long fence;
                try (var owner = first.openSession(Duration.ofSeconds(2))) {
                    fence = owner.tryLock("resource", Duration.ofSeconds(1));
                    assertTrue(fence > 0);
                    assertEquals(fence, owner.tryLock("resource", Duration.ZERO));
                    owner.unlock("resource");
                    assertEquals(0, other.tryLock("resource", Duration.ofMillis(30)));
                    assertThrows(HttpStatusException.class, () -> other.unlock("resource"));
                    assertTrue(owner.tryAcquire("seats", 2, Duration.ZERO));
                    assertEquals(0, local.availablePermits("seats"));
                    owner.renew();
                    await(() -> !other.isLocked("resource"));
                    assertThrows(Coordination.Lost.class, owner::renew);
                }
                assertEquals(2, other.availablePermits("seats"));
                assertTrue(local.tryLock("resource", Duration.ZERO) > fence);
                local.unlock("resource");
                try (var owner = first.openSession(lease)) {
                    assertTrue(owner.tryAcquire("seats", 1, Duration.ZERO));
                }
                assertEquals(2, other.availablePermits("seats"));
                try (var temporary = Nuntius.connect(url(server), OP)) {
                    var session = temporary.openSession(lease);
                    fence = session.tryLock("resource", Duration.ZERO);
                    assertTrue(fence > 0);
                }
                assertTrue(other.tryLock("resource", Duration.ZERO) > fence);
                other.unlock("resource");
                assertNull(local.mapPut("m", "a", "A"));
                var updates = List.of(
                        new Coordination.Update("m", "a", "A", "B"), new Coordination.Update("n", "k", null, ""));
                assertTrue(other.transact(updates));
                assertFalse(other.transact(updates));
                assertEquals("B", local.mapGet("m", "a"));
                assertEquals("", other.mapGet("n", "k"));
                assertTrue(other.mapCompareAndSet("m", "a", "B", "C"));
                assertEquals(List.of("a"), other.mapKeys("m"));
                assertEquals("C", other.mapRemove("m", "a"));
                assertEquals(0, local.mapSize("m"));
            }
        }
    }

    /** Requests of both members fail while {@code cut}: neither has a majority. */
    @Test
    void aCutBetweenTwoMembersIsVisibleAndRefusesRequestsUntilTheyMeet() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = UUID.randomUUID().toString();
        var cut = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.function.UnaryOperator<LegioConfig.Builder> cuttable = c -> c.transportFactory(settings -> {
                    var real = io.fginc.legio.internal.net.TcpTransport.FACTORY.open(settings);
                    return new io.fginc.legio.spi.Transport() {
                        public int port() {
                            return real.port();
                        }

                        public void start(io.fginc.legio.spi.RequestHandler handler) {
                            real.start(handler);
                        }

                        public java.util.concurrent.CompletableFuture<byte[]> request(
                                io.fginc.legio.spi.Address to, byte[] payload, Duration timeout) {
                            return cut.get()
                                    ? java.util.concurrent.CompletableFuture.failedFuture(
                                            new java.net.ConnectException("cut"))
                                    : real.request(to, payload, timeout);
                        }

                        public void close() {
                            real.close();
                        }
                    };
                })
                .seeds("127.0.0.1:" + ports[0], "127.0.0.1:" + ports[1])
                .probeInterval(Duration.ofMillis(200))
                .probeTimeout(Duration.ofMillis(100))
                .syncInterval(Duration.ofMillis(500))
                .suspicionTimeout(Duration.ofSeconds(1));
        try (var a = LegioNode.start(
                        cuttable.apply(member(cluster, ports[0])).nodeId("one").build());
                var b = LegioNode.start(
                        cuttable.apply(member(cluster, ports[1])).nodeId("two").build());
                var first = http(a);
                var second = http(b);
                var one = Nuntius.connect(url(first), OP);
                var two = Nuntius.connect(url(second), OP)) {
            await(() -> a.members().size() == 2 && a.isReady() && b.isReady());
            var task = new Task("tasks", "example.WaitingTask");
            try (var bytes = example.WaitingTask.class.getResourceAsStream("/example/WaitingTask.class")) {
                a.applications().deploy("tasks", Map.of(task.className(), bytes.readAllBytes()));
            }
            var both = List.of("one", "two");
            assertTrue(one.compute().submitDetached("watch", task, both, both).created());
            await(() -> "started".equals(a.map("signals").get("state")));

            cut.set(true);
            for (var client : List.of(one, two)) {
                await(() -> client.compute().job("watch").state().equals("SUSPENDED"));
                String reason = client.compute().job("watch").error();
                assertTrue(reason.contains("1 of the 2 data members"), reason);
                for (var request : List.<org.junit.jupiter.api.function.Executable>of(
                        () -> client.compute().submitDetached("watch", task, both, both),
                        () -> client.compute().cancel("watch"),
                        () -> client.compute().removeJob("watch"))) {
                    var refused = assertThrows(HttpStatusException.class, request);
                    assertEquals(503, refused.statusCode());
                    assertTrue(refused.getMessage().contains("suspended"), refused.getMessage());
                }
            }

            cut.set(false);
            await(() -> one.compute().job("watch").attempts() == 2
                    && two.compute().job("watch").state().equals("RUNNING"));
            assertTrue(two.compute().cancel("watch"));
            assertEquals("CANCELLED", one.compute().job("watch").state());
        }
    }

    @Test
    void detachedReceiptSurvivesDisconnectAndPreservesMemberGrants() throws Exception {
        int[] ports = TestPorts.free(3);
        String cluster = UUID.randomUUID().toString();
        String seed = "127.0.0.1:" + ports[0];
        try (var a = LegioNode.start(member(cluster, ports[0]).nodeId("start").build());
                var b = LegioNode.start(
                        member(cluster, ports[1]).nodeId("morning").seeds(seed).build());
                var c = LegioNode.start(
                        member(cluster, ports[2]).nodeId("ops").seeds(seed).build());
                var start = http(a);
                var morning = http(b);
                var ops = http(c);
                var reader = Nuntius.connect(url(morning), OP);
                var controller = Nuntius.connect(url(ops), OP);
                var restricted = Nuntius.connect(url(start), READER)) {
            await(() -> a.members().size() == 3 && a.isReady() && b.isReady() && c.isReady());
            var task = new Task("tasks", "example.MemberName");
            var waiting = new Task("tasks", "example.WaitingTask");
            try (var t = example.MemberName.class.getResourceAsStream("/example/MemberName.class");
                    var w = example.WaitingTask.class.getResourceAsStream("/example/WaitingTask.class")) {
                a.applications()
                        .deploy(
                                "tasks",
                                Map.of(task.className(), t.readAllBytes(), waiting.className(), w.readAllBytes()));
            }
            var readers = List.of("morning", "another");
            var controllers = List.of("ops");
            assertEquals(
                    403,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> restricted.compute().submitDetached("job", task, readers, controllers))
                            .statusCode());
            assertNull(a.compute().job("job"));
            // Lose the response after the cluster has accepted the request. The client must not replay it.
            var accepted = new java.util.concurrent.CompletableFuture<Receipt>();
            var calls = new java.util.concurrent.atomic.AtomicInteger();
            var proxy = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
            proxy.createContext("/portable/compute/submit-detached", ex -> {
                try (ex;
                        var upstream = Nuntius.connect(url(start), OP)) {
                    calls.incrementAndGet();
                    ex.getRequestBody().readAllBytes();
                    accepted.complete(upstream.compute().submitDetached("job", task, readers, controllers));
                    ex.sendResponseHeaders(200, 0);
                    ex.getResponseBody().write('+');
                } catch (Exception failure) {
                    accepted.completeExceptionally(failure);
                }
            });
            proxy.start();
            try (var client = Nuntius.connect(
                    URI.create("http://127.0.0.1:" + proxy.getAddress().getPort()), OP)) {
                assertThrows(
                        io.fginc.legio.api.UnknownOutcomeException.class,
                        () -> client.compute().submitDetached("job", task, readers, controllers));
            } finally {
                proxy.stop(0);
            }
            assertEquals(1, calls.get());
            Receipt receipt = accepted.get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertTrue(receipt.created());
            var replay = reader.compute().submitDetached("job", task, List.of("another", "morning"), controllers);
            assertEquals(new Receipt("job", receipt.definition(), receipt.acceptedAt(), false), replay);
            assertEquals(
                    409,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> reader.compute().submitDetached("job", task, readers, List.of()))
                            .statusCode());
            await(() -> reader.compute().job("job").state().equals("SUCCEEDED"));
            assertEquals(1, reader.compute().job("job").steps());
            assertEquals(a.compute().result("job"), reader.compute().result("job"));
            assertEquals(
                    403,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> reader.compute().removeJob("job"))
                            .statusCode());
            assertFalse(controller.compute().cancel("job"));
            assertTrue(controller.compute().removeJob("job"));
            a.jobs()
                    .submitDetached(
                            "large",
                            io.fginc.legio.JobDefinition.of(ctx -> {
                                        ctx.<String, String>map("report").put("FR", "Paris");
                                        return new io.fginc.legio.ClusterJobs.MapOutput("report", 1);
                                    })
                                    .readableBy("morning"));
            await(() -> reader.compute().job("large").state().equals("SUCCEEDED"));
            assertEquals(new JobResult(null, "report", 1), reader.compute().result("large"));
            assertTrue(a.compute().removeJob("large"));
            Duration keep = Duration.ofMillis(200);
            var original = a.compute().submitDetached("short", task, readers, controllers, keep);
            await(() -> reader.compute().job("short").state().equals("EXPIRED"));
            assertEquals(
                    410,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> reader.compute().result("short"))
                            .statusCode());
            var expired = reader.compute().submitDetached("short", task, readers, controllers, keep);
            assertFalse(expired.created());
            assertEquals(original.acceptedAt(), expired.acceptedAt());
            assertEquals("EXPIRED", controller.compute().job("short").state());
            assertEquals(
                    409,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> reader.compute().submitDetached("short", task, readers, controllers))
                            .statusCode());
            assertTrue(controller.compute().removeJob("short"));
            try (var submitter = Nuntius.connect(url(start), OP)) {
                assertTrue(submitter
                        .compute()
                        .submitDetached("watch", waiting, List.of(), controllers)
                        .created());
            }
            await(() -> "started".equals(a.map("signals").get("state")));
            assertEquals(
                    403,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> reader.compute().job("watch"))
                            .statusCode());
            assertTrue(reader.compute().jobs().isEmpty());
            assertEquals(
                    403,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> reader.compute().result("watch"))
                            .statusCode());
            assertEquals(
                    403,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> reader.compute().cancel("watch"))
                            .statusCode());
            assertTrue(controller.compute().cancel("watch"));
            assertTrue(controller.compute().cancel("watch"));
            assertFalse(controller
                    .compute()
                    .submitDetached("watch", waiting, List.of(), controllers)
                    .created());
            assertEquals("CANCELLED", controller.compute().job("watch").state());
            var cancelled = assertThrows(
                    HttpStatusException.class, () -> controller.compute().result("watch"));
            assertEquals(409, cancelled.statusCode());
            assertTrue(cancelled.body().contains("\"jobState\":\"CANCELLED\""), cancelled.body());
            assertTrue(controller.compute().removeJob("watch"));
        }
    }

    @Test
    void isolatedDataMemberRefusesDetachedWorkBeforeAcceptance() throws Exception {
        try (var node = LegioNode.start(
                        member(UUID.randomUUID().toString(), TestPorts.one()).build());
                var server = http(node);
                var client = Nuntius.connect(url(server), OP)) {
            assertEquals(
                    503,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> client.compute()
                                            .submitDetached(
                                                    "solo",
                                                    new Task("test", "example.MemberName"),
                                                    List.of(),
                                                    List.of()))
                            .statusCode());
            assertNull(node.compute().job("solo"));
        }
    }
}
