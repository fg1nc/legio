package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.compute.ComputeAccess;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Deploying, listing, undeploying and retaining applications on three real nodes in this JVM. Tasks
 * signal through the static latches below: every node runs in the same JVM.
 */
class ApplicationsTest {

    private static final Map<String, CountDownLatch> STARTED = new ConcurrentHashMap<>();
    private static final Map<String, CountDownLatch> RELEASE = new ConcurrentHashMap<>();

    /** A class file that is never loaded: the tasks below come from the test's class path. */
    private static final Map<String, byte[]> CLASSES =
            Map.of("tools.Marker", new byte[] {(byte) 0xCA, (byte) 0xFE}, "tools.Other", new byte[] {1, 2, 3});

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "apps-" + UUID.randomUUID();
    private final String run = UUID.randomUUID().toString();

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
        STARTED.remove(run);
        RELEASE.remove(run);
    }

    @Test
    void undeployFreesTheLoadersOnEveryMemberLetsRunningTasksFinishAndRefusesNewOnes() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode c = start(ports[2], ports);
        List<LegioNode> nodes = List.of(a, b, c);
        awaitMembers(3, a, b, c);
        Applications apps = a.applications();
        Instant before = Instant.now().minusSeconds(1);
        for (String name : List.of("io.fginc.legio.compute.Jobs", "io.fginc.legio.engine.Compute")) {
            assertThrows(IllegalArgumentException.class, () -> apps.deploy("tools-v1", Map.of(name, new byte[] {1})));
        }
        assertTrue(apps.deploy("tools-v1", CLASSES));

        // list: one application, its class count and size, deployed just now.
        List<Applications.Application> list = c.applications().list();
        assertEquals(1, list.size());
        Applications.Application tools = list.getFirst();
        assertEquals("tools-v1", tools.id());
        assertEquals(2, tools.classes());
        assertEquals(5, tools.bytes());
        assertTrue(
                !tools.deployedAt().isBefore(before) && !tools.deployedAt().isAfter(Instant.now()), tools.toString());

        // Every member opens the application's loader.
        for (CompletableFuture<String> f : a.executor()
                .broadcast(apps.task("tools-v1", ctx -> ctx.member().uuid().toString()))
                .values()) {
            f.get(10, TimeUnit.SECONDS);
        }
        for (LegioNode n : nodes) {
            assertEquals(java.util.Set.of("tools-v1"), ComputeAccess.openLoaders(n.applications()));
        }

        // A task of the application is running on b.
        String id = run;
        STARTED.put(id, new CountDownLatch(1));
        RELEASE.put(id, new CountDownLatch(1));
        CompletableFuture<String> running = a.executor().submitToMember(b.localMember(), apps.task("tools-v1", ctx -> {
            STARTED.get(id).countDown();
            RELEASE.get(id).await();
            return "finished";
        }));
        assertTrue(STARTED.get(id).await(10, TimeUnit.SECONDS));

        // undeploy from another member: gone from the map and from every member's loaders.
        assertTrue(c.applications().undeploy("tools-v1"));
        assertFalse(b.applications().undeploy("tools-v1"), "already undeployed");
        assertFalse(a.applications().undeploy("never-deployed"));
        assertEquals(List.of(), a.applications().list());
        await(
                "loaders closed",
                () -> nodes.stream()
                        .allMatch(
                                n -> ComputeAccess.openLoaders(n.applications()).isEmpty()));

        // New submissions are refused on every member, with a clear error.
        for (LegioNode n : nodes) {
            ExecutionException e = assertThrows(
                    ExecutionException.class,
                    () -> a.executor()
                            .submitToMember(n.localMember(), apps.task("tools-v1", ctx -> "ran"))
                            .get(10, TimeUnit.SECONDS));
            assertInstanceOf(LegioException.class, e.getCause());
            assertEquals("Application not deployed: tools-v1", e.getCause().getMessage());
        }

        // The running task finishes with the classes it started with.
        RELEASE.get(id).countDown();
        assertEquals("finished", running.get(10, TimeUnit.SECONDS));

        // The id is free again.
        assertTrue(b.applications().deploy("tools-v1", Map.of("tools.Marker", new byte[] {7})));
        assertEquals(1, a.applications().list().getFirst().bytes());
        assertEquals(
                "ran",
                a.executor()
                        .submitToMember(c.localMember(), apps.task("tools-v1", ctx -> "ran"))
                        .get(10, TimeUnit.SECONDS));
    }

    @Test
    void detachedMapperAndReducerRunWithTheDeployedApplication() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        awaitMembers(2, a, b);
        a.memberMap("payments").put("a", 42L);
        var apps = a.applications();
        assertTrue(apps.deploy("payments-v1", CLASSES));
        PartitionMapper<String, Long, Long> sum = entries -> {
            requireApplicationLoader();
            return entries.mapToLong(Map.Entry::getValue).sum();
        };
        var task = Mandatum.aggregate("payments", apps.mapper("payments-v1", sum), (left, right) -> {
            requireApplicationLoader();
            return left + right;
        });
        var definition = JobDefinition.of(apps.task("payments-v1", task));
        a.jobs().submitDetached(run, definition);
        await("finished", () -> a.jobs().status(run).state().terminal());
        assertEquals(42L, a.jobs().result(run));
        assertTrue(ComputeAccess.openLoaders(b.applications()).contains("payments-v1"));
    }

    private static void requireApplicationLoader() {
        if (!(Thread.currentThread().getContextClassLoader() instanceof Applications.Classes)) {
            throw new IllegalStateException("missing application class loader");
        }
    }

    @Test
    void retainKeepsTheMostRecentVersionsOfAPrefix() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        awaitMembers(2, a, b);
        // Deployed in this order from alternating members: each one after the previous one.
        assertTrue(a.applications().deploy("tools-v10", CLASSES));
        assertTrue(b.applications().deploy("tools-v2", CLASSES));
        assertTrue(a.applications().deploy("tools-v3", CLASSES));
        assertTrue(b.applications().deploy("other-v1", CLASSES));

        // Most recent is the latest deployment, not the greatest id.
        assertEquals(List.of("tools-v10"), b.applications().retain("tools-", 2));
        assertEquals(
                List.of("other-v1", "tools-v2", "tools-v3"),
                a.applications().list().stream()
                        .map(Applications.Application::id)
                        .toList());
        assertEquals(List.of(), a.applications().retain("tools-", 2));
        assertEquals(List.of("tools-v3", "tools-v2"), a.applications().retain("tools-", 0));
        assertEquals(
                List.of("other-v1"),
                b.applications().list().stream()
                        .map(Applications.Application::id)
                        .toList());
        assertThrows(IllegalArgumentException.class, () -> a.applications().retain("", 1));
        assertThrows(IllegalArgumentException.class, () -> a.applications().retain("tools-", -1));
    }

    private LegioNode start(int port, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static void awaitMembers(int count, LegioNode... nodes) {
        await(count + " members", () -> {
            for (LegioNode n : nodes) {
                if (!n.isReady()
                        || n.members().size() != count
                        || n.serviceDirectory().targets(ClusterExecutor.SERVICE).size() != count) return false;
            }
            return true;
        });
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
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
