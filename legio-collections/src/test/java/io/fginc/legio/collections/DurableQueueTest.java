package io.fginc.legio.collections;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.Redundancy;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.collections.api.CollectionCounts;
import io.fginc.legio.collections.api.DurableQueue;
import io.fginc.legio.querycache.QueryCache;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(120)
class DurableQueueTest {
    private static final Duration LEASE = Duration.ofSeconds(30);
    private final String cluster = UUID.randomUUID().toString();
    private final int[] ports = TestPorts.free(3);

    @TempDir
    Path root;

    private static LegioConfig.Builder member(String cluster, int port, int seed) {
        return LegioConfig.builder()
                .clusterName(cluster)
                .multicast(false)
                .persistIdentity(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .seeds("127.0.0.1:" + seed)
                .partitionCount(17)
                .banner(false);
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() >= end) fail("Timed out waiting for cluster or queue");
            Thread.sleep(25);
        }
    }

    private static boolean replicated(LegioNode a, LegioNode b, int members) {
        return List.of(a, b).stream().allMatch(n -> n.members().size() == members && n.isReady())
                && a.clusterInfo().join().redundancy() == Redundancy.SAFE;
    }

    @Test
    void aMissingBackupDoesNotSilentlyTurnTheQueueIntoALocalOne() throws Exception {
        try (var a = LegioNode.start(
                member(cluster, ports[0], ports[0]).backupCount(1).build())) {
            await(a::isReady);
            var queue = DurableQueue.<String>on(a, "work", 2);
            assertThrows(LegioException.class, () -> queue.offer("one"));
            assertThrows(IllegalArgumentException.class, () -> a.memberMap(DurableQueue.STORAGE));
            assertEquals(0, CollectionCounts.from(a.info()).queues());
        }
    }

    @Test
    void concurrentReservationKeepsTheHeadAndRejectsLateAcknowledgements() throws Exception {
        try (var a = LegioNode.start(member(cluster, ports[0], ports[0]).build());
                var b = LegioNode.start(member(cluster, ports[1], ports[0]).build());
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            await(() -> replicated(a, b, 2));
            var first = DurableQueue.<String>on(a, "work", 2);
            var second = DurableQueue.<String>on(b, "work", 2);
            var id = first.offer("one");
            assertNotNull(id);
            assertTrue(a.<String>memberQueue("work", 2).offer("independent"));
            assertEquals(2, CollectionCounts.from(a.clusterInfo().join()).queues());
            var gate = new CountDownLatch(1);
            var attempts = IntStream.range(0, 8)
                    .mapToObj(i -> pool.submit(() -> {
                        gate.await();
                        return (i % 2 == 0 ? first : second).reserve(LEASE);
                    }))
                    .toList();
            gate.countDown();
            var successes = new java.util.ArrayList<DurableQueue.Delivery<String>>();
            for (var attempt : attempts) {
                var value = attempt.get();
                if (value != null) successes.add(value);
            }
            assertEquals(1, successes.size());
            var head = successes.getFirst();
            assertEquals(id, head.id());
            assertNotNull(second.offer("two"));
            assertNull(first.offer("full"));
            assertNull(second.reserve(LEASE));
            assertFalse(second.acknowledge(UUID.randomUUID()));
            assertTrue(first.release(head.receipt()));
            var retry = second.reserve(LEASE);
            assertEquals(id, retry.id());
            assertNotEquals(head.receipt(), retry.receipt());
            assertFalse(first.acknowledge(head.receipt()));
            assertFalse(first.release(head.receipt()));
            assertTrue(first.acknowledge(retry.receipt()));
            assertFalse(second.acknowledge(retry.receipt()));
            var last = first.reserve(LEASE);
            assertEquals("two", last.value());
            assertTrue(second.acknowledge(last.receipt()));
            assertNull(first.reserve(LEASE));
            assertThrows(IllegalArgumentException.class, () -> first.reserve(Duration.ZERO));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> DurableQueue.on(b, "work", 1).offer("X"));
            assertThrows(IllegalArgumentException.class, () -> DurableQueue.on(a, "__legio.data", 1));
        }
    }

    @Test
    void aCompleteRestartRetainsOnlyUnacknowledgedItems() throws Exception {
        var config = member(cluster, ports[0], ports[0])
                .nodeId("one")
                .backupCount(0)
                .persistIdentity(true)
                .dataDir(root.resolve("data"))
                .persistentMaps(DurableQueue.STORAGE)
                .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
                .build();
        UUID pending;
        UUID token;
        try (var a = LegioNode.start(config)) {
            await(a::isReady);
            var queue = DurableQueue.<String>on(a, "work", 2);
            queue.offer("done");
            pending = queue.offer("pending");
            assertTrue(queue.acknowledge(queue.reserve(LEASE).receipt()));
            token = queue.reserve(Duration.ofMillis(1)).receipt();
        }
        try (var b = LegioNode.start(config)) {
            await(b::isReady);
            var queue = DurableQueue.<String>on(b, "work", 2);
            var next = queue.reserve(LEASE);
            assertNotNull(next);
            assertEquals(pending, next.id());
            assertEquals("pending", next.value());
            assertFalse(queue.acknowledge(token));
            assertTrue(queue.acknowledge(next.receipt()));
            assertNull(queue.reserve(LEASE));
        }
    }

    /** Runs in the process about to die. No shutdown hook, release or acknowledgement. */
    public static void main(String[] args) throws Exception {
        try (var victim = LegioNode.start(member(args[0], Integer.parseInt(args[1]), Integer.parseInt(args[2]))
                .nodeId("victim")
                .build())) {
            await(() -> victim.isReady() && victim.members().size() == 3);
            var signal = victim.<String, String>memberMap("signals");
            await(() -> signal.containsKey("name"));
            String name = signal.get("name");
            var data = victim.<String, String>memberMap("orders");
            if (!data.ownerOf(name).orElseThrow().equals(victim.localMember()))
                throw new IllegalStateException("Not primary");
            var queue = DurableQueue.<String>on(victim, name, 2);
            var reservation = Objects.requireNonNull(queue.reserve(Duration.ofSeconds(2)));
            signal.put("expiresAt", Long.toString(reservation.expiresAt()));
            signal.put("receipt", reservation.receipt().toString());
            new CountDownLatch(1).await();
        }
    }

    @Test
    void killOwnerAfterReserveAndRecoverBothQueueAndFilteredView() throws Exception {
        try (var a = LegioNode.start(member(cluster, ports[0], ports[0]).build());
                var b = LegioNode.start(member(cluster, ports[1], ports[0]).build())) {
            var log = root.resolve("victim.log");
            var child = new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java")
                                    .toString(),
                            "-cp",
                            System.getProperty("legio.collections.test.runtime"),
                            DurableQueueTest.class.getName(),
                            cluster,
                            Integer.toString(ports[2]),
                            Integer.toString(ports[0]))
                    .directory(root.toFile())
                    .redirectErrorStream(true)
                    .redirectOutput(log.toFile())
                    .start();
            try {
                await(() -> !child.isAlive() || replicated(a, b, 3));
                assertTrue(child.isAlive(), Files.readString(log));
                var orders = a.<String, String>memberMap("orders");
                String name = IntStream.range(0, 1000)
                        .mapToObj(i -> "work-" + i)
                        .filter(k -> orders.ownerOf(k).orElseThrow().uuid().equals("victim"))
                        .findFirst()
                        .orElseThrow();
                assertEquals(
                        "victim",
                        MemberContext.of(a)
                                .maps(BufferCommands.SERVICE)
                                .dataMap(BufferCommands.DURABLE_QUEUES)
                                .ownerOf(name)
                                .orElseThrow()
                                .uuid());
                var queue = DurableQueue.<String>on(a, name, 2);
                var first = queue.offer("one");
                var second = queue.offer("two");
                var signals = a.<String, String>memberMap("signals");
                orders.put(name, "late");
                orders.put("unrelated", "open");
                try (var view = QueryCache.open("late", b.map("orders"), new MapPredicate("this = 'late'"))) {
                    assertTrue(view.awaitReady(Duration.ofSeconds(30)));
                    assertEquals(Map.of(name, "late"), view.entries());
                    orders.put(name, "closed");
                    await(() -> view.size() == 0);
                    orders.put(name, "late");
                    await(() -> "late".equals(view.get(name)));
                    signals.put("name", name);
                    await(() -> !child.isAlive() || signals.containsKey("receipt"));
                    assertTrue(child.isAlive(), Files.readString(log));
                    var previous = UUID.fromString(signals.get("receipt"));
                    long expiresAt = Long.parseLong(signals.get("expiresAt"));
                    child.destroyForcibly().waitFor();
                    await(() -> replicated(a, b, 2));
                    assertNotEquals("victim", orders.ownerOf(name).orElseThrow().uuid());
                    orders.put("unrelated", "late");
                    orders.remove(name);
                    await(() -> view.state() == QueryCache.State.READY
                            && view.entries().equals(Map.of("unrelated", "late")));
                    orders.put(name, "late");
                    orders.put("unrelated", "open");
                    await(() -> view.state() == QueryCache.State.READY
                            && view.entries().equals(Map.of(name, "late")));
                    var recovered = DurableQueue.<String>on(b, name, 2);
                    await(() -> System.currentTimeMillis() >= expiresAt);
                    var retried = recovered.reserve(LEASE);
                    assertNotNull(retried);
                    assertEquals(first, retried.id());
                    assertEquals("one", retried.value());
                    assertFalse(queue.acknowledge(previous));
                    assertTrue(recovered.acknowledge(retried.receipt()));
                    var last = queue.reserve(LEASE);
                    assertEquals(second, last.id());
                    assertTrue(recovered.acknowledge(last.receipt()));
                    assertNull(queue.reserve(LEASE));
                }
            } finally {
                child.destroyForcibly().waitFor();
            }
        }
    }
}
