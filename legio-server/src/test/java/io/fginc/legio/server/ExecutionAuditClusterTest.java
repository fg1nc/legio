package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.server.spi.AdminAction;
import io.fginc.legio.server.spi.ServerExtension;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Three real members, each with a separate extension. Only the test gates and observations are shared. */
@Timeout(120)
class ExecutionAuditClusterTest {
    private static final List<String> IDS = List.of("one", "two", "three");
    private static final Map<String, Gate> GATES = new ConcurrentHashMap<>();

    private static class Gate {
        final AtomicInteger attempts = new AtomicInteger();
        final CountDownLatch release = new CountDownLatch(1);
    }

    private record Event(String host, AdminAction action, UUID execution) {}

    private record Witness(String host, List<Event> events) implements ServerExtension, ServerExtension.Provider {
        @Override
        public String name() {
            return "witness";
        }

        @Override
        public int contract() {
            return CONTRACT;
        }

        @Override
        public ServerExtension start(Map<String, String> environment) {
            return this;
        }

        @Override
        public Optional<BiConsumer<AdminAction, UUID>> executionAudit() {
            return Optional.of((action, id) -> events.add(new Event(host, action, id)));
        }
    }

    private final Map<String, LegioNode> nodes = new LinkedHashMap<>();
    private final Map<String, Extensions> extensions = new LinkedHashMap<>();
    private final List<Event> events = new CopyOnWriteArrayList<>();
    private final String name = "private-job-" + UUID.randomUUID();
    private final Gate gate = new Gate();

    @BeforeEach
    void start() throws InterruptedException {
        GATES.put(name, gate);
        var cluster = UUID.randomUUID().toString();
        int[] ports = TestPorts.free(IDS.size());
        for (String id : IDS) {
            var config = LegioConfig.builder()
                    .service(io.fginc.legio.ClusterExecutor.SERVICE)
                    .nodeId(id)
                    .clusterName(cluster)
                    .bindAddress("127.0.0.1")
                    .publicAddress("127.0.0.1")
                    .port(ports[nodes.size()])
                    .portAutoIncrement(false)
                    .persistIdentity(false)
                    .multicast(false)
                    .banner(false);
            for (int port : ports) config.seeds("127.0.0.1:" + port);
            var extension =
                    Extensions.start(Map.of("LEGIO_EXTENSIONS", "witness"), List.of(() -> new Witness(id, events)));
            extensions.put(id, extension);
            var node = LegioNode.start(config.build());
            nodes.put(id, node);
            extension.joined(node);
        }
        await("cluster ready", this::ready);
    }

    private boolean ready() {
        return nodes.values().stream()
                .allMatch(node -> node.isReady() && node.members().size() == nodes.size());
    }

    @AfterEach
    void close() {
        gate.release.countDown();
        extensions.values().forEach(Extensions::close);
        nodes.values().forEach(LegioNode::close);
        GATES.remove(name);
    }

    private static JobDefinition gated(String key) {
        return JobDefinition.of(ctx -> {
                    var gate = GATES.get(key);
                    gate.attempts.incrementAndGet();
                    gate.release.await();
                    return "private-result";
                })
                .controlledBy("one", "two", "three");
    }

    @Test
    void oneExecutionAcrossRetriesAndChangeOfCoordinator() throws Exception {
        var submitter = nodes.get("one").jobs();
        var job = gated(name);
        assertTrue(submitter.submitDetached(name, job).created());
        await(
                "running",
                () -> gate.attempts.get() == 1 && submitter.status(name).state() == State.RUNNING);
        var owner = submitter.status(name).owner();
        assertTrue(nodes.containsKey(owner), owner);
        await("submission", () -> !events.isEmpty());
        UUID execution = events.getFirst().execution();
        for (var node : nodes.values()) {
            assertEquals(Optional.of(execution), node.jobs().executionId(name));
        }
        extensions.remove(owner).close();
        var leaving = nodes.remove(owner);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var stopped = pool.submit(leaving::shutdown);
            var observer = nodes.values().iterator().next().jobs();
            try {
                await(
                        "new coordinator",
                        () -> ready()
                                && gate.attempts.get() >= 2
                                && observer.status(name).state() == State.RUNNING
                                && !owner.equals(observer.status(name).owner()));
                assertEquals(Optional.of(execution), observer.executionId(name));
                assertFalse(observer.submitDetached(name, job).created());
                assertEquals(1, events.size(), "A retry is neither a result nor a second submission");
            } finally {
                gate.release.countDown();
            }
            stopped.get(30, TimeUnit.SECONDS);
            await("committed success", () -> observer.status(name).state() == State.SUCCEEDED);
            assertEquals("private-result", observer.result(name));
            assertEquals(execution, pair(0, "succeeded"));
            assertNotEquals(owner, events.getLast().host());
        }
    }

    @Test
    void immediateResultsAndNameReuseKeepDistinctIdentities() throws Exception {
        var jobs = nodes.get("one").jobs();
        var success = JobDefinition.of(ctx -> "private-result");
        assertTrue(jobs.submitDetached(name, success).created());
        await("success", () -> jobs.status(name).state() == State.SUCCEEDED);
        UUID first = pair(0, "succeeded");
        assertFalse(jobs.submitDetached(name, success).created());
        assertFalse(jobs.cancel(name));
        var failure = JobDefinition.of(ctx -> {
            throw new IllegalStateException("private-error");
        });
        assertThrows(JobRefusedException.class, () -> jobs.submitDetached(name, failure));
        assertTrue(jobs.remove(name));
        assertTrue(jobs.submitDetached(name, failure).created());
        await("failure", () -> jobs.status(name).state() == State.FAILED);
        assertTrue(jobs.status(name).error().contains("private-error"));
        UUID second = pair(2, "failed");
        assertNotEquals(first, second);
        assertEquals(Optional.of(second), jobs.executionId(name));
    }

    @Test
    void removalWithoutOutcomeIsUnknownAndCancellationIsConfirmed() throws Exception {
        var jobs = nodes.get("one").jobs();
        var controller = nodes.get("two").jobs();
        var job = gated(name);
        assertTrue(jobs.submitDetached(name, job).created());
        await("running", () -> gate.attempts.get() == 1);
        assertTrue(controller.remove(name));
        assertNull(jobs.status(name));
        assertTrue(jobs.executionId(name).isEmpty());
        UUID forgotten = pair(0, "unknown");
        assertTrue(jobs.submitDetached(name, job).created());
        await("second run", () -> gate.attempts.get() >= 2);
        assertTrue(controller.cancel(name));
        assertTrue(controller.cancel(name));
        assertEquals(State.CANCELLED, jobs.status(name).state());
        assertNotEquals(forgotten, pair(2, "cancelled"));
    }

    @Test
    void concurrentSubmissionsAndCompletionRacingCancellationHaveOneOutcome() throws Exception {
        var job = gated(name);
        var one = nodes.get("one").jobs();
        var two = nodes.get("two").jobs();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var ready = new CountDownLatch(1);
            var first = pool.submit(() -> {
                ready.await();
                return one.submitDetached(name, job).created();
            });
            var second = pool.submit(() -> {
                ready.await();
                return two.submitDetached(name, job).created();
            });
            ready.countDown();
            assertNotEquals(first.get(), second.get());
            await("one attempt", () -> gate.attempts.get() == 1);
            var cancel = pool.submit(() -> two.cancel(name));
            gate.release.countDown();
            boolean cancelled = cancel.get();
            State outcome = cancelled ? State.CANCELLED : State.SUCCEEDED;
            await("committed outcome", () -> one.status(name).state() == outcome);
            pair(0, cancelled ? "cancelled" : "succeeded");
        }
    }

    private UUID pair(int offset, String outcome) throws InterruptedException {
        await(outcome, () -> events.size() >= offset + 2);
        assertEquals(offset + 2, events.size(), events::toString);
        var start = events.get(offset);
        var end = events.get(offset + 1);
        assertEquals("submitted", start.action().result());
        assertEquals(outcome, end.action().result());
        assertNotNull(start.execution());
        assertEquals(start.execution(), end.execution());
        for (var event : List.of(start, end)) {
            var action = event.action();
            assertEquals(event.host(), action.member());
            assertEquals("compute.execution", action.action());
            assertEquals(0, action.status());
            assertEquals("cluster", action.actor());
            assertEquals("", action.source());
            assertFalse(action.toString().contains("private-"));
        }
        return start.execution();
    }

    private void await(String stage, BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!done.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail("Timed out waiting for " + stage + ", events " + events);
            Thread.sleep(25);
        }
    }
}
