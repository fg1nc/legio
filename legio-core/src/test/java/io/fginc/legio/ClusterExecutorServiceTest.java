package io.fginc.legio;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class ClusterExecutorServiceTest {

    // Real member in this JVM. Only the key travels, never the test's latches.
    private static final Map<String, Probe> PROBES = new ConcurrentHashMap<>();
    private final String id = UUID.randomUUID().toString();
    private final Probe probe = new Probe();
    private LegioNode node;
    private ExecutorService service;

    private static final class Probe {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch interrupted = new CountDownLatch(1);
        final AtomicInteger runs = new AtomicInteger();
    }

    private record Block(String id) implements Callable<Integer>, Serializable {
        @Override
        public Integer call() throws InterruptedException {
            Probe probe = PROBES.get(id);
            probe.started.countDown();
            try {
                if (!probe.release.await(20, SECONDS)) throw new AssertionError("not released");
                return 42;
            } catch (InterruptedException e) {
                probe.interrupted.countDown();
                throw e;
            }
        }
    }

    private record Increment(String id) implements Runnable, Serializable {
        @Override
        public void run() {
            PROBES.get(id).runs.incrementAndGet();
        }
    }

    private static Callable<Integer> number(int value) {
        return (Callable<Integer> & Serializable) () -> value;
    }

    private static Callable<Integer> failure() {
        return (Callable<Integer> & Serializable) () -> {
            throw new IllegalStateException("failed");
        };
    }

    @BeforeEach
    void start() {
        PROBES.put(id, probe);
        node = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.ClusterExecutor.SERVICE)
                .clusterName(id)
                .port(TestPorts.free(1)[0])
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .taskConcurrency(3)
                .build());
        service = node.executorService();
    }

    @AfterEach
    void stop() {
        probe.release.countDown();
        service.close();
        node.node().crash();
        PROBES.remove(id);
    }

    @Test
    void executesSerializableTasksAndKeepsThePresetResultLocal() throws Exception {
        service.execute(new Increment(id));
        assertNull(service.submit(new Increment(id)).get());
        Object local = new Object();
        assertSame(local, service.submit(new Increment(id), local).get());
        assertEquals(42, service.submit(number(42)).get());
        var failure = assertThrows(
                ExecutionException.class, () -> service.submit(failure()).get());
        assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertEquals("failed", failure.getCause().getMessage());
        service.close();
        assertEquals(3, probe.runs.get());
    }

    @Test
    void rejectsNonSerializableTasksAndCapturesBeforeDispatchingAnyMemberOfABatch() {
        Object capture = new Object();
        Callable<Integer> invalid = (Callable<Integer> & Serializable) capture::hashCode;
        Runnable invalidAction = (Runnable & Serializable) capture::hashCode;
        assertThrows(RejectedExecutionException.class, () -> service.execute(invalidAction));
        assertThrows(RejectedExecutionException.class, () -> service.submit(invalid));
        assertThrows(RejectedExecutionException.class, () -> service.submit(probe.runs::incrementAndGet));
        assertThrows(RejectedExecutionException.class, () -> service.invokeAll(List.of(number(1), invalid)));
        assertThrows(RejectedExecutionException.class, () -> service.invokeAny(List.of(number(1), invalid)));
        assertThrows(NullPointerException.class, () -> service.submit((Runnable) null));
        service.close();
        assertEquals(0, probe.runs.get());
        assertTrue(node.executor().activity(node.localMember()).join().isEmpty());
    }

    @Test
    void invokeAllKeepsOrderAndIndividualFailuresAndCancelsTimedOutWork() throws Exception {
        var answers = service.invokeAll(List.of(number(2), failure(), number(1)));
        assertEquals(2, answers.getFirst().get());
        assertThrows(ExecutionException.class, answers.get(1)::get);
        assertEquals(1, answers.getLast().get());
        assertTrue(service.invokeAll(List.of(new Block(id)), 50, MILLISECONDS)
                .getFirst()
                .isCancelled());
        assertTrue(service.invokeAll(List.of(number(1)), 0, SECONDS).getFirst().isCancelled());
    }

    @Test
    void invokeAnyIgnoresFailuresAndInterruptsUnfinishedTasks() throws Exception {
        String key = id;
        Callable<Integer> afterStart = (Callable<Integer> & Serializable) () -> {
            if (!PROBES.get(key).started.await(10, SECONDS)) throw new AssertionError("missing competitor");
            return 7;
        };
        assertEquals(7, service.invokeAny(List.of(new Block(id), failure(), afterStart)));
        assertTrue(probe.interrupted.await(10, SECONDS));
        assertEquals(1, service.invokeAny(List.of(number(1)), 10, SECONDS));
        assertThrows(ExecutionException.class, () -> service.invokeAny(List.of(failure(), failure())));
        assertThrows(IllegalArgumentException.class, () -> service.invokeAny(List.of()));
        assertThrows(TimeoutException.class, () -> service.invokeAny(List.of(new Block(id)), 50, MILLISECONDS));
        assertThrows(TimeoutException.class, () -> service.invokeAny(List.of(number(1)), 0, SECONDS));
    }

    @Test
    void cancelWithInterruptionReachesTheMember() throws Exception {
        Future<Integer> task = service.submit(new Block(id));
        assertTrue(probe.started.await(10, SECONDS));
        assertThrows(TimeoutException.class, () -> task.get(0, SECONDS));
        assertTrue(task.cancel(true));
        assertThrows(CancellationException.class, task::get);
        assertTrue(probe.interrupted.await(10, SECONDS));
    }

    @Test
    void cancelWithoutInterruptionLetsRunningWorkFinish() throws Exception {
        Future<Integer> task = service.submit(new Block(id));
        assertTrue(probe.started.await(10, SECONDS));
        assertTrue(task.cancel(false));
        service.shutdown();
        assertFalse(service.awaitTermination(25, MILLISECONDS));
        probe.release.countDown();
        assertTrue(service.awaitTermination(10, SECONDS));
        assertEquals(1, probe.interrupted.getCount());
        assertTrue(task.isCancelled());
    }

    @Test
    void shutdownDrainsOnlyThisAdapter() throws Exception {
        try (var other = node.executorService()) {
            Future<Integer> task = service.submit(new Block(id));
            assertTrue(probe.started.await(10, SECONDS));
            service.shutdown();
            assertTrue(service.isShutdown());
            assertFalse(service.isTerminated());
            assertFalse(service.awaitTermination(0, SECONDS));
            assertThrows(RejectedExecutionException.class, () -> service.submit(number(1)));
            assertThrows(RejectedExecutionException.class, () -> service.execute(new Increment(id)));
            probe.release.countDown();
            assertEquals(42, task.get());
            assertTrue(service.awaitTermination(10, SECONDS));
            assertTrue(service.isTerminated());
            assertEquals(5, other.submit(number(5)).get());
            assertEquals(7, node.executor().submit(ctx -> 7).get());
        }
    }

    @Test
    void shutdownNowInterruptsRunningWorkAndRejectsNewTasks() throws Exception {
        Future<Integer> task = service.submit(new Block(id));
        assertTrue(probe.started.await(10, SECONDS));
        assertTrue(service.shutdownNow().isEmpty());
        assertTrue(service.awaitTermination(10, SECONDS));
        assertTrue(probe.interrupted.await(10, SECONDS));
        assertTrue(task.isDone());
        assertThrows(RejectedExecutionException.class, () -> service.invokeAll(List.of(number(1))));
        assertTrue(node.isReady());
    }
}
