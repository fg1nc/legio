package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class PhaseRunTest {
    private static final Batch.Credits CREDITS = new Batch.Credits(2, 1000000, 100000);
    private static LegioNode node;

    private final ConcurrentHashMap<Long, Long> stored = new ConcurrentHashMap<>();
    private final AtomicInteger started = new AtomicInteger();

    @BeforeAll
    static void start() {
        node = LegioNode.start(LegioConfig.builder()
                .service(ClusterExecutor.SERVICE)
                .clusterName(UUID.randomUUID().toString())
                .port(TestPorts.one())
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build());
    }

    @AfterAll
    static void stop() {
        node.close();
    }

    private void store(Batch.Value<Long> value) {
        stored.put(value.index(), value.value());
    }

    private Throwable failureOf(PhaseBarrier phase) {
        var next = phase.completion().thenRun(started::incrementAndGet).toCompletableFuture();
        assertTrue(next.isDone(), "the next phase waits for ever");
        assertEquals(0, started.get());
        return assertThrows(CompletionException.class, next::join).getCause();
    }

    @Test
    void severalRunsReleaseTheNextPhaseOnceEverythingIsStored() throws Exception {
        var phase = new PhaseBarrier(10, 210);
        var next = phase.completion().thenApply(ignored -> stored.size()).toCompletableFuture();
        phase.run(new Batch<>(100, 210, i -> i * i), node, CREDITS, this::store);
        assertFalse(next.isDone());
        phase.run(new Batch<>(10, 100, i -> i * i), node, CREDITS, this::store);
        assertEquals(200, next.join());
        assertEquals(144, stored.get(12L));
    }

    @Test
    void aFailedIndexEndsThePhaseInsteadOfCountingAsComputed() {
        var phase = new PhaseBarrier(0, 20);
        var batch = new Batch<Long>(0, 20, i -> {
            if (i == 7) throw new IllegalArgumentException("bad draw");
            return i;
        });
        var error = assertThrows(IllegalStateException.class, () -> phase.run(batch, node, CREDITS, this::store));
        assertTrue(error.getMessage().contains("index 7"), error.getMessage());
        assertSame(error, failureOf(phase));
        assertEquals(7, stored.size());
    }

    @Test
    void aRunThatCannotFinishEndsThePhase() {
        var phase = new PhaseBarrier(0, 20);
        var batch = new Batch<>(0, 20, i -> "x".repeat(200000));
        var error = assertThrows(ExecutionException.class, () -> phase.run(batch, node, CREDITS, value -> fail()));
        assertSame(error, failureOf(phase));
    }

    @Test
    void anInterruptedRunOrAStoreThatThrowsEndsThePhase() {
        var phase = new PhaseBarrier(0, 20);
        var batch = new Batch<Long>(0, 20, i -> i);
        Thread.currentThread().interrupt();
        assertThrows(InterruptedException.class, () -> phase.run(batch, node, CREDITS, this::store));
        assertInstanceOf(InterruptedException.class, failureOf(phase));

        var full = new PhaseBarrier(0, 20);
        var refused = new IllegalStateException("store is full");
        assertSame(
                refused,
                assertThrows(
                        IllegalStateException.class,
                        () -> full.run(batch, node, CREDITS, value -> {
                            throw refused;
                        })));
        assertSame(refused, failureOf(full));
    }

    @Test
    void aCancelledPhaseStopsItsRuns() {
        var phase = new PhaseBarrier(0, 1000);
        var batch = new Batch<Long>(0, 1000, i -> i);
        assertThrows(
                CancellationException.class,
                () -> phase.run(batch, node, CREDITS, value -> {
                    store(value);
                    if (value.index() == 5) phase.cancel();
                }));
        assertInstanceOf(CancellationException.class, failureOf(phase));
        assertEquals(6, stored.size());
    }

    @Test
    void aBatchOutsideThePhaseIsRefusedBeforeItStarts() {
        var batch = new Batch<Long>(0, 20, i -> i);
        for (var phase : new PhaseBarrier[] {new PhaseBarrier(1, 20), new PhaseBarrier(0, 19)}) {
            assertThrows(IndexOutOfBoundsException.class, () -> phase.run(batch, node, CREDITS, value -> fail()));
            assertInstanceOf(IndexOutOfBoundsException.class, failureOf(phase));
        }
    }

    @Test
    void acceptTellsAValueFromAnError() {
        var phase = new PhaseBarrier(0, 2);
        assertTrue(phase.accept(new Batch.Value<>(0, null)));
        assertFalse(phase.accept(new Batch.Value<>(0, null)));
        assertTrue(phase.accept(new Batch.Failure<>(1, "java.io.IOException", "gone")));
        assertFalse(phase.accept(new Batch.Value<>(1, null)));
        assertTrue(failureOf(phase).getMessage().contains("index 1"));
    }
}
