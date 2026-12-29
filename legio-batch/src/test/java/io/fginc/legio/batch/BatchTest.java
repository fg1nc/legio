package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TestPorts;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class BatchTest {
    private static LegioNode node;
    private static final CountDownLatch STARTED = new CountDownLatch(1);
    private static final CountDownLatch STOPPED = new CountDownLatch(1);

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

    @Test
    void absentOwnerFallsBackToAvailableWorkerForBothRunAndCursor() throws Exception {
        var absent = new Member("absent", "other", 5001, false);
        var batch = new Batch<>(13, 30, i -> i);
        var credits = new Batch.Credits(1, 200000, 100000);
        var expected = new ArrayList<Batch.Result<Long>>();
        batch.run(node, credits, index -> new Batch.Placement(absent, index + 4), expected::add);
        assertEquals(17, expected.size());
        var starts = new ArrayList<Long>();
        var actual = new ArrayList<Batch.Result<Long>>();
        try (var cursor = batch.cursor(node, credits, 5, index -> {
            starts.add(index);
            return new Batch.Placement(absent, index + 7);
        })) {
            assertTrue(starts.isEmpty());
            for (var page = cursor.nextPage(); !page.isEmpty(); page = cursor.nextPage()) actual.addAll(page);
        }
        assertEquals(List.of(13L, 20L, 27L), starts);
        assertEquals(expected, actual);
    }

    @Test
    void rejectsInvalidInputsBeforeSubmission() {
        assertThrows(IllegalArgumentException.class, () -> new Batch<>(-1, 1, i -> i));
        assertThrows(IllegalArgumentException.class, () -> new Batch<>(1, 1, i -> i));
        assertThrows(IllegalArgumentException.class, () -> new Batch<>(2, 1, i -> i));
        assertThrows(NullPointerException.class, () -> new Batch<>(0, 1, null));
    }

    @Test
    void matchesSequentialReferenceAcrossPacketsAndAtLongLimit() throws Exception {
        long offset = 37;
        long from = Long.MAX_VALUE - 137;
        Batch.Function<Long> shared = i -> Long.rotateLeft(i ^ offset, 11);
        var results = new ArrayList<Batch.Result<Long>>();
        new Batch<>(from, Long.MAX_VALUE, shared).run(node.executor(), results::add);
        assertEquals(
                LongStream.range(from, Long.MAX_VALUE)
                        .mapToObj(i -> new Batch.Value<>(i, Long.rotateLeft(i ^ offset, 11)))
                        .toList(),
                results);
    }

    @Test
    void failuresAndNullsKeepTheirIndicesAndDoNotStopTheRange() throws Exception {
        var results = new ArrayList<Batch.Result<Long>>();
        new Batch<Long>(0, 3, i -> {
                    if (i == 1) throw new IllegalStateException("bad input");
                    return i == 0 ? null : i;
                })
                .run(node.executor(), results::add);
        assertEquals(
                List.of(
                        new Batch.Value<>(0, null),
                        new Batch.Failure<>(1, "java.lang.IllegalStateException", "bad input"),
                        new Batch.Value<>(2, 2L)),
                results);
    }

    @Test
    void adaptiveRunUsesMemberSerializerAndKeepsIndexOrder() throws Exception {
        var results = new ArrayList<Batch.Result<Long>>();
        new Batch<Long>(5, 200, i -> {
                    if (i == 42) throw new IllegalStateException("bad");
                    return i * i;
                })
                .run(node, new Batch.Credits(4, 1000000, 100000), results::add);
        assertEquals(195, results.size());
        for (long i = 5; i < 200; i++) {
            assertEquals(
                    i == 42
                            ? new Batch.Failure<>(i, "java.lang.IllegalStateException", "bad")
                            : new Batch.Value<>(i, i * i),
                    results.get((int) i - 5));
        }
    }

    @Test
    void oversizedPayloadsFailWithoutDeliveringPartialPackets() {
        var batch = new Batch<>(0, 8, i -> "x".repeat(4096));
        assertThrows(
                IllegalArgumentException.class, () -> batch.run(node, new Batch.Credits(2, 101, 100), r -> fail()));
        assertThrows(
                java.util.concurrent.ExecutionException.class,
                () -> batch.run(node, new Batch.Credits(2, 100000, 100), r -> fail()));
    }

    @Test
    void pagesCrossPacketBoundariesAndPreserveIndividualErrors() throws Exception {
        var batch = new Batch<Long>(7, 42, i -> {
            if (i == 14) throw new IllegalStateException("individual error");
            return i;
        });
        var credits = new Batch.Credits(1, 200000, 100000);
        try (var cursor = batch.cursor(node, credits, 11)) {
            long expected = 7;
            for (int count : List.of(11, 11, 11, 2)) {
                var page = cursor.nextPage();
                assertEquals(count, page.size());
                assertThrows(UnsupportedOperationException.class, page::clear);
                for (var item : page) {
                    assertEquals(expected++, item.index());
                    assertEquals(item.index() == 14, item instanceof Batch.Failure<?>);
                }
                assertEquals(expected - 7, cursor.delivered());
                assertEquals(1, cursor.errors());
            }
            assertTrue(cursor.nextPage().isEmpty());
            assertTrue(cursor.nextPage().isEmpty());
        }
    }

    private static final java.util.concurrent.atomic.AtomicInteger CALLS =
            new java.util.concurrent.atomic.AtomicInteger();

    @Test
    void stopsSubmittingAtPageBoundaryAndClosesEarly() throws Exception {
        var batch = new Batch<>(0, Long.MAX_VALUE, i -> CALLS.incrementAndGet());
        var credits = new Batch.Credits(1, 200000, 100000);
        assertThrows(IllegalArgumentException.class, () -> batch.cursor(node, credits, 0));
        assertThrows(IllegalArgumentException.class, () -> batch.cursor(node, credits, 65537));
        var cursor = batch.cursor(node, credits, 1);
        assertEquals(0, CALLS.get());
        try (cursor) {
            assertEquals(1, cursor.nextPage().size());
            assertEquals(8, CALLS.get());
            assertEquals(1, cursor.nextPage().size());
            assertEquals(8, CALLS.get());
        }
        cursor.close();
        assertThrows(IllegalStateException.class, cursor::nextPage);
    }

    @Test
    void failedReadClosesCursorWithoutCountingPartialPage() {
        var batch = new Batch<>(0, 20, i -> i < 8 ? "ok" : "x".repeat(10000));
        try (var cursor = batch.cursor(node, new Batch.Credits(1, 100000, 4096), 12)) {
            assertThrows(java.util.concurrent.ExecutionException.class, cursor::nextPage);
            assertEquals(0, cursor.delivered());
            assertThrows(IllegalStateException.class, cursor::nextPage);
        }
    }

    @Test
    void cancellingCallerInterruptsActiveWorker() throws Exception {
        var batch = new Batch<>(0, Long.MAX_VALUE, i -> {
            STARTED.countDown();
            try {
                Thread.sleep(15000);
                return i;
            } finally {
                STOPPED.countDown();
            }
        });
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var run = threads.submit(() -> {
                batch.run(node.executor(), result -> fail("unexpected result"));
                return null;
            });
            assertTrue(STARTED.await(5, TimeUnit.SECONDS));
            assertTrue(run.cancel(true));
            assertTrue(STOPPED.await(5, TimeUnit.SECONDS));
        }
    }
}
