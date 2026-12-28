package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.CollectLimitException;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.serial.DefaultSerializer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class DatasetCollectTest {
    private static final String RESULTS = "__legio.service:dataset/results";
    private static LegioNode node;

    @BeforeAll
    static void start() {
        node = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName("collect-" + UUID.randomUUID())
                .multicast(false)
                .persistIdentity(false)
                .bindAddress("127.0.0.1")
                .port(TestPorts.free(1)[0])
                .javaSerialization(false)
                .banner(false)
                .build());
    }

    @AfterAll
    static void stop() {
        node.close();
    }

    @AfterEach
    void allChunksReleasedBeforeReturn() {
        assertTrue(node.node().maps().localKeys(RESULTS).isEmpty());
    }

    @Test
    void invalidArgumentsFailBeforeSubmissionAndZeroLimitsAdmitEmptyResults() {
        var empty = Datasets.on(node).range(0, 0, 3);
        var before = Datasets.on(node).localStats();
        assertThrows(IllegalArgumentException.class, () -> empty.collect(-1, 0));
        assertThrows(IllegalArgumentException.class, () -> empty.collectAsync(0, -1));
        assertThrows(NullPointerException.class, () -> empty.visitWhile(null));
        assertEquals(before, Datasets.on(node).localStats());
        assertEquals(List.of(), empty.collect(0, 0));
        assertTrue(empty.visitWhile(n -> false));
    }

    @Test
    void zeroAndInvalidRequestsSubmitNoTasks() {
        var data = Datasets.on(node).range(0, 100, 4);
        var before = Datasets.on(node).localStats();
        assertEquals(List.of(), data.take(0));
        assertEquals(List.of(), data.sample(0, 42));
        assertThrows(IllegalArgumentException.class, () -> data.take(-1));
        assertThrows(IllegalArgumentException.class, () -> data.sampleAsync(-1, 0));
        assertThrows(NullPointerException.class, () -> data.anyMatch(null));
        assertEquals(before, Datasets.on(node).localStats());
    }

    @Test
    void emptyPartitionsAndDuplicatesFollowCollectOrder() {
        var empty = Datasets.on(node).range(0, 0, 5);
        assertTrue(empty.isEmpty());
        assertEquals(Optional.empty(), empty.first());
        assertFalse(empty.anyMatch(n -> {
            throw new AssertionError("no element to test");
        }));
        assertEquals(List.of(), empty.take(3));
        assertEquals(List.of(), empty.sample(2, 1));

        var input = List.of(9, 3, 3, 8, 2, 1);
        var data = Datasets.on(node).fromCollection(input, 11);
        assertFalse(data.isEmpty());
        assertFalse(data.anyMatch(n -> n == 7));
        assertEquals(Optional.of(9), data.first());
        assertEquals(input.subList(0, 4), data.take(4));
        assertEquals(input, data.take(Integer.MAX_VALUE));
        assertEquals(input, data.sample(Integer.MAX_VALUE, Long.MIN_VALUE));
    }

    @Test
    void aNullFirstElementIsDistinctFromAnEmptyDataset() {
        var data = Datasets.on(node).range(0, 3, 2).map(n -> n == 0 ? null : n);
        assertFalse(data.isEmpty());
        assertTrue(data.anyMatch(java.util.Objects::isNull));
        assertEquals(Collections.singletonList(null), data.take(1));
        assertThrows(NullPointerException.class, data::first);
    }

    @Test
    void samplingUsesOneSeededReservoirAcrossAllChunksAndPartitions() {
        for (int slices : List.of(1, 4, 23)) {
            var data = Datasets.on(node).range(0, 20, slices);
            assertEquals(List.of(4L, 10L, 9L), data.sample(3, 42));
            assertEquals(List.of(8L, 1L, 10L), data.sample(3, -1));
        }
        var repeated = Datasets.on(node).range(0, 100, 4).map(n -> "same");
        assertEquals(Collections.nCopies(5, "same"), repeated.sample(5, 1));
        var severalChunks = large().sample(2, 42);
        assertEquals(2, severalChunks.size());
        assertEquals(2, severalChunks.stream().distinct().count());
    }

    @Test
    void anyMatchRunsLocallyAndStopsOnTheFirstMatchOrFailure() {
        var seen = new ArrayList<Character>();
        assertTrue(large().anyMatch(value -> {
            seen.add(value.charAt(0));
            return value.startsWith("3");
        }));
        assertEquals(List.of('0', '1', '2', '3'), seen);
        allChunksReleasedBeforeReturn();

        var failure = new IllegalStateException("halt");
        seen.clear();
        assertSame(
                failure,
                assertThrows(
                        IllegalStateException.class,
                        () -> large().anyMatch(value -> {
                            seen.add(value.charAt(0));
                            throw failure;
                        })));
        assertEquals(List.of('0'), seen);
    }

    @Test
    void earlyActionsComputeAllPartitionsButDecodeOnlyTheRequestedPrefix() {
        var data = Datasets.on(node).range(0, 8, 4).map(Observed::new);
        CONSTRUCTIONS.set(0);
        assertFalse(data.isEmpty());
        assertEquals(8, CONSTRUCTIONS.get(), "no client-side decoding");
        CONSTRUCTIONS.set(0);
        assertEquals(0, data.first().orElseThrow().n());
        assertEquals(9, CONSTRUCTIONS.get(), "only the first element is decoded");
        CONSTRUCTIONS.set(0);
        assertEquals(3, data.take(3).size());
        assertEquals(11, CONSTRUCTIONS.get(), "the prefix crosses two partitions");
    }

    @Test
    void inclusiveBudgetsApplyAcrossAllPartitionsIncludingEntriesAndEmptySlices() throws Exception {
        var cities = List.of("東京", "Lyon", "Lyon", "Paris");
        var data = Datasets.on(node)
                .fromCollection(cities, 7)
                .keyBy(city -> city.length())
                .entries();
        var expected =
                cities.stream().map(city -> Map.entry(city.length(), city)).toList();
        var serializer = node.node().serializer();
        long bytes = expected.stream()
                .mapToLong(e -> serializer.toBytes(e.getKey()).length + serializer.toBytes(e.getValue()).length)
                .sum();
        assertEquals(expected, data.collectAsync(4, bytes).get(30, TimeUnit.SECONDS));
        var rows = assertThrows(CollectLimitException.class, () -> data.collect(3, Long.MAX_VALUE));
        assertEquals(CollectLimitException.Limit.ROWS, rows.limit());
        assertEquals(3L, rows.maximum());
        var size = assertThrows(CollectLimitException.class, () -> data.collect(4, bytes - 1));
        assertEquals(CollectLimitException.Limit.BYTES, size.limit());
        assertEquals(bytes - 1, size.maximum());
    }

    private static final AtomicInteger CONSTRUCTIONS = new AtomicInteger();

    private record Observed(long n) {
        Observed {
            CONSTRUCTIONS.incrementAndGet();
        }
    }

    @Test
    void aRecordBeyondEitherLimitIsNeverDeserialized() {
        var data = Datasets.on(node).range(0, 4, 2).map(Observed::new);
        CONSTRUCTIONS.set(0);
        assertThrows(CollectLimitException.class, () -> data.collect(0, Long.MAX_VALUE));
        assertEquals(4, CONSTRUCTIONS.get(), "only task-side constructions");
        CONSTRUCTIONS.set(0);
        assertThrows(CollectLimitException.class, () -> data.collect(Long.MAX_VALUE, 0));
        assertEquals(4, CONSTRUCTIONS.get());
    }

    /** Three separate chunks per partition. */
    private static Dataset<String> large() {
        return Datasets.on(node).range(0, 6, 2).map(n -> n + "x".repeat(150 * 1024));
    }

    @Test
    void traversalPreservesOrderAndStopsEvenWithinAPartition() {
        List<Character> seen = new ArrayList<>();
        assertTrue(large().visitWhile(value -> seen.add(value.charAt(0))));
        assertEquals(List.of('0', '1', '2', '3', '4', '5'), seen);
        allChunksReleasedBeforeReturn();
        seen.clear();
        assertFalse(large().visitWhile(value -> {
            seen.add(value.charAt(0));
            return seen.size() < 2;
        }));
        assertEquals(List.of('0', '1'), seen);
    }

    @Test
    void cancellationStopsAtTheCurrentCallbackAndReleasesOtherChunks() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var result = large().visitWhileAsync(value -> {
            calls.incrementAndGet();
            entered.countDown();
            try {
                return release.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return false;
            }
        });
        try {
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            assertTrue(result.cancel(true));
        } finally {
            release.countDown();
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!node.node().maps().localKeys(RESULTS).isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(1, calls.get());
    }

    @Test
    void userFailurePropagatesWithoutAnotherCallback() {
        var failure = new IllegalStateException("stop");
        List<Character> seen = new ArrayList<>();
        assertSame(
                failure,
                assertThrows(
                        IllegalStateException.class,
                        () -> large().visitWhile(value -> {
                            seen.add(value.charAt(0));
                            throw failure;
                        })));
        assertEquals(List.of('0'), seen);
    }

    @Test
    void nextChunkIsFetchedOnDemandAndLossFailsWithoutReplayingAPrefix() {
        var maps = node.node().maps();
        var keys = new DefaultSerializer(List.of(), Map.of(), false);
        List<Character> seen = new ArrayList<>();
        var failure = assertThrows(
                LegioException.class,
                () -> large().visitWhile(value -> {
                    seen.add(value.charAt(0));
                    // Removing the next chunk in this same partition would have no effect on a preloaded result.
                    if (seen.size() == 1) {
                        byte[] next = maps.localKeys(RESULTS).stream()
                                .filter(k -> ((String) keys.fromBytes(k)).matches(".*/0/-?[0-9]+/1"))
                                .findFirst()
                                .orElseThrow();
                        maps.invoke(RESULTS, next, new MapOperation.Delete());
                    }
                    return true;
                }));
        assertTrue(failure.getMessage().contains("Lost result chunk 1"));
        assertEquals(List.of('0'), seen);
    }
}
