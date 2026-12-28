package io.fginc.legio.dataset.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.internal.serial.DefaultSerializer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class DatasetRankingTest {
    private static LegioNode node;

    @BeforeAll
    static void start() {
        node = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName("ranking-" + UUID.randomUUID())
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

    @Test
    void validationZeroAndExplainSubmitNoTasks() {
        var data = Datasets.on(node).range(0, 100, 4);
        var before = Datasets.on(node).localStats();
        assertThrows(IllegalArgumentException.class, () -> data.takeOrdered(-1, Long::compare));
        assertThrows(IllegalArgumentException.class, () -> data.takeOrderedAsync(-1, Long::compare));
        assertThrows(NullPointerException.class, () -> data.takeOrdered(1, null));
        var empty = data.takeOrderedAsync(0, Long::compare);
        assertTrue(empty.isDone());
        assertEquals(List.of(), empty.join());
        assertTrue(data.explainTakeOrdered(0, Long::compare).contains("no job"));
        String plan = data.explainTakeOrdered(3, Long::compare);
        assertTrue(plan.contains("4 tasks"), plan);
        assertTrue(plan.contains("local takeOrdered(3)"), plan);
        assertTrue(plan.contains("1 task): merge candidates"), plan);
        assertTrue(plan.endsWith("takeOrdered(3) → result\n"), plan);
        assertEquals(before, Datasets.on(node).localStats());
    }

    @Test
    void emptyPartitionsDuplicatesAtTheCutoffAndOversizedLimits() {
        var datasets = Datasets.on(node);
        assertEquals(List.of(), datasets.range(0, 0, 5).takeOrdered(8, Long::compare));
        var values = List.of(3, 5, 1, 2, 1, 3, 3);
        for (int slices : List.of(1, 3, 12)) {
            var data = datasets.fromCollection(values, slices);
            assertEquals(List.of(1, 1, 2, 3), data.takeOrdered(4, Integer::compare));
            assertEquals(values.stream().sorted().toList(), data.takeOrdered(Integer.MAX_VALUE, Integer::compare));
        }
        assertFalse(datasets.fromCollection(values, 1)
                .explainTakeOrdered(2, Integer::compare)
                .contains("shuffle"));
    }

    @Test
    void descendingAsyncRankingShufflesOnlyLocalCandidates() throws Exception {
        var before = Datasets.on(node).localStats();
        var result = Datasets.on(node).range(0, 10_000, 7).takeOrderedAsync(3, (a, b) -> Long.compare(b, a));
        assertEquals(List.of(9999L, 9998L, 9997L), result.get(30, TimeUnit.SECONDS));
        long bytes = Datasets.on(node).localStats().minus(before).shuffleBytesWritten();
        assertTrue(bytes > 0 && bytes < 2048, "shuffle bytes: " + bytes);
    }

    @Test
    void entriesTravelAsKeyAndValueWithATieBreaker() {
        var counts = Datasets.on(node)
                .fromCollection(List.of("Paris", "Lyon", "Nice", "Paris", "Lyon", "Nice", "Lyon"), 4)
                .toKeyed(city -> city, city -> 1L)
                .reduceByKey(Long::sum, Partitioning.hash(4))
                .entries();
        assertEquals(
                List.of(Map.entry("Lyon", 3L), Map.entry("Nice", 2L)),
                counts.takeOrdered(2, DatasetRankingTest::compare));
    }

    private static int compare(Map.Entry<String, Long> a, Map.Entry<String, Long> b) {
        int n = Long.compare(b.getValue(), a.getValue());
        return n != 0 ? n : a.getKey().compareTo(b.getKey());
    }

    @Test
    void localTasksAndTheFinalTaskEachEmitAtMostKRecords() throws Exception {
        var serializer = new DefaultSerializer(List.of(), Map.of(), false);
        var context = new StagePipeline.Context(serializer, node);
        var order = new StagePipeline.TakeOrdered(3, (a, b) -> Integer.compare((int) a, (int) b));
        var local = new StagePipeline.ToCandidates(order);
        List<Record> shuffled = new ArrayList<>();
        for (int size : List.of(0, 2, 500, 300)) {
            int before = shuffled.size();
            local.drain(
                    IntStream.range(0, size).mapToObj(i -> (Object) (size - i)).iterator(),
                    (k, v) -> shuffled.add(new Record(k, v)),
                    context);
            assertEquals(Math.min(size, 3), shuffled.size() - before);
        }
        var merge = new StagePipeline(new StagePipeline.Candidates(), null, order);
        List<Object> received = new ArrayList<>();
        merge.run(List.of(shuffled.iterator()), (k, v) -> received.add(serializer.fromBytes(v)), context);
        assertEquals(List.of(1, 1, 1), received);
    }
}
