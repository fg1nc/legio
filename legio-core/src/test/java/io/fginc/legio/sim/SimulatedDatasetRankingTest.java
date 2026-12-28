package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Partitioning;
import java.time.Duration;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

class SimulatedDatasetRankingTest {
    @Test
    void tieBreakerMatchesJavaSortAfterAdaptivePartitionCoalescing() {
        try (var sim = Simulation.builder(17).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitWorkers(3, a, b, c);
            var expected = LongStream.range(0, 2048)
                    .boxed()
                    .collect(Collectors.groupingBy(SimulatedDatasetRankingTest::key, Collectors.counting()))
                    .entrySet()
                    .stream()
                    .sorted(SimulatedDatasetRankingTest::compare)
                    .limit(4)
                    .toList();
            var counts = a.datasets()
                    .range(0, 2048, 9)
                    .toKeyed(SimulatedDatasetRankingTest::key, n -> 1L)
                    .reduceByKey(Long::sum, Partitioning.hash(64));
            var result = counts.entries().takeOrderedAsync(4, SimulatedDatasetRankingTest::compare);
            assertEquals(expected, sim.result(result, Duration.ofMinutes(2)));
            assertTrue(a.datasets().adaptiveStats().coalescedPartitions() > 0);
        }
    }

    private static long key(long n) {
        return n < 1792 ? 0 : 1 + n % 8;
    }

    private static int compare(Map.Entry<Long, Long> a, Map.Entry<Long, Long> b) {
        int n = Long.compare(b.getValue(), a.getValue());
        return n != 0 ? n : Long.compare(a.getKey(), b.getKey());
    }

    @Test
    void lostLocalCandidatesAreRecomputedWithoutCountingThemTwice() {
        try (var sim = Simulation.builder(31).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitWorkers(3, a, b, c);
            var expected = LongStream.range(0, 2000)
                    .map(n -> n % 257)
                    .sorted()
                    .limit(10)
                    .boxed()
                    .toList();
            var data = a.datasets().range(0, 2000, 9).map(n -> n % 257);
            var result = data.takeOrderedAsync(10, Long::compare);
            sim.await(
                    "third member wrote candidates",
                    () -> c.datasets().localStats().shuffleBytesWritten() > 0,
                    Duration.ofSeconds(30));
            assertFalse(result.isDone());
            c.crash();
            assertEquals(expected, sim.result(result, Duration.ofMinutes(2)));
        }
    }
}
