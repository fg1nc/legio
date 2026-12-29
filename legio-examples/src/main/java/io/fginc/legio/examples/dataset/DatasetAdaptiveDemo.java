package io.fginc.legio.examples.dataset;

import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Accumulator;
import io.fginc.legio.dataset.api.AdaptiveExecution;
import io.fginc.legio.dataset.api.AdaptiveStats;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.DatasetOptions;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Partitioning;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Speculative and adaptive execution of dataset jobs: a late task copied to another member, a
 * skewed partition split by key, small partitions read together, each decided by the member that
 * coordinates the job from what it sees while the job runs.
 *
 * <p>What you should see: the same job with one stalled task, slow when submitted on a member that
 * turned speculation off and fast on one that copies late tasks, its accumulator counting each
 * element once either way; a group by key with three hot keys, its skewed partitions split over
 * several tasks; a reduction over 64 partitions of five keys, read by a few tasks.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=dataset-adaptive}.
 */
public final class DatasetAdaptiveDemo {

    /** A task stalls this long the first time it reads element 0 of a run. */
    private static final long STALL_MILLIS = 4_000;

    /** Whether the first task of a run already stalled: its copy does not. */
    private static final Map<String, AtomicBoolean> STALLED = new ConcurrentHashMap<>();

    private static final AdaptiveExecution SETTINGS = AdaptiveExecution.DEFAULT
            .withTargetPartitionBytes(16 << 10)
            .withSkew(4, 32 << 10)
            .withSpeculation(1.5, 0.75, Duration.ofMillis(300));

    private DatasetAdaptiveDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("dataset-adaptive");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode adaptive = cluster.start(0, config -> config.option(DatasetOptions.ADAPTIVE, SETTINGS));
            LegioNode plain = cluster.start(1, config -> config.option(DatasetOptions.ADAPTIVE, AdaptiveExecution.OFF));
            LegioNode third = cluster.start(2, config -> config.option(DatasetOptions.ADAPTIVE, SETTINGS));
            cluster.awaitMembers(3, adaptive, plain, third);

            out.step("speculation: one task stalls " + STALL_MILLIS + " ms, the others take a few");
            long slow = stalledJob(plain, out, "speculation off");
            AdaptiveStats before = Datasets.on(adaptive).adaptiveStats();
            long fast = stalledJob(adaptive, out, "speculation on ");
            AdaptiveStats copies = Datasets.on(adaptive).adaptiveStats().minus(before);
            out.printf(
                    "  late tasks copied: %d, copies that answered first: %d",
                    copies.speculativeTasks(), copies.speculativeWins());
            Expect.that(slow >= STALL_MILLIS, "without speculation the job waits for its stalled task");
            Expect.that(fast < slow / 2, "the copy finishes the job well before the stalled task");
            Expect.that(copies.speculativeWins() >= 1, "a copy answered first");

            out.step("skew: three hot keys hold three quarters of the values");
            before = Datasets.on(adaptive).adaptiveStats();
            Map<Long, Integer> sizes = Datasets.on(adaptive)
                    .range(0, 60_000, 6)
                    .toKeyed(DatasetAdaptiveDemo::skewedKey, n -> n)
                    .groupByKey(Partitioning.hash(12))
                    .mapValues(List::size)
                    .collectAsMap();
            AdaptiveStats skew = Datasets.on(adaptive).adaptiveStats().minus(before);
            out.printf(
                    "  %d groups; hot keys: %d, %d and %d values",
                    sizes.size(), sizes.get(100_000L), sizes.get(100_001L), sizes.get(100_002L));
            out.printf(
                    "  stages adapted: %d, skewed partitions split by key: %d",
                    skew.adaptedStages(), skew.splitPartitions());
            Expect.that(sizes.equals(expectedSizes()), "every value in its group, once");
            Expect.that(skew.splitPartitions() >= 1, "a skewed partition was split");

            out.step("small partitions: 64 partitions for 5 keys");
            before = Datasets.on(adaptive).adaptiveStats();
            Map<Long, Long> counts = Datasets.on(adaptive)
                    .range(0, 5_000, 6)
                    .toKeyed(n -> n % 5, n -> 1L)
                    .reduceByKey(Long::sum, Partitioning.hash(64))
                    .collectAsMap();
            AdaptiveStats small = Datasets.on(adaptive).adaptiveStats().minus(before);
            out.printf("  counts: %s", counts);
            out.printf("  partitions read together with others: %d of 64", small.coalescedPartitions());
            Expect.that(
                    counts.equals(Map.of(0L, 1_000L, 1L, 1_000L, 2L, 1_000L, 3L, 1_000L, 4L, 1_000L)),
                    "each key counted");
            Expect.that(small.coalescedPartitions() >= 32, "most partitions read together");
        }
    }

    /** Counts 1,200 numbers from {@code node}, one task stalling; returns how long it took. */
    private static long stalledJob(LegioNode node, DemoOutput out, String label) {
        String run = UUID.randomUUID().toString();
        STALLED.put(run, new AtomicBoolean());
        Accumulator<Long> seen = Datasets.on(node).counter();
        Dataset<Long> numbers = Datasets.on(node)
                .forPureFunctions()
                .range(0, 1_200, 6)
                .map(n -> {
                    seen.add(1L);
                    if (n == 0 && STALLED.get(run).compareAndSet(false, true)) {
                        stall();
                    }
                    return n;
                });
        long start = System.nanoTime();
        long count = numbers.count();
        long millis = (System.nanoTime() - start) / 1_000_000;
        STALLED.remove(run);
        out.printf("  %s: %d numbers counted in %d ms, accumulator %d", label, count, millis, seen.value());
        Expect.that(count == 1_200 && seen.value() == 1_200L, "each number counted once");
        return millis;
    }

    private static void stall() {
        try {
            Thread.sleep(STALL_MILLIS);
        } catch (InterruptedException e) {
            // The copy answered first and the coordinator cancelled this task.
            Thread.currentThread().interrupt();
        }
    }

    /** Three hot keys of 15,000 values each, then 3,000 keys of 5 values. */
    private static long skewedKey(long n) {
        return n < 45_000 ? 100_000 + n % 3 : n % 3_000;
    }

    private static Map<Long, Integer> expectedSizes() {
        Map<Long, Integer> sizes = new HashMap<>();
        for (long n = 0; n < 60_000; n++) {
            sizes.merge(skewedKey(n), 1, Integer::sum);
        }
        return sizes;
    }
}
