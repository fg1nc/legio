package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.DatasetOptions;
import io.fginc.legio.dataset.api.Partitioning;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Dataset shuffles that spill to disk on simulated nodes, while members crash or lose their
 * files, over many seeds ({@link Seeds}): lost outputs are computed again from the lineage.
 */
class SimulatedDatasetSpillTest {

    private static final int NUMBERS = 3_000;
    private static final int KEYS = 101;
    /** Little enough that every map task spills several runs. */
    private static final long SHUFFLE_MEMORY = 2 * 1024;

    private static final AtomicInteger CRASHED_MID_RUN = new AtomicInteger();
    private static final AtomicInteger CRASHED_WHILE_READING = new AtomicInteger();

    /**
     * A member crashes at an instant drawn from the seed, while map tasks spill or after they wrote
     * their output files: the outputs it held are computed again elsewhere, every value counted once.
     */
    @Test
    void aSpillingShuffleSumsEveryValueOnceWhileAMemberCrashes() throws IOException {
        Path root = Files.createTempDirectory("legio-sim-spill-");
        try {
            Seeds.check(spilling(root), sim -> {
                SimNode a = sim.start();
                SimNode b = sim.start();
                SimNode c = sim.start();
                sim.awaitMembers(3, a, b, c);

                CompletableFuture<Map<Long, Long>> sums = a.datasets()
                        .range(0, NUMBERS, 6)
                        .toKeyed(n -> n % KEYS, n -> n)
                        .reduceByKey(Long::sum, Partitioning.hash(4))
                        .collectAsMapAsync();
                sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 20_000) * 1000L));
                if (!sums.isDone()) {
                    CRASHED_MID_RUN.incrementAndGet();
                }
                c.crash();

                assertEquals(expectedSums(), sim.result(sums, Duration.ofMinutes(2)));
            });
        } finally {
            deleteTree(root);
        }
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || CRASHED_MID_RUN.get() >= seeds / 2,
                "the crash fell during the run for " + CRASHED_MID_RUN.get() + " of " + seeds + " seeds");
    }

    /**
     * Every output file disappears after a seed-dependent number of map tasks, the members staying up:
     * the reducers cannot read them, report failed fetches, and the map tasks run again. The groups
     * come out whole, each value once.
     */
    @Test
    void outputFilesLostOnDiskAreComputedAgain() throws IOException {
        Path root = Files.createTempDirectory("legio-sim-spill-");
        try {
            Seeds.check(spilling(root), sim -> {
                SimNode a = sim.start();
                SimNode b = sim.start();
                SimNode c = sim.start();
                sim.awaitMembers(3, a, b, c);
                deleteOutputs(root); // left by the simulations of earlier seeds

                CompletableFuture<Map<Long, List<Long>>> groups = b.datasets()
                        .range(0, NUMBERS, 5)
                        .toKeyed(n -> n % KEYS, n -> n)
                        .groupByKey(Partitioning.hash(3))
                        .collectAsMapAsync();
                // Vary the point of failure across the five map tasks. A fixed virtual delay
                // could fall before the first spill or after the last output was reclaimed.
                int target = 1 + Math.floorMod(sim.seed(), 5);
                sim.await(
                        "shuffle outputs",
                        () -> groups.isDone()
                                || a.datasets().localStats().partitions()
                                                + b.datasets().localStats().partitions()
                                                + c.datasets().localStats().partitions()
                                        >= target,
                        Duration.ofMinutes(1));
                assertFalse(groups.isDone(), "the job finished before fault injection");
                assertTrue(deleteOutputs(root) >= target, "the fault must remove real shuffle files");

                Map<Long, List<Long>> result = sim.result(groups, Duration.ofMinutes(2));
                Map<Long, Long> sums = new HashMap<>();
                result.forEach((k, values) ->
                        sums.put(k, values.stream().mapToLong(Long::longValue).sum()));
                assertEquals(expectedSums(), sums);
                assertEquals(
                        NUMBERS, result.values().stream().mapToInt(List::size).sum(), "each value once");
            });
        } finally {
            deleteTree(root);
        }
    }

    /**
     * Values large enough that each reducer reads every block in many ranges: a member crashes at an
     * instant drawn from the seed, often while a reducer is halfway through one of its blocks. The
     * reducer reports a failed fetch, the outputs are computed again, each value comes out once.
     */
    @Test
    void aBlockLostWhileItIsReadIsComputedAgain() throws IOException {
        Path root = Files.createTempDirectory("legio-sim-spill-");
        try {
            Seeds.check(spilling(root), sim -> {
                SimNode a = sim.start();
                SimNode b = sim.start();
                SimNode c = sim.start();
                sim.awaitMembers(3, a, b, c);

                CompletableFuture<Map<Long, List<String>>> groups = a.datasets()
                        .range(0, NUMBERS, 6)
                        .toKeyed(n -> n % KEYS, n -> n + ":" + "x".repeat(200))
                        .groupByKey(Partitioning.hash(3))
                        .collectAsMapAsync();
                sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 60_000) * 1000L));
                if (!groups.isDone()) {
                    CRASHED_WHILE_READING.incrementAndGet();
                }
                c.crash();

                Map<Long, List<String>> result = sim.result(groups, Duration.ofMinutes(2));
                Map<Long, Long> sums = new HashMap<>();
                result.forEach((k, values) -> sums.put(
                        k,
                        values.stream()
                                .mapToLong(v -> Long.parseLong(v.substring(0, v.indexOf(':'))))
                                .sum()));
                assertEquals(expectedSums(), sums);
                assertEquals(
                        NUMBERS, result.values().stream().mapToInt(List::size).sum(), "each value once");
            });
        } finally {
            deleteTree(root);
        }
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || CRASHED_WHILE_READING.get() >= seeds / 2,
                "the crash fell during the run for " + CRASHED_WHILE_READING.get() + " of " + seeds + " seeds");
    }

    /** Every node spills under {@code root}, in a directory of its own. */
    private static java.util.function.UnaryOperator<Simulation.Builder> spilling(Path root) {
        return sim -> sim.nodes(config ->
                config.option(DatasetOptions.SHUFFLE_MEMORY, SHUFFLE_MEMORY).option(DatasetOptions.SHUFFLE_DIR, root));
    }

    /** Deletes the committed output files of every node; returns how many there were. */
    private static int deleteOutputs(Path root) {
        try (Stream<Path> files = Files.walk(root)) {
            List<Path> outputs = files.filter(f -> f.getFileName().toString().endsWith(".out"))
                    .toList();
            for (Path file : outputs) {
                Files.deleteIfExists(file);
            }
            return outputs.size();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path p : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }

    private static Map<Long, Long> expectedSums() {
        Map<Long, Long> expected = new HashMap<>();
        for (long n = 0; n < NUMBERS; n++) {
            expected.merge(n % KEYS, n, Long::sum);
        }
        return expected;
    }
}
