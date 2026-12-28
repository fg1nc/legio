package io.fginc.legio.examples.dataset;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.DatasetOptions;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Partitioning;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.ChildNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

/**
 * The shuffle of a dataset job: map tasks write their output sorted by key, on the heap up to
 * {@link io.fginc.legio.dataset.api.DatasetOptions#SHUFFLE_MEMORY} and in files beyond; reduce tasks merge the sorted
 * blocks and combine one key at a time. A node that dies takes its outputs with it: the job
 * computes them again from its plan (its lineage), and the result stays exact.
 *
 * <p>What you should see: a group-by whose map outputs spill to disk with 256 KiB of shuffle memory
 * per node, the files counted while the reduce tasks wait, deleted when the job ends; then a node in
 * its own JVM killed in the middle of a job, and the two others computing its share again.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=dataset-shuffle}.
 */
public final class ShuffleDemo {

    private static final int VALUES = 200_000;
    private static final int KEYS = 20_000;
    private static final long SHUFFLE_MEMORY = 256 * 1024;

    /** While set, the reduce tasks of this JVM wait for {@link #OPEN}: the demo looks at the disk meanwhile. */
    private static final AtomicBoolean ARMED = new AtomicBoolean();

    private static final CountDownLatch OPEN = new CountDownLatch(1);
    private static final AtomicInteger WAITING = new AtomicInteger();
    /** Values mapped by the nodes of this JVM, in the job a node dies in. */
    private static final AtomicLong MAPPED = new AtomicLong();

    private ShuffleDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("dataset-shuffle");
    }

    public static void run(DemoOutput out) throws Exception {
        Path spill = Files.createTempDirectory("legio-demo-shuffle-");
        UnaryOperator<LegioConfig.Builder> shuffle = config ->
                config.option(DatasetOptions.SHUFFLE_MEMORY, SHUFFLE_MEMORY).option(DatasetOptions.SHUFFLE_DIR, spill);
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode first = cluster.start(0, shuffle);
            LegioNode second = cluster.start(1, shuffle);
            cluster.awaitMembers(2, first, second);

            spillToDisk(out, first, spill);
            recomputeLostOutputs(out, cluster, first, second);
        } finally {
            deleteTree(spill);
        }
    }

    private static void spillToDisk(DemoOutput out, LegioNode legio, Path spill) throws Exception {
        out.step("spill: " + VALUES + " values grouped under " + KEYS + " keys, " + SHUFFLE_MEMORY / 1024
                + " KiB of shuffle memory per node");
        ARMED.set(true);
        long start = System.nanoTime();
        CompletableFuture<Map<Integer, Long>> sums = Datasets.on(legio)
                .range(0, VALUES, 8)
                .toKeyed(n -> (int) (n % KEYS), n -> n)
                .groupByKey(Partitioning.hash(8))
                .mapValues(values -> {
                    awaitGate();
                    return values.stream().mapToLong(Long::longValue).sum();
                })
                .collectAsMapAsync();

        Await.until("the reduce tasks to start", () -> WAITING.get() > 0 || sums.isDone());
        long[] onDisk = outputFiles(spill);
        out.printf("  while the reduce tasks wait: %d map outputs on disk, %d KiB in all", onDisk[0], onDisk[1] / 1024);
        Expect.that(onDisk[0] > 0, "the map outputs spilled to disk");
        OPEN.countDown();
        ARMED.set(false);

        Map<Integer, Long> result = sums.get(60, TimeUnit.SECONDS);
        out.printf("  %d keys grouped and summed in %d ms", result.size(), (System.nanoTime() - start) / 1_000_000);
        Expect.that(result.equals(expectedSums(VALUES)), "each value summed under its key exactly once");
        Await.until("the outputs of the finished job deleted", () -> outputFiles(spill)[0] == 0);
        out.println("  the job is over: its files are deleted");
    }

    private static void recomputeLostOutputs(DemoOutput out, DemoCluster cluster, LegioNode first, LegioNode second)
            throws Exception {
        out.step("lineage: a node in its own JVM is killed while a job runs");
        ChildNode third = cluster.startInChildJvm(2);
        cluster.awaitMembers(3, first, second);

        int values = 120_000;
        long start = System.nanoTime();
        CompletableFuture<Map<Integer, Long>> sums = Datasets.on(first)
                .range(0, values, 12)
                .map(n -> {
                    MAPPED.incrementAndGet();
                    if (n % 2_000 == 0) {
                        pause(); // a slow job: the kill falls in its middle
                    }
                    return n;
                })
                .toKeyed(n -> (int) (n % KEYS), n -> n)
                .reduceByKey(Long::sum, Partitioning.hash(6))
                .collectAsMapAsync();

        Await.until("the job to be under way", () -> MAPPED.get() > values / 6);
        third.kill();
        out.println("  node 3 killed while the job ran: its map outputs and running tasks are lost");
        Expect.that(!sums.isDone(), "the node died during the job");

        Map<Integer, Long> result = sums.get(60, TimeUnit.SECONDS);
        out.printf(
                "  done in %d ms: the two remaining nodes mapped all %d values, the dead node's partitions again",
                (System.nanoTime() - start) / 1_000_000, MAPPED.get());
        Expect.that(MAPPED.get() >= values, "the remaining nodes computed every partition that counts");
        Expect.that(result.equals(expectedSums(values)), "each value summed under its key exactly once");
    }

    private static void awaitGate() {
        if (!ARMED.get()) {
            return; // another JVM, or the gate is open
        }
        WAITING.incrementAndGet();
        try {
            if (!OPEN.await(60, TimeUnit.SECONDS)) {
                throw new IllegalStateException("the demo never opened the gate");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void pause() {
        try {
            Thread.sleep(25);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static Map<Integer, Long> expectedSums(int values) {
        Map<Integer, Long> expected = new HashMap<>();
        for (long n = 0; n < values; n++) {
            expected.merge((int) (n % KEYS), n, Long::sum);
        }
        return expected;
    }

    /**
     * The number and total size of the map output files under {@code spill}; {@code -1} files when
     * they changed while being counted.
     */
    private static long[] outputFiles(Path spill) {
        try (Stream<Path> files = Files.walk(spill)) {
            List<Path> outputs = files.filter(f -> f.getFileName().toString().endsWith(".out"))
                    .toList();
            long bytes = 0;
            for (Path f : outputs) {
                bytes += Files.size(f);
            }
            return new long[] {outputs.size(), bytes};
        } catch (IOException | UncheckedIOException e) {
            return new long[] {-1, 0};
        }
    }

    private static void deleteTree(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path p : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }
}
