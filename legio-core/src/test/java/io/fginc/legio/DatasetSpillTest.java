package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.DatasetOptions;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Partitioning;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Shuffles larger than the shuffle memory of three real nodes: they spill to disk and stay exact. */
class DatasetSpillTest {

    private static final int RECORDS = 30_000;
    private static final int KEYS = 1_500;

    @TempDir
    Path spill;

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "spill-" + UUID.randomUUID();
    private LegioNode a;
    private LegioNode b;
    private LegioNode c;

    @BeforeEach
    void startCluster() {
        int[] ports = TestPorts.free(3);
        a = start(ports[0], ports);
        b = start(ports[1], ports);
        c = start(ports[2], ports);
        await(
                "3 members",
                () -> List.of(a, b, c).stream()
                        .allMatch(n -> n.isReady()
                                && n.members().size() == 3
                                && n.serviceDirectory()
                                                .targets(Datasets.SERVICE)
                                                .size()
                                        == 3));
    }

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void reduceAndGroupByKeyStayExactWhenTheShuffleSpills() throws IOException {
        Map<Integer, Long> sums = Datasets.on(a)
                .range(0, RECORDS, 6)
                .toKeyed(n -> (int) (n % KEYS), n -> n)
                .reduceByKey(Long::sum, Partitioning.hash(5))
                .collectAsMap();
        Map<Integer, List<Long>> groups = Datasets.on(b)
                .range(0, RECORDS, 6)
                .toKeyed(n -> (int) (n % KEYS), n -> n)
                .groupByKey(Partitioning.hash(4))
                .collectAsMap();

        Map<Integer, Long> expected = new HashMap<>();
        for (long n = 0; n < RECORDS; n++) {
            expected.merge((int) (n % KEYS), n, Long::sum);
        }
        assertEquals(expected, sums);
        assertEquals(KEYS, groups.size());
        groups.forEach((k, values) ->
                assertEquals(valuesOf(k), values.stream().sorted().toList(), "values of key " + k));
        assertTrue(spillDirectories() >= 1, "the members spilled to " + spill);
    }

    @Test
    void aJoinAndDistinctStayExactWhenTheShuffleSpills() {
        KeyedDataset<Integer, String> names = Datasets.on(a)
                .fromCollection(IntStream.range(0, 3_000).boxed().toList(), 4)
                .toKeyed(i -> i, i -> "n" + i);
        KeyedDataset<Integer, Integer> multiples = Datasets.on(a)
                .fromCollection(IntStream.range(0, 9_000).boxed().toList(), 5)
                .toKeyed(i -> i % 4_000, i -> i);

        List<Map.Entry<Integer, KeyedDataset.Joined<String, Integer>>> joined =
                names.join(multiples, Partitioning.hash(3)).entries().collect();
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 9_000; i++) {
            if (i % 4_000 < 3_000) {
                expected.add((i % 4_000) + ":n" + (i % 4_000) + ":" + i);
            }
        }
        assertEquals(
                expected.stream().sorted().toList(),
                joined.stream()
                        .map(e -> e.getKey() + ":" + e.getValue().left() + ":"
                                + e.getValue().right())
                        .sorted()
                        .toList());

        List<Integer> distinct = Datasets.on(c)
                .fromCollection(
                        IntStream.range(0, 20_000).map(i -> i % 2_500).boxed().toList(), 6)
                .distinct()
                .collect();
        assertEquals(2_500, distinct.size());
        assertEquals(IntStream.range(0, 2_500).boxed().collect(Collectors.toSet()), new HashSet<>(distinct));
    }

    @Test
    void theSpillFilesGoWhenTheJobEndsAndTheDirectoryWhenTheNodeStops() throws IOException {
        Datasets.on(a)
                .range(0, RECORDS, 6)
                .toKeyed(n -> n % KEYS, n -> n)
                .reduceByKey(Long::sum)
                .count();
        await("the outputs of the finished job released", () -> spillFiles() == 0);

        started.forEach(LegioNode::shutdown);
        assertEquals(0, spillDirectories(), "each node deletes its directory when it stops");
        assertFalse(started.stream().anyMatch(LegioNode::isReady));
    }

    private static List<Long> valuesOf(int key) {
        List<Long> values = new ArrayList<>();
        for (long n = key; n < RECORDS; n += KEYS) {
            values.add(n);
        }
        return values;
    }

    private long spillDirectories() throws IOException {
        try (Stream<Path> dirs = Files.list(spill)) {
            return dirs.filter(d -> d.getFileName().toString().startsWith("legio-shuffle-"))
                    .count();
        }
    }

    /** The files under the spill directory; -1 when one went while they were counted (ask again). */
    private long spillFiles() {
        try (Stream<Path> files = Files.walk(spill)) {
            return files.filter(Files::isRegularFile).count();
        } catch (IOException | java.io.UncheckedIOException e) {
            return -1;
        }
    }

    private LegioNode start(int port, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10))
                .option(DatasetOptions.SHUFFLE_MEMORY, 16L * 1024)
                .option(DatasetOptions.SHUFFLE_DIR, spill);
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        throw new AssertionError("Timed out waiting for " + what);
    }
}
