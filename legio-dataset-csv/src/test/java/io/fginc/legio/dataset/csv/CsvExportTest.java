package io.fginc.legio.dataset.csv;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TaskContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Partitioning;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.testing.DataSinkContract;
import io.fginc.legio.dataset.testing.Interruptions;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Exports with a chosen id, run again on a real cluster of three nodes in this JVM, to local and {@code legio:} files. */
class CsvExportTest {

    private static final int ROWS = 60;
    private static final AtomicInteger TREE = new AtomicInteger();
    private static final String CLUSTER = "csv-export-" + UUID.randomUUID();
    private static int[] ports;
    private static LegioNode a;
    private static LegioNode b;

    @TempDir
    Path dir;

    @BeforeAll
    static void startCluster() throws Exception {
        ports = TestPorts.free(3);
        a = start(ports[0]);
        b = start(ports[1]);
        await(() -> services(a) == 2 && services(b) == 2, "2 members");
    }

    @AfterAll
    static void stopCluster() {
        b.close();
        a.close();
    }

    /** The whole contract of the sink on the cluster's own files, which rename and list otherwise than a disk. */
    @Nested
    class OnLegioFiles extends DataSinkContract {
        @Override
        protected Destination destination(Interruptions interruptions) {
            return CsvSinkContractTest.in(legioDirectory(), interruptions, task());
        }
    }

    @Test
    void anExportRunAgainWithItsIdChangesNothing() throws Exception {
        for (Path out : List.of(dir.resolve("twice"), legioDirectory())) {
            CsvSink sink = CsvSink.to(out.toUri().toString());
            assertEquals(ROWS, visits(a).write("daily-2026_03", sink));
            Map<String, String> first = content(out);
            assertEquals(Set.of("_SUCCESS", "part-00000.csv", "part-00001.csv", "part-00002.csv"), first.keySet());

            assertEquals(ROWS, visits(b).write("daily-2026_03", sink), "from another member, the same count");
            assertEquals(first, content(out));
            assertThrows(IllegalStateException.class, () -> visits(a).write("daily-2026_04", sink));
            assertThrows(IllegalStateException.class, () -> visits(a).write(sink), "a call without id is a new export");
            assertEquals(first, content(out));
        }
    }

    @Test
    void anExportWhoseCallerLeftIsCompletedByAnother() throws Exception {
        Path out = dir.resolve("left");
        CsvSink sink = CsvSink.to(out.toString());
        LegioNode caller = start(ports[2]);
        try {
            await(() -> services(caller) == 3 && services(a) == 3, "3 members");
            var lost = visits(caller)
                    .map(CsvExportTest::slowAfterTheFirstPartition)
                    .writeAsync("left", sink);
            await(() -> Files.isDirectory(out) && names(out).contains(".part-00000.csv.left"), "a first partition");
            assertFalse(lost.isDone());
        } finally {
            caller.close();
        }
        assertFalse(names(out).contains("_SUCCESS"));

        assertEquals(ROWS, visits(b).write("left", sink));
        assertEquals(expected(), read(out));
        assertTrue(names(out).stream().noneMatch(name -> name.startsWith(".commit") || name.startsWith(".write")));
    }

    @Test
    void anExportWhoseCommitNeverRanIsCompletedByTheNextRun() throws Exception {
        Path out = legioDirectory();
        CsvSink sink = CsvSink.to(out.toUri().toString());
        // reduceByKey is reshaped by the sizes of its blocks, repartition goes by rank: both runs must agree.
        assertThrows(IOException.class, () -> causeOf(() -> spread(a).write("spread", new WithoutCommit(sink))));
        assertEquals(List.of(), read(out));

        assertEquals(ROWS, spread(b).write("spread", sink));
        assertEquals(expected(), read(out));
    }

    @Test
    void aChosenIdIsCheckedBeforeAnything() {
        CsvSink sink = CsvSink.to(dir.resolve("refused").toString());
        for (String id : List.of("", "a b", "../a", "a.b", "é", "x".repeat(129))) {
            assertThrows(IllegalArgumentException.class, () -> visits(a).write(id, sink), id);
        }
        assertThrows(NullPointerException.class, () -> visits(a).write(null, sink));
        var error = assertThrows(IllegalArgumentException.class, () -> visits(a).write("x", new Unsure(sink)));
        assertTrue(error.getMessage().contains("not repeatable"), error.getMessage());
        assertFalse(Files.exists(dir.resolve("refused")));

        assertEquals(ROWS, visits(a).write("x".repeat(128), sink));
    }

    /** A sink written before {@link DataSink#repeatable()}. */
    private record Unsure(CsvSink sink) implements DataSink<Row> {
        @Override
        public void write(String writeId, int partition, Iterator<? extends Row> rows, TaskContext task)
                throws IOException {
            sink.write(writeId, partition, rows, task);
        }
    }

    /** The partitions are written, then the caller fails before the commit. */
    private record WithoutCommit(CsvSink sink) implements DataSink<Row> {
        @Override
        public boolean repeatable() {
            return true;
        }

        @Override
        public Set<Capability> requirements() {
            return sink.requirements();
        }

        @Override
        public void prepare(String writeId, int partitions) throws IOException {
            sink.prepare(writeId, partitions);
        }

        @Override
        public void write(String writeId, int partition, Iterator<? extends Row> rows, TaskContext task)
                throws IOException {
            // Half of the partitions only: the next run writes the others.
            if (partition % 2 == 0) {
                sink.write(writeId, partition, rows, task);
            }
        }

        @Override
        public void commit(String writeId, int partitions) throws IOException {
            throw new IOException("the caller left");
        }
    }

    private static Dataset<Row> visits(LegioNode node) {
        return Datasets.on(node).range(0, ROWS, 3).map(id -> Row.of(List.of("id", "city"), id, "c" + id % 7));
    }

    private static Row slowAfterTheFirstPartition(Row row) {
        if ((Long) row.get("id") >= ROWS / 3) {
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }
        return row;
    }

    private static Dataset<Row> spread(LegioNode node) {
        return Datasets.on(node)
                .range(0, ROWS, 3)
                .toKeyed(id -> id, id -> id)
                .reduceByKey(Long::sum, Partitioning.hash(16))
                .entries()
                .map(e -> Row.of(List.of("id", "city"), e.getKey(), "c" + e.getKey() % 7))
                .repartition(4);
    }

    private static List<Row> expected() {
        List<Row> rows = new ArrayList<>();
        for (long id = 0; id < ROWS; id++) {
            rows.add(Row.of(List.of("id", "city"), id, "c" + id % 7));
        }
        return rows;
    }

    private static List<Row> read(Path out) {
        return Datasets.on(a)
                .read(CsvSource.of(out.toUri().toString()).type("id", CsvType.LONG))
                .collect()
                .stream()
                .sorted(Comparator.comparing(row -> (Long) row.get("id")))
                .toList();
    }

    private static Path legioDirectory() {
        return Path.of(URI.create("legio://" + CLUSTER + "/exports/" + TREE.incrementAndGet()));
    }

    private static void causeOf(Runnable run) throws Exception {
        try {
            run.run();
        } catch (RuntimeException e) {
            throw e.getCause() instanceof Exception cause ? cause : e;
        }
    }

    private static List<String> names(Path directory) throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            return files.map(p -> p.getFileName().toString()).toList();
        }
    }

    private static Map<String, String> content(Path directory) throws IOException {
        Map<String, String> content = new TreeMap<>();
        for (String name : names(directory)) {
            content.put(name, Files.readString(directory.resolve(name)));
        }
        return content;
    }

    private static int services(LegioNode node) {
        return Math.min(
                node.serviceDirectory().targets(Datasets.SERVICE).size(),
                node.serviceDirectory().targets(LegioFiles.SERVICE).size());
    }

    private interface Condition {
        boolean holds() throws Exception;
    }

    private static void await(Condition condition, String what) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.holds()) {
            assertTrue(System.nanoTime() < deadline, "timed out: " + what);
            Thread.sleep(10);
        }
    }

    private static LegioNode start(int port) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(Datasets.SERVICE)
                .service(LegioFiles.SERVICE)
                .clusterName(CLUSTER)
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
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : ports) {
            builder.seeds("127.0.0.1:" + seed);
        }
        return LegioNode.start(builder.build());
    }
}
