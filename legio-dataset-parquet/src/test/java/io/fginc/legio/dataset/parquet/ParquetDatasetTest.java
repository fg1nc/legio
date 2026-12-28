package io.fginc.legio.dataset.parquet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TaskContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Parquet files written and read by datasets on two real nodes in this JVM. */
class ParquetDatasetTest {

    private static final ParquetSchema SCHEMA = ParquetSchema.of(
            ParquetSchema.required("id", ParquetType.INT64),
            ParquetSchema.optional("city", ParquetType.STRING),
            ParquetSchema.optional("amount", ParquetType.DOUBLE));

    private static LegioNode a;
    private static LegioNode b;

    @TempDir
    Path dir;

    @BeforeAll
    static void startCluster() throws Exception {
        String cluster = "parquet-" + UUID.randomUUID();
        int[] ports = {TestPorts.one(), TestPorts.one()};
        a = start(cluster, ports[0], ports);
        b = start(cluster, ports[1], ports);
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!(a.isReady()
                && b.isReady()
                && a.members().size() == 2
                && b.members().size() == 2)) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("no cluster of 2");
            }
            Thread.sleep(20);
        }
    }

    @AfterAll
    static void stopCluster() {
        b.close();
        a.close();
    }

    @Test
    void legioFilesAreRequiredLocallyBeforeListingSplitsAndOnExecutors() {
        Capability parquet = new Capability("dataset.parquet", 1);
        assertEquals(Set.of(parquet), ParquetSource.of("data").requirements());
        var source = ParquetSource.of("legio:/tree/data");
        assertEquals(
                Set.of(parquet, new io.fginc.legio.spi.ServiceDirectory.Capability("files", 1)), source.requirements());
        assertEquals(
                source.requirements(), ParquetSink.to("legio:/tree/out", SCHEMA).requirements());
        var failure = assertThrows(LegioException.class, () -> Datasets.on(a).read(source));
        assertTrue(failure.getMessage().contains("dataset.parquet"), failure.getMessage());
        assertTrue(failure.getMessage().contains("files"), failure.getMessage());
    }

    @Test
    void rowsWrittenByPartitionAreReadBackWithThePushedFilter() throws IOException {
        List<Row> rows = new ArrayList<>();
        for (long i = 0; i < 3_000; i++) {
            rows.add(Row.of(SCHEMA.names(), i, i % 4 == 0 ? null : "c" + i % 3, i * 0.5));
        }
        Path out = dir.resolve("sales");

        long written = Datasets.on(a)
                .fromCollection(rows, 3)
                .write(ParquetSink.to(out.toString(), SCHEMA)
                        .codec(ParquetCodec.GZIP)
                        .rowGroupRows(250));

        assertEquals(3_000, written);
        assertEquals(List.of("_SUCCESS", "part-00000.parquet", "part-00001.parquet", "part-00002.parquet"), names(out));
        try (ParquetFile first = ParquetFile.open(out.resolve("part-00000.parquet"))) {
            assertEquals(4, first.rowGroups(), "1000 rows in row groups of 250");
        }

        Dataset<Row> read = Datasets.on(b).read(ParquetSource.of(out.toString()));
        assertEquals(3, read.partitions());
        assertEquals(rows, read.collect());

        Dataset<Row> big = read.where(Filter.and(Filter.ge("id", 2_900L), Filter.ne("city", "c0")));
        assertTrue(
                big.explain().contains("parquet '" + out + "' where id >= 2900 and city <> 'c0' → result"),
                big.explain());
        List<Long> ids = big.map(r -> (Long) r.get("id")).collect();
        assertEquals(
                rows.stream()
                        .filter(r -> (Long) r.get("id") >= 2_900
                                && r.get("city") != null
                                && !r.get("city").equals("c0"))
                        .map(r -> (Long) r.get("id"))
                        .toList(),
                ids);

        Dataset<Row> byGroup =
                Datasets.on(b).read(ParquetSource.of(out.toString()).byRowGroup());
        assertEquals(12, byGroup.partitions());
        assertEquals(750, byGroup.where(Filter.lt("amount", 375.0)).count());

        // Two columns, in the order asked, filtered on a third that the rows do not keep.
        Dataset<Row> projected = Datasets.on(b)
                .read(ParquetSource.of(out.toString()).columns("amount", "id"))
                .where(Filter.eq("city", "c1"));
        assertTrue(projected.explain().contains("columns [amount, id]"), projected.explain());
        assertEquals(
                rows.stream()
                        .filter(r -> "c1".equals(r.get("city")))
                        .map(r -> Row.of(List.of("amount", "id"), r.get("amount"), r.get("id")))
                        .toList(),
                projected.collect());
    }

    @Test
    void aPartitionIsCommittedOnceAndAnEarlierWriteIsKeptUnlessOverwritten() throws IOException {
        Path out = dir.resolve("once");
        ParquetSink sink = ParquetSink.to(out.toString(), SCHEMA);
        sink.prepare("w", 1);
        sink.write("w", 0, List.of(Row.of(SCHEMA.names(), 1L, "first", 1.0)).iterator(), TASK);
        sink.write("w", 0, List.of(Row.of(SCHEMA.names(), 2L, "second", 2.0)).iterator(), TASK);
        sink.commit("w", 1);

        assertEquals(List.of("_SUCCESS", "part-00000.parquet"), names(out));
        assertEquals(
                List.of(Row.of(SCHEMA.names(), 1L, "first", 1.0)),
                Datasets.on(a).read(ParquetSource.of(out.toString())).collect());
        Dataset<Row> one = Datasets.on(a).fromCollection(List.of(Row.of(SCHEMA.names(), 3L, null, null)), 1);
        assertThrows(IllegalStateException.class, () -> one.write(ParquetSink.to(out.toString(), SCHEMA)));
        assertEquals(1, one.write(ParquetSink.to(out.toString(), SCHEMA).overwriting()));
        assertEquals(
                List.of(Row.of(SCHEMA.names(), 3L, null, null)),
                Datasets.on(a).read(ParquetSource.of(out.toString())).collect());
    }

    @Test
    void datesAndDecimalsAreWrittenOrTheWriteShowsNothing() throws IOException {
        ParquetSchema schema = ParquetSchema.of(
                ParquetSchema.required("day", ParquetType.DATE), ParquetSchema.optionalDecimal("amount", 25, 2));
        LocalDate start = LocalDate.of(1969, 12, 1);
        Dataset<Row> rows = Datasets.on(a)
                .range(0, 400, 4)
                .map(i -> Row.of(
                        List.of("day", "amount"),
                        LocalDate.of(1969, 12, 1).plusDays(i),
                        i % 5 == 0 ? null : BigDecimal.valueOf(i - 200, 2)));
        String out = dir.resolve("typed").toString();
        assertEquals(400, rows.write(ParquetSink.to(out, schema).rowGroupRows(20)));
        assertEquals(rows.collect(), Datasets.on(a).read(ParquetSource.of(out)).collect());
        assertEquals(
                List.of(Row.of(List.of("day", "amount"), start.plusDays(33), new BigDecimal("-1.67"))),
                Datasets.on(a)
                        .read(ParquetSource.of(out))
                        .where(Filter.eq("day", start.plusDays(33)))
                        .collect());

        // The last partition holds the value that does not fit.
        Path failed = dir.resolve("failed");
        for (int precision : new int[] {25, 3}) {
            ParquetSchema tight = ParquetSchema.of(ParquetSchema.optionalDecimal("amount", precision, 1));
            Dataset<Row> last = Datasets.on(a)
                    .range(0, 400, 4)
                    .map(i -> Row.of(
                            List.of("amount"),
                            i < 399 ? BigDecimal.ONE : new BigDecimal(precision == 3 ? "100" : "0.25")));
            RuntimeException e =
                    assertThrows(RuntimeException.class, () -> last.write(ParquetSink.to(failed.toString(), tight)));
            String why = "Column amount: DECIMAL(" + precision + ", 1) cannot hold";
            assertTrue(
                    causes(e).stream().anyMatch(c -> c.contains(why)),
                    () -> causes(e).toString());
            assertEquals(
                    List.of(),
                    names(failed).stream().filter(name -> !name.startsWith(".")).toList());
            assertEquals(
                    0, Datasets.on(a).read(ParquetSource.of(failed.toString())).count());
        }
        assertEquals(400, Datasets.on(a).read(ParquetSource.of(out)).count());
    }

    @Test
    void aLateTaskOfAnEarlierWriteDoesNotSlipItsFileIntoTheNextOne() throws IOException {
        Path out = dir.resolve("late");
        ParquetSink sink = ParquetSink.to(out.toString(), SCHEMA).overwriting();
        sink.prepare("a", 1);
        // Write b starts while a task of write a, cancelled, still runs.
        sink.prepare("b", 1);
        sink.write(
                "a", 0, List.of(Row.of(SCHEMA.names(), 1L, "late, from a", 1.0)).iterator(), TASK);
        sink.write("b", 0, List.of(Row.of(SCHEMA.names(), 2L, "from b", 2.0)).iterator(), TASK);
        sink.commit("b", 1);

        assertEquals(List.of("_SUCCESS", "part-00000.parquet"), names(out));
        assertEquals(
                List.of(Row.of(SCHEMA.names(), 2L, "from b", 2.0)),
                Datasets.on(a).read(ParquetSource.of(out.toString())).collect());
    }

    @Test
    void aLowReaderLimitFailsOnlyThatJobOnValidFiles() {
        var rows = List.of(
                Row.of(SCHEMA.names(), 1L, "Lyon", 1.0),
                Row.of(SCHEMA.names(), 2L, "Paris", 2.0),
                Row.of(SCHEMA.names(), 3L, "Rennes", 3.0),
                Row.of(SCHEMA.names(), 4L, "Nice", 4.0));
        String out = dir.resolve("limited").toString();
        assertEquals(4, Datasets.on(a).fromCollection(rows, 2).write(ParquetSink.to(out, SCHEMA)));
        var source = ParquetSource.of(out);
        assertEquals(rows, Datasets.on(b).read(source).collect());

        // Each two-row page fits. Holding a second column alongside the first exceeds the limit.
        var limited = source.limits(new ParquetLimits(2, ParquetLimits.AUTOMATIC));
        for (var member : List.of(a, b)) {
            var failure = assertThrows(
                    RuntimeException.class,
                    () -> Datasets.on(member).read(limited).collect());
            var messages = causes(failure);
            assertTrue(
                    messages.stream()
                            .anyMatch(c -> c.contains("ParquetFormatException")
                                    && c.contains("over the limit of 2 (see ParquetLimits)")),
                    messages.toString());
            for (var survivor : List.of(a, b)) {
                assertTrue(survivor.isReady());
                assertEquals(2, survivor.members().size());
                assertEquals(rows, Datasets.on(survivor).read(source).collect());
            }
        }
    }

    @Test
    void aHostileFileFailsTheJobAndNoMember() throws Exception {
        Path out = dir.resolve("hostile");
        Datasets.on(a)
                .fromCollection(List.of(Row.of(SCHEMA.names(), 1L, "Lyon", 1.0)), 1)
                .write(ParquetSink.to(out.toString(), SCHEMA));
        Path part = out.resolve("part-00000.parquet");
        Files.write(part, ParquetHostileFileTest.withRowCount(Files.readAllBytes(part), Integer.MAX_VALUE));

        Exception e = assertThrows(
                Exception.class,
                () -> Datasets.on(b).read(ParquetSource.of(out.toString())).count());
        assertTrue(
                causes(e).stream().anyMatch(c -> c.contains("ParquetFormatException")),
                causes(e).toString());
        assertTrue(a.isReady()
                && b.isReady()
                && a.members().size() == 2
                && b.members().size() == 2);
        // The same file read within larger limits fails the same way, on what its pages hold.
        e = assertThrows(
                Exception.class,
                () -> Datasets.on(b)
                        .read(ParquetSource.of(out.toString()).limits(new ParquetLimits(Long.MAX_VALUE, 1 << 20)))
                        .count());
        assertTrue(
                causes(e).stream().anyMatch(c -> c.contains("pages end after 1 of")),
                causes(e).toString());
    }

    private static List<String> causes(Throwable e) {
        List<String> causes = new ArrayList<>();
        for (Throwable t = e; t != null && causes.size() < 10; t = t.getCause()) {
            causes.add(t.toString());
        }
        return causes;
    }

    private static List<String> names(Path directory) throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            return files.map(p -> p.getFileName().toString())
                    .sorted(Comparator.naturalOrder())
                    .toList();
        }
    }

    /** A task context for calling a sink directly. */
    private static final TaskContext TASK = new TaskContext() {
        @Override
        public LegioNode legio() {
            return a;
        }

        @Override
        public Member member() {
            return a.localMember();
        }

        @Override
        public <K, V> LegioMap<K, V> map(String name) {
            return a.memberMap(name);
        }
    };

    private static LegioNode start(String cluster, int port, int... seeds) {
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
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : seeds) {
            builder.seeds("127.0.0.1:" + seed);
        }
        return LegioNode.start(builder.build());
    }
}
