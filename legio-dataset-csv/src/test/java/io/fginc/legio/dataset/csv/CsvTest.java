package io.fginc.legio.dataset.csv;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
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
import io.fginc.legio.dataset.api.Partitioning;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** CSV files read and written by datasets on two real nodes in this JVM. */
class CsvTest {

    private static final List<String> COLUMNS = List.of("id", "name", "day");
    private static LegioNode a;
    private static LegioNode b;

    @TempDir
    Path dir;

    @Test
    void previousConstructorsKeepWholeFilesAndMultilineFields() throws IOException {
        Path file = Files.writeString(dir.resolve("old.csv"), "id;name\n1;\"two\nlines\"\n");
        var source = new CsvSource(file.toString(), ';', true, List.of(), Map.of(), 1024);
        assertEquals(CsvSource.of(file.toString()).delimiter(';').maxRecordChars(1024), source);
        assertEquals(List.of(new CsvSource.FileSplit(file.toUri().toString())), source.splits());
    }

    @BeforeAll
    static void startCluster() throws Exception {
        String cluster = "csv-" + UUID.randomUUID();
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
    void csvOnLegioRequiresFilesForBothReadingAndWriting() {
        var csv = new Capability("dataset.csv", 1);
        assertEquals(Set.of(csv), CsvSource.of("data").requirements());
        assertEquals(Set.of(csv), CsvSink.to("out").requirements());
        var required = Set.of(csv, new io.fginc.legio.spi.ServiceDirectory.Capability("files", 1));
        assertEquals(required, CsvSource.of("legio:/tree/data").requirements());
        var sink = CsvSink.to("legio:/tree/out");
        assertEquals(required, sink.requirements());
        assertEquals(required, sink.localRequirements());
    }

    @Test
    void theParserReadsQuotesLineBreaksAndNulls() throws IOException {
        CsvRecords records = records("﻿a,\"b,1\",,\"\"\r\n\n\"x\"\"y\",\"two\nlines\"\rlast");
        assertEquals(Arrays.asList("a", "b,1", null, ""), records.next().values());
        assertEquals(List.of(), records.next().values(), "an empty line: no field");
        assertEquals(List.of("x\"y", "two\nlines"), records.next().values());
        assertEquals(List.of("last"), records.next().values());
        assertNull(records.next());
        assertThrows(IOException.class, () -> records("\"open").next());
    }

    @Test
    void aRecordTellsTheLineItStartsOn() throws IOException {
        CsvRecords records = records("a\n\"two\nlines\"\n\nlast");
        List<Long> lines = new ArrayList<>();
        for (var record = records.next(); record != null; record = records.next()) lines.add(record.line());
        assertEquals(List.of(1L, 2L, 4L, 5L), lines);
    }

    @Test
    void textAfterAClosingQuoteIsRefused() throws IOException {
        CsvRecords records = records("ok\n\"a\"b\n");
        records.next();
        IOException e = assertThrows(IOException.class, records::next);
        assertTrue(e.getMessage().contains("line 2"), e.getMessage());
    }

    @Test
    void aLimitBelowTheReaderBufferStillReadsShortRecordsAndRefusesLongOnes() throws IOException {
        assertEquals(List.of("a", "b"), records("a,b").next().values(), "no line break at the end");
        for (int length : new int[] {101, 9_000, 20_000, 200_000}) {
            CsvRecords records = records("x".repeat(length));
            assertThrows(IOException.class, records::next, length + " characters");
        }
    }

    private static CsvRecords records(String text) throws IOException {
        return new CsvRecords(new BufferedReader(new StringReader(text)), ',', 100, true, true);
    }

    @Test
    void rowsWrittenByPartitionAreReadBackTypedAndFiltered() throws IOException {
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < 90; i++) {
            String name = switch (i % 5) {
                case 0 -> "plain " + i;
                case 1 -> "with, comma";
                case 2 -> "with \"quotes\"\nand a line";
                case 3 -> null;
                default -> "";
            };
            rows.add(Row.of(COLUMNS, i, name, LocalDate.of(2024, 1, 1).plusDays(i)));
        }
        Path out = dir.resolve("out");

        long written = Datasets.on(a).fromCollection(rows, 3).write(CsvSink.to(out.toString()));

        assertEquals(90, written);
        assertEquals(
                List.of("_SUCCESS", "part-00000.csv", "part-00001.csv", "part-00002.csv"),
                names(out),
                "one file per partition, no temporary file left");
        assertTrue(Files.readString(out.resolve("part-00000.csv")).startsWith("id,name,day\n0,plain 0,2024-01-01\n"));

        CsvSource source = CsvSource.of(out.toString()).type("id", CsvType.INT).type("day", CsvType.DATE);
        Dataset<Row> read = Datasets.on(b).read(source);
        assertEquals(3, read.partitions());
        List<Row> back = read.collect();
        assertEquals(rows, back, "the same rows, nulls and empty strings included");

        Dataset<Row> late = read.where(Filter.and(Filter.ge("id", 80), Filter.ne("name", "with, comma")));
        assertTrue(
                late.explain().contains("csv '" + out + "' where id >= 80 and name <> 'with, comma' → result"),
                late.explain());
        assertEquals(
                List.of(80, 82, 84, 85, 87, 89),
                late.map(r -> (Integer) r.get("id")).collect());
    }

    @Test
    void spreadsheetExportProtectsHeadersAndTextAcrossPartitionsButKeepsNumbers() throws IOException {
        Path out = dir.resolve("spreadsheet");
        List<String> columns = List.of("=1+2", " +name", "-title", "@label", "i", "d", "amount", "empty", "absent");
        Row row = Row.of(columns, "=a;\"b\"", "+2", "-3", "@id", -3, -1.5, new BigDecimal("-12.50"), "", null);
        CsvSink sink = CsvSink.to(out.toString())
                .forSpreadsheet()
                .delimiter(';')
                .header(true)
                .overwriting();
        assertEquals(2, Datasets.on(a).fromCollection(List.of(row, row), 2).write(sink));
        for (String file : List.of("part-00000.csv", "part-00001.csv")) {
            assertEquals(
                    "'=1+2;' +name;'-title;'@label;i;d;amount;empty;absent\n"
                            + "\"'=a;\"\"b\"\"\";'+2;'-3;'@id;-3;-1.5;-12.50;\"\";\n",
                    Files.readString(out.resolve(file)));
        }
    }

    @Test
    void spreadsheetExportHandlesControlsAndWhitespaceWithoutChangingOrdinaryText() throws IOException {
        Path out = dir.resolve("controls");
        List<String> prefix = List.of(
                "\ttext", "\rtext", "\ntext", "\u0000text", "\uFEFF=1", " \t+1", "\u00A0@x", "＝1", "＋1", "－1", "＠x");
        List<String> unchanged = List.of("x=1", "a,b", "a\nb", "'=1", " text ", " ");
        CsvSink sink = CsvSink.to(out.toString()).forSpreadsheet().header(false);
        sink.prepare("w", 1);
        sink.write(
                "w",
                0,
                Stream.concat(prefix.stream(), unchanged.stream())
                        .map(value -> Row.of(List.of("v"), value))
                        .iterator(),
                TASK);
        sink.commit("w", 1);
        try (var in = Files.newBufferedReader(out.resolve("part-00000.csv"))) {
            var records = new CsvRecords(in, ',', 100, true, true);
            for (String value : prefix)
                assertEquals(List.of("'" + value), records.next().values());
            for (String value : unchanged)
                assertEquals(List.of(value), records.next().values());
            assertNull(records.next());
        }
    }

    @Test
    void standardCsvPreservesFormulaLikeHeadersAndValues() throws IOException {
        Path out = dir.resolve("standard");
        CsvSink sink = new CsvSink(out.toString(), ',', true, false);
        assertEquals(CsvSink.to(out.toString()), sink);
        sink.prepare("w", 1);
        sink.write(
                "w",
                0,
                List.of(Row.of(List.of("@name", "+value"), "=1+2", "-3")).iterator(),
                TASK);
        sink.commit("w", 1);
        assertEquals("@name,+value\n=1+2,-3\n", Files.readString(out.resolve("part-00000.csv")));
    }

    @Test
    void aDirectoryWithAnEarlierWriteIsRefusedUnlessOverwritten() throws IOException {
        Path out = dir.resolve("again");
        Dataset<Row> one = Datasets.on(a).fromCollection(List.of(Row.of(List.of("x"), "1")), 1);
        one.write(CsvSink.to(out.toString()));

        assertThrows(IllegalStateException.class, () -> one.write(CsvSink.to(out.toString())));
        assertEquals(1, one.write(CsvSink.to(out.toString()).overwriting()));
        assertEquals(List.of("_SUCCESS", "part-00000.csv"), names(out));
    }

    @Test
    void aPartitionIsCommittedOnceWhateverTheAttempts() throws IOException {
        Path out = dir.resolve("once");
        CsvSink sink = CsvSink.to(out.toString()).header(false);
        sink.prepare("w", 1);

        sink.write("w", 0, List.of(Row.of(List.of("x"), "first")).iterator(), TASK);
        sink.write("w", 0, List.of(Row.of(List.of("x"), "second")).iterator(), TASK);

        sink.commit("w", 1);
        assertEquals("first\n", Files.readString(out.resolve("part-00000.csv")));
        assertEquals(List.of("_SUCCESS", "part-00000.csv"), names(out));
    }

    @Test
    void aLateTaskOfAnEarlierWriteDoesNotSlipItsFileIntoTheNextOne() throws IOException {
        Path out = dir.resolve("late");
        CsvSink sink = CsvSink.to(out.toString()).header(false).overwriting();
        sink.prepare("a", 1);
        // Write b starts while a task of write a, cancelled, still runs.
        sink.prepare("b", 1);
        sink.write("a", 0, List.of(Row.of(List.of("x"), "late, from a")).iterator(), TASK);
        sink.write("b", 0, List.of(Row.of(List.of("x"), "from b")).iterator(), TASK);
        sink.commit("b", 1);

        assertEquals("from b\n", Files.readString(out.resolve("part-00000.csv")));
        assertEquals(List.of("_SUCCESS", "part-00000.csv"), names(out));
        assertEquals(
                List.of(Row.of(List.of("c0"), "from b")),
                Datasets.on(a).read(CsvSource.of(out.toString()).header(false)).collect());
    }

    @Test
    void aFileWithoutHeaderGetsNamedOrNumberedColumns() throws IOException {
        Path file = dir.resolve("plain.csv");
        Files.writeString(file, "1;a\n2;b\n");

        List<Row> numbered = Datasets.on(a)
                .read(CsvSource.of(file.toString()).header(false).delimiter(';'))
                .collect();
        assertEquals(List.of(Row.of(List.of("c0", "c1"), "1", "a"), Row.of(List.of("c0", "c1"), "2", "b")), numbered);

        List<Row> named = Datasets.on(a)
                .read(CsvSource.of(file.toString())
                        .header(false)
                        .delimiter(';')
                        .columns("n", "letter")
                        .type("n", CsvType.LONG))
                .where(Filter.gt("n", 1L))
                .collect();
        assertEquals(List.of(Row.of(List.of("n", "letter"), 2L, "b")), named);
    }

    @Test
    void aTypeAppliesToAGeneratedColumnName() throws IOException {
        Path file = dir.resolve("typed.csv");
        Files.writeString(file, "1,x\n2,y\n");
        List<Row> rows = Datasets.on(a)
                .read(CsvSource.of(file.toString()).header(false).type("c0", CsvType.INT))
                .collect();
        assertEquals(List.of(Row.of(List.of("c0", "c1"), 1, "x"), Row.of(List.of("c0", "c1"), 2, "y")), rows);
    }

    @Test
    void aSingleColumnNullComesBackAsWritten() throws IOException {
        Path out = dir.resolve("single");
        List<String> v = List.of("v");
        List<Row> written = List.of(
                new Row(v, Arrays.asList("a")),
                new Row(v, Arrays.asList((Object) null)),
                new Row(v, Arrays.asList("")),
                new Row(v, Arrays.asList((Object) null)));
        CsvSink sink = CsvSink.to(out.toString());
        sink.prepare("w", 1);
        sink.write("w", 0, written.iterator(), TASK);
        sink.commit("w", 1);
        assertEquals(written, Datasets.on(a).read(CsvSource.of(out.toString())).collect());
        // With several columns, an empty line is still nothing.
        Path wide = dir.resolve("wide.csv");
        Files.writeString(wide, "x,y\n1,2\n\n3,4\n\n");
        assertEquals(2, Datasets.on(a).read(CsvSource.of(wide.toString())).count());
    }

    @Test
    void aRecordLongerThanTheLimitFailsTheTask() throws IOException {
        Path file = dir.resolve("long.csv");
        Files.writeString(file, "v\nshort\n\"" + "x".repeat(500) + "\"\n");
        Dataset<Row> limited = Datasets.on(a).read(CsvSource.of(file.toString()).maxRecordChars(100));
        Exception e = assertThrows(Exception.class, limited::count);
        assertTrue(String.valueOf(e.getMessage()).contains("longer than 100 characters"), String.valueOf(e));
        assertEquals(2, Datasets.on(a).read(CsvSource.of(file.toString())).count());
    }

    @Test
    void aSymbolicLinkInTheDirectoryIsNotRead() throws IOException {
        Path outside = Files.createDirectories(dir.resolve("outside"));
        Files.writeString(outside.resolve("secret.csv"), "v\nsecret\n");
        Path in = Files.createDirectories(dir.resolve("in"));
        Files.writeString(in.resolve("plain.csv"), "v\nplain\n");
        Files.createSymbolicLink(in.resolve("link.csv"), outside.resolve("secret.csv"));
        assertEquals(
                List.of(Row.of(List.of("v"), "plain")),
                Datasets.on(a).read(CsvSource.of(in.toString())).collect());
    }

    @Test
    void aMissingLocationFailsTheReadAndABadValueTheJob() throws IOException {
        assertThrows(
                LegioException.class,
                () -> Datasets.on(a).read(CsvSource.of(dir.resolve("none").toString())));

        Path file = dir.resolve("bad.csv");
        Files.writeString(file, "n\n1\nx\n");
        Dataset<Row> bad = Datasets.on(a).read(CsvSource.of(file.toString()).type("n", CsvType.INT));
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, bad::count);
        assertTrue(e.getMessage().contains("line 3, column n"), e.getMessage());
    }

    /// Whatever the size of the parts, each line is read once, in order.
    @Test
    void aFileReadInPartsGivesTheSameRows() throws IOException {
        for (String text : List.of(
                "id,nom\n1,Zoé\n2,\"a,b\"\n\n3,\"dit \"\"oui\"\"\"\n4,été 🎄\n5,",
                "\uFEFF\n\r\n\n\nid,nom\r\n10,Noël\r\n\r\n11,\r\n12,fin\r\n",
                "id,nom\n",
                "id,nom",
                "",
                "\n\n\n\n")) {
            var file = Files.writeString(dir.resolve("a.csv"), text);
            for (boolean header : new boolean[] {true, false}) {
                var whole = CsvSource.of(file.toString()).header(header);
                var expected = read(whole);
                for (int bytes = 1; bytes <= 50; bytes++) {
                    assertEquals(expected, read(whole.multiline(false).partBytes(bytes)), bytes + ": " + text);
                }
            }
        }
    }

    /// No reading gives rows without an error, wherever the file is cut.
    @Test
    void aLineBreakInAFieldIsAlwaysSeenWhenReadInParts() throws IOException {
        for (String text : List.of(
                "id,nom\n1,a\n2,\"b\n9,c\"\n3,d\n",
                "id,nom\n1,a\n2,\"b\r\n\r\n\r\n9,c\"\n",
                "id,\"n\no\"\n1,a\n",
                "id,nom\n1,\"\n\"\n2,\"\n\"\n")) {
            var source =
                    CsvSource.of(Files.writeString(dir.resolve("a.csv"), text).toString());
            read(source);
            for (int bytes = 1; bytes <= 50; bytes++) {
                var parts = source.multiline(false).partBytes(bytes);
                String message = assertThrows(IOException.class, () -> readAll(parts), bytes + ": " + text)
                        .getMessage();
                assertTrue(message.contains("set multiline to true"), message);
            }
        }
    }

    @Test
    void anErrorGivesTheLineOfTheFile() throws IOException {
        var lines = new ArrayList<>(List.of("n"));
        for (int i = 0; i < 100; i++) lines.add("" + i);
        lines.set(80, "quatre-vingts");
        var file = Files.write(dir.resolve("a.csv"), lines);
        var source = CsvSource.of(file.toString()).type("n", CsvType.INT).multiline(false);
        for (int bytes : List.of(1, 7, 100, 10_000)) {
            String message = assertThrows(IllegalArgumentException.class, () -> read(source.partBytes(bytes)))
                    .getMessage();
            assertTrue(message.contains("a.csv line 81, column n"), message);
        }
    }

    @Test
    void aVeryLongLineIsNotSearchedForEver() throws IOException {
        var file = Files.writeString(dir.resolve("a.csv"), "a\r" + "x".repeat(200_000));
        var source = CsvSource.of(file.toString())
                .multiline(false)
                .maxRecordChars(100)
                .partBytes(1000);
        var split = source.splits().get(1);
        String message = assertThrows(IOException.class, () -> source.read(split, null, TASK))
                .getMessage();
        assertTrue(message.contains("set multiline to true"), message);
    }

    @Test
    void aFileMakesMorePartsThanTheClusterHasPartitions() throws IOException {
        var lines = new ArrayList<>(List.of("n"));
        for (int i = 0; i < 1_000; i++) lines.add("" + i);
        var file = Files.write(dir.resolve("a.csv"), lines);
        var source = CsvSource.of(file.toString()).type("n", CsvType.LONG).multiline(false);
        var rows = Datasets.on(a).read(source.partBytes(10));
        int known = a.info().partitions().size();
        assertTrue(rows.partitions() > known, rows.partitions() + " parts, " + known + " partitions");
        assertEquals(1_000, rows.count());
        // The same holds for what a shuffle makes.
        var one = rows.toKeyed(row -> (Long) row.get("n"), row -> 1)
                .reduceByKey(Integer::sum, Partitioning.hash(known + 1));
        assertEquals(1_000, one.entries().count());
    }

    /// Two members share one file.
    @Test
    void severalMembersReadOneFile() throws IOException {
        var lines = new ArrayList<>(List.of("n,texte"));
        for (int i = 0; i < 20_000; i++) lines.add(i + ",ligne " + i % 7);
        var file = Files.write(dir.resolve("a.csv"), lines);
        var rows = Datasets.on(a)
                .read(CsvSource.of(file.toString())
                        .type("n", CsvType.LONG)
                        .multiline(false)
                        .partBytes(10_000));
        assertTrue(rows.partitions() > 20, "" + rows.partitions());
        assertEquals(
                20_000L * 19_999 / 2,
                rows.map(row -> (Long) row.get("n")).reduce(Long::sum).orElseThrow());
    }

    /// Reads every split, whatever becomes of the others, then gives the first failure.
    private static List<Row> readAll(CsvSource source) throws IOException {
        var rows = new ArrayList<Row>();
        IOException first = null;
        for (var split : source.splits()) {
            try {
                rows.addAll(read(source, split));
            } catch (IOException failure) {
                if (first == null) first = failure;
            } catch (IllegalArgumentException consequence) {
                // rows cut in the middle
            }
        }
        if (first != null) throw first;
        return rows;
    }

    private static List<Row> read(CsvSource source) throws IOException {
        var rows = new ArrayList<Row>();
        for (var split : source.splits()) rows.addAll(read(source, split));
        return rows;
    }

    private static List<Row> read(CsvSource source, CsvSource.FileSplit split) throws IOException {
        var rows = new ArrayList<Row>();
        try {
            source.read(split, null, TASK).forEachRemaining(rows::add);
        } catch (java.io.UncheckedIOException failure) {
            throw new IOException(failure.getMessage(), failure);
        }
        return rows;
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
