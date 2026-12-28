package io.fginc.legio.examples.dataset;

import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.csv.CsvSink;
import io.fginc.legio.dataset.csv.CsvSource;
import io.fginc.legio.dataset.csv.CsvType;
import io.fginc.legio.dataset.jdbc.JdbcConnector;
import io.fginc.legio.dataset.jdbc.JdbcSink;
import io.fginc.legio.dataset.jdbc.JdbcSource;
import io.fginc.legio.dataset.parquet.ParquetCodec;
import io.fginc.legio.dataset.parquet.ParquetFile;
import io.fginc.legio.dataset.parquet.ParquetSchema;
import io.fginc.legio.dataset.parquet.ParquetSink;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.dataset.parquet.ParquetType;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * Datasets read from and written to the outside: Parquet files, a database through JDBC, CSV
 * files, with the filters of {@code where} handed to the source.
 *
 * <p>What you should see: 20,000 sales written as one Parquet file per partition; read back with a
 * filter that the files' row group statistics answer for most row groups, which are skipped; the
 * rows kept inserted into an H2 table, each partition once; read from the table with the filter
 * turned into SQL; written as CSV files and read back, typed.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=dataset-io}.
 */
public final class DatasetIoDemo {

    private static final int SALES = 20_000;
    private static final List<String> COLUMNS = List.of("id", "city", "amount");
    private static final String[] CITIES = {"Lyon", "Paris", "Nantes", "Lille", "Brest"};
    private static final ParquetSchema SCHEMA = ParquetSchema.of(
            ParquetSchema.required("id", ParquetType.INT64),
            ParquetSchema.required("city", ParquetType.STRING),
            ParquetSchema.required("amount", ParquetType.DOUBLE));

    private DatasetIoDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("dataset-io");
    }

    public static void run(DemoOutput out) throws Exception {
        Path dir = Files.createTempDirectory("legio-dataset-io");
        String url = "jdbc:h2:mem:dataset-io-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        try (DemoCluster cluster = DemoCluster.withSlots(2);
                Connection keepAlive = DriverManager.getConnection(url)) {
            LegioNode a = cluster.start(0);
            LegioNode b = cluster.start(1);
            cluster.awaitMembers(2, a, b);

            out.step("parquet: " + SALES + " sales written by 4 tasks, row groups of 1,000 rows");
            Path parquet = dir.resolve("sales");
            long written = Datasets.on(a)
                    .range(0, SALES, 4)
                    .map(i -> Row.of(COLUMNS, i, CITIES[(int) (i % CITIES.length)], (i * 37 % 1_000) + 0.25))
                    .write(ParquetSink.to(parquet.toString(), SCHEMA)
                            .codec(ParquetCodec.SNAPPY)
                            .rowGroupRows(1_000));
            List<Path> files = files(parquet, ".parquet");
            out.printf(
                    "  %d rows in %s",
                    written, files.stream().map(p -> p.getFileName().toString()).toList());
            Expect.that(written == SALES, "every sale written");
            Expect.that(files.size() == 4, "one file per partition");

            out.step("parquet: read back where id >= 18000 and city = 'Lyon'");
            Filter recentLyon = Filter.and(Filter.ge("id", 18_000L), Filter.eq("city", "Lyon"));
            Dataset<Row> lyon =
                    Datasets.on(b).read(ParquetSource.of(parquet.toString())).where(recentLyon);
            lyon.explain().lines().forEach(line -> out.println("  " + line));
            int groups = 0;
            int kept = 0;
            for (Path file : files) {
                try (ParquetFile parquetFile = ParquetFile.open(file)) {
                    for (int g = 0; g < parquetFile.rowGroups(); g++) {
                        groups++;
                        kept += parquetFile.mightMatch(g, recentLyon) ? 1 : 0;
                    }
                }
            }
            List<Row> recent = lyon.collect();
            out.printf(
                    "  %d rows; row groups read: %d of %d, the others skipped by their min/max",
                    recent.size(), kept, groups);
            Expect.that(recent.size() == 400, "2,000 recent sales, one in five in Lyon");
            Expect.that(kept == 2 && groups == 20, "only the row groups that may hold id >= 18000 are read");

            out.step("jdbc: the rows inserted into an H2 table, each partition once");
            try (Statement s = keepAlive.createStatement()) {
                s.executeUpdate("CREATE TABLE sales (id BIGINT PRIMARY KEY, city VARCHAR(20), amount DOUBLE)");
            }
            JdbcConnector db = JdbcConnector.url(url);
            long inserted = lyon.write(JdbcSink.into(db, "sales"));
            out.printf("  %d rows inserted", inserted);
            Expect.that(inserted == 400, "every row inserted");

            out.step("jdbc: read by id range in 4 tasks, the filter run by the database");
            Dataset<Row> large = Datasets.on(b)
                    .read(JdbcSource.table(db, "sales").partitionedBy("id", 18_000, 20_000, 4))
                    .where(Filter.gt("amount", 500.0));
            large.explain().lines().forEach(line -> out.println("  " + line));
            Expect.that(large.explain().contains("where amount > 500.0"), "the filter goes to the source");
            long expectedLarge = recent.stream()
                    .filter(r -> (Double) r.get("amount") > 500.0)
                    .count();

            out.step("csv: written by partition, read back typed");
            Path csv = dir.resolve("large");
            long exported = large.write(CsvSink.to(csv.toString()));
            List<Row> back = Datasets.on(a)
                    .read(CsvSource.of(csv.toString()).type("ID", CsvType.LONG).type("AMOUNT", CsvType.DOUBLE))
                    .collect();
            double total =
                    back.stream().mapToDouble(r -> (Double) r.get("amount")).sum();
            out.printf(
                    "  %d rows in %d files, header %s, amounts adding up to %.2f",
                    exported, files(csv, ".csv").size(), back.getFirst().columns(), total);
            Expect.that(exported == expectedLarge && back.size() == expectedLarge, "the large sales, once each");
        } finally {
            delete(dir);
        }
    }

    private static List<Path> files(Path directory, String extension) throws IOException {
        try (Stream<Path> listed = Files.list(directory)) {
            return listed.filter(p -> p.getFileName().toString().endsWith(extension))
                    .sorted()
                    .toList();
        }
    }

    private static void delete(Path dir) throws IOException {
        try (Stream<Path> all = Files.walk(dir)) {
            for (Path p : all.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }
}
