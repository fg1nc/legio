package io.fginc.legio.examples.dataset;

import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.parquet.ParquetCodec;
import io.fginc.legio.dataset.parquet.ParquetFile;
import io.fginc.legio.dataset.parquet.ParquetSchema;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.dataset.parquet.ParquetType;
import io.fginc.legio.dataset.parquet.ParquetWriter;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.sql.LegioSql;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlDataset;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * One Parquet file loaded by three nodes, then summed up in SQL from the rows spread over them.
 *
 * <p>What you should see: the columns of the file, found without declaring them; how many of its row groups
 * each node read, and how many sales each node holds after the load; the summary by city, asked from one node and
 * computed by the three; the same summary, computed from the file without loading it.
 *
 * <p>Load the rows when several queries read them. Query the file when one does, or when the rows do not
 * fit in the memory of the cluster.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=sql-parquet}.
 */
public final class SqlParquetDemo {

    private static final int SALES = 24_000;
    private static final int ROW_GROUP_ROWS = 1_000;
    private static final String FILE = "legio:/data/ventes.parquet";

    /** With the share of the sales each city makes, out of 100. */
    private static final Map<String, Integer> CITIES =
            new TreeMap<>(Map.of("Brest", 7, "Lille", 14, "Lyon", 24, "Nantes", 12, "Paris", 35, "Toulouse", 8));

    private SqlParquetDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("sql-parquet");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            Map<String, LegioNode> nodes = new LinkedHashMap<>();
            for (int i = 0; i < 3; i++) {
                nodes.put("nœud " + (i + 1), cluster.start(i));
            }
            cluster.awaitMembers(3, nodes.values().toArray(LegioNode[]::new));
            LegioNode node = nodes.get("nœud 1");
            // Once every copy is in its place, the partitions stay where they are.
            DemoCluster.awaitRedundancy(node, Redundancy.SAFE);

            out.step("Préparer un seul fichier Parquet de " + SALES + " ventes");
            Map<String, Total> expected = writeSales(node);
            int rowGroups;
            try (ParquetFile file = ParquetFile.open(Path.of(URI.create(FILE)))) {
                rowGroups = file.rowGroups();
                out.printf("  %s : %d lignes en %d groupes de lignes", FILE, file.rows(), rowGroups);
                Expect.that(file.rows() == SALES && rowGroups == SALES / ROW_GROUP_ROWS, "chaque vente écrite");
            }

            out.step("Déclarer la table sans schéma : ses colonnes sont lues dans le fichier");
            LegioSql file = LegioSql.on(Datasets.on(node))
                    .withTable("fichier", ParquetSource.of(FILE).byRowGroup());
            SqlDataset sales = file.query("SELECT id, ville, montant FROM fichier");
            print(out, sales.schema());
            Expect.that(
                    describe(sales.schema()).equals("id BIGINT, ville VARCHAR, montant DECIMAL(12, 2)"),
                    "les colonnes du fichier");

            out.step("Charger le fichier dans la map « ventes » : une tâche par groupe de lignes");
            DatasetJob.Handle<Void> load =
                    sales.rows().keyBy(row -> row.get("id")).saveToMapTracked("ventes");
            load.result().join();
            Map<String, Integer> read = tasksByNode(node, load.id(), nodes);
            read.forEach((name, tasks) -> out.printf("  %s a lu %d groupes de lignes", name, tasks));
            Expect.that(
                    read.values().stream().mapToInt(Integer::intValue).sum() == rowGroups,
                    "chaque groupe de lignes lu une fois");
            // Row groups are dealt out evenly, and a late one is given to another node only once most are read.
            Expect.that(
                    read.values().stream().filter(tasks -> tasks > 0).count() >= 2,
                    "au moins deux nœuds lisent le fichier : " + read);

            out.step("Compter les ventes que chaque nœud détient");
            int held = 0;
            for (Map.Entry<String, LegioNode> each : nodes.entrySet()) {
                int rows = each.getValue()
                        .<Long, Row>memberMap("ventes")
                        .localKeySet()
                        .size();
                out.printf("  %s détient %d ventes", each.getKey(), rows);
                Expect.that(rows > 0, each.getKey() + " détient des ventes");
                held += rows;
            }
            Expect.that(held == SALES, "toutes les ventes chargées, une fois chacune : " + held);

            out.step("Faire la synthèse par ville des ventes réparties, depuis le nœud 3 seul");
            // Declared once, the columns are known to every member, and SQL Studio lists the map as a table.
            SqlMaps.of(node).declare("ventes", sales.schema());
            LegioNode asking = nodes.get("nœud 3");
            SqlSchema declared = SqlMaps.of(asking).schema("ventes").orElseThrow();
            SqlDataset summary = LegioSql.on(Datasets.on(asking))
                    .withMap("ventes", declared, "ventes")
                    .query(summaryOf("ventes"));
            print(out, summary.schema());
            summary.rows().explain().lines().forEach(line -> out.println("  " + line));
            DatasetJob.Handle<List<Row>> job = summary.rows().collectTracked();
            List<Row> byCity = sorted(job.result().join());
            print(out, byCity);
            Map<String, Integer> computed = tasksByNode(asking, job.id(), nodes);
            computed.forEach((name, tasks) -> out.printf("  %s a terminé %d tâches", name, tasks));
            Expect.that(computed.values().stream().allMatch(tasks -> tasks > 0), "chaque nœud calcule : " + computed);
            Expect.that(byCity.equals(rows(expected)), "nombres, totaux et moyennes exacts : " + byCity);

            out.step("Faire la même synthèse directement sur le fichier, sans le charger");
            DatasetJob.Handle<List<Row>> direct =
                    file.query(summaryOf("fichier")).rows().collectTracked();
            List<Row> fromFile = sorted(direct.result().join());
            print(out, fromFile);
            Expect.that(fromFile.equals(byCity), "le même résultat");
            out.println("  Résultat identique à celui des ventes chargées");
        }
    }

    private static String summaryOf(String table) {
        return """
                SELECT ville, COUNT(*) AS nb, SUM(montant) AS total, AVG(montant) AS moyenne
                FROM %s
                GROUP BY ville
                """.formatted(table);
    }

    /** Writes the sales in {@link #FILE} and returns what the summary must find, by city. */
    private static Map<String, Total> writeSales(LegioNode node) throws IOException {
        ParquetSchema schema = ParquetSchema.of(
                ParquetSchema.required("id", ParquetType.INT64),
                ParquetSchema.required("ville", ParquetType.STRING),
                ParquetSchema.requiredDecimal("montant", 12, 2));
        Map<String, Total> totals = new TreeMap<>();
        SplittableRandom random = new SplittableRandom(756);
        try (ParquetWriter writer = new ParquetWriter(
                LegioFiles.on(node, "data").newOutputStream("ventes.parquet"),
                schema,
                ParquetCodec.SNAPPY,
                ROW_GROUP_ROWS)) {
            for (long id = 1; id <= SALES; id++) {
                String city = city(random.nextInt(100));
                // Many small sales, a few large ones.
                double size = random.nextDouble();
                BigDecimal amount = BigDecimal.valueOf(500 + (long) (size * size * size * 250_000), 2);
                writer.write(List.of(id, city, amount));
                totals.merge(city, new Total(1, amount), Total::plus);
            }
        }
        return totals;
    }

    private static String city(int draw) {
        int left = draw;
        for (Map.Entry<String, Integer> city : CITIES.entrySet()) {
            left -= city.getValue();
            if (left < 0) {
                return city.getKey();
            }
        }
        throw new IllegalArgumentException("the shares add up to less than " + draw);
    }

    /** The sales of a city. */
    private record Total(long count, BigDecimal amount) {
        Total plus(Total other) {
            return new Total(count + other.count, amount.add(other.amount));
        }
    }

    /** The rows the summary must give, by city: an average has 16 digits after the point. */
    private static List<Row> rows(Map<String, Total> totals) {
        List<Row> rows = new ArrayList<>();
        totals.forEach((city, total) -> rows.add(Row.of(
                List.of("ville", "nb", "total", "moyenne"),
                city,
                total.count(),
                total.amount(),
                total.amount().divide(BigDecimal.valueOf(total.count()), 16, RoundingMode.HALF_UP))));
        return rows;
    }

    private static List<Row> sorted(List<Row> rows) {
        return rows.stream()
                .sorted(Comparator.comparing(row -> (String) row.get("ville")))
                .toList();
    }

    /** How many tasks of a finished job each node ran, all stages together. */
    private static Map<String, Integer> tasksByNode(LegioNode node, String id, Map<String, LegioNode> nodes) {
        DatasetJob job = Await.value(
                "fin du job",
                () -> Datasets.on(node)
                        .job(id)
                        .filter(j -> j.status() == DatasetJob.Status.SUCCEEDED)
                        .orElse(null));
        Map<String, Integer> tasks = new LinkedHashMap<>();
        nodes.forEach((name, each) -> tasks.put(
                name,
                job.stages().stream()
                        .mapToInt(stage -> stage.doneBy().getOrDefault(each.localMember(), 0))
                        .sum()));
        return tasks;
    }

    private static String describe(SqlSchema schema) {
        return schema.columns().stream().map(SqlParquetDemo::describe).collect(Collectors.joining(", "));
    }

    private static String describe(SqlColumn column) {
        return column.name() + " " + column.type();
    }

    private static void print(DemoOutput out, SqlSchema schema) {
        out.println("  colonnes : " + describe(schema));
    }

    private static void print(DemoOutput out, List<Row> summary) {
        out.printf("  %-10s %6s %14s %10s", "ville", "nb", "total", "moyenne");
        for (Row row : summary) {
            out.printf(
                    "  %-10s %6d %14.2f %10.2f", row.get("ville"), row.get("nb"), row.get("total"), row.get("moyenne"));
        }
    }
}
