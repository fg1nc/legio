package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TaskContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.parquet.ParquetSource;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Three members: two in this JVM, one in a JVM without Calcite. */
class SqlClusterTest {

    private static final SqlSchema SCHEMA =
            SqlSchema.of(new SqlColumn("id", SqlType.INTEGER), new SqlColumn("city", SqlType.VARCHAR));
    private static final int PARTS = 12;
    private static final int ROWS = 1200;

    @TempDir
    Path dir;

    private LegioNode a;
    private LegioNode b;
    private Process child;
    private Member remote;

    @BeforeEach
    void start() throws Exception {
        String cluster = "sql-" + UUID.randomUUID();
        int[] ports = TestPorts.free(3);
        a = TestCluster.start(cluster, ports[0]);
        b = TestCluster.start(cluster, ports[1], ports[0]);
        String classPath = Arrays.stream(System.getProperty("java.class.path").split(File.pathSeparator))
                .filter(p -> {
                    String name = Path.of(p).getFileName().toString();
                    return !name.endsWith(".jar")
                            || name.startsWith("legio-")
                            || name.startsWith("slf4j-")
                            || name.startsWith("logback-");
                })
                .collect(Collectors.joining(File.pathSeparator));
        child = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-XX:TieredStopAtLevel=1",
                        "-cp",
                        classPath,
                        OtherMember.class.getName(),
                        cluster,
                        Integer.toString(ports[2]),
                        Integer.toString(ports[0]))
                .redirectErrorStream(true)
                .redirectOutput(dir.resolve("child.log").toFile())
                .start();
        TestCluster.await("three members", () -> {
            assertTrue(child.isAlive(), this::childLog);
            return List.of(a, b).stream()
                    .allMatch(n -> n.members().size() == 3
                            && n.isReady()
                            && n.serviceDirectory()
                                            .targets(io.fginc.legio.dataset.api.Datasets.SERVICE)
                                            .size()
                                    == 3);
        });
        remote = a.members().stream()
                .filter(m -> !m.uuid().equals(a.localMember().uuid())
                        && !m.uuid().equals(b.localMember().uuid()))
                .findFirst()
                .orElseThrow();
    }

    private String childLog() {
        try {
            return Files.readString(dir.resolve("child.log"));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @AfterEach
    void stop() {
        child.destroyForcibly();
        b.close();
        a.close();
    }

    @Test
    void aQueryRunsOnThreeMembersOneOfThemWithoutCalcite() throws Exception {
        List<String> members =
                a.members().stream().map(m -> m.uuid().toString()).toList();
        LegioSql sql = LegioSql.on(Datasets.on(a)).withTable("t", SCHEMA, new Traced(dir.toString(), members, null));
        assertEquals(expected(), result(sql));
        assertEquals(new HashSet<>(members), readers());

        for (int i = 0; i < ROWS; i++) {
            a.<Integer, Row>memberMap("rows").put(i, row(i));
        }
        assertEquals(expected(), result(LegioSql.on(Datasets.on(b)).withMap("t", SCHEMA, "rows")));
    }

    @Test
    void aMemberLostDuringAQueryLosesNoRow() throws Exception {
        String lost = remote.uuid().toString();
        LegioSql sql =
                LegioSql.on(Datasets.on(a)).withTable("t", SCHEMA, new Traced(dir.toString(), List.of(lost), lost));
        CompletableFuture<List<Integer>> query = CompletableFuture.supplyAsync(() -> result(sql));
        // Its tasks have begun and cannot end.
        TestCluster.await("a task on the third member", () -> readers().contains(lost));
        child.destroyForcibly();
        assertTrue(child.waitFor(10, TimeUnit.SECONDS));

        assertEquals(expected(), query.get(60, TimeUnit.SECONDS));
        assertEquals(2, a.members().size());
        assertTrue(readers().size() > 1, () -> "read again by the members left: " + readers());
    }

    @Test
    void groupsAreMergedAcrossMembersEvenWhenOneIsLost() throws Exception {
        onThreeMembersThenTwo(SqlClusterTest::assertGroups);
    }

    @Test
    void tablesAreJoinedAcrossMembersEvenWhenOneIsLost() throws Exception {
        onThreeMembersThenTwo(SqlClusterTest::assertJoins);
    }

    @Test
    void aCopiedTableIsJoinedOnEveryMemberEvenWhenOneIsLost() throws Exception {
        Path places = dir.resolve("places.parquet");
        try (Reference duckdb = new Reference()) {
            duckdb.execute("COPY (SELECT * FROM (VALUES ('Lyon', 69), ('Lyon', 1), ('Nice', 6)) AS p(town, code)) TO '"
                    + places + "' (FORMAT parquet)");
        }
        SqlSchema schema = SqlSchema.of(new SqlColumn("town", SqlType.VARCHAR), new SqlColumn("code", SqlType.INTEGER));
        onThreeMembersThenTwo(tables -> {
            LegioSql sql = tables.withTable("places", schema, ParquetSource.of(places.toString()));
            SqlDataset joined = sql.query(
                    "SELECT code, COUNT(*) AS n, SUM(id) AS total FROM t LEFT JOIN places ON city = town GROUP BY code");
            assertTrue(joined.rows().explain().contains("broadcast left join"), joined.rows()::explain);
            assertEquals(
                    List.of(
                            List.of(1, 400L, 239_800L),
                            List.of(69, 400L, 239_800L),
                            Arrays.asList(null, 800L, 479_600L)),
                    Reference.values(joined));
        });
    }

    private void onThreeMembersThenTwo(Consumer<LegioSql> check) throws Exception {
        List<String> members =
                a.members().stream().map(m -> m.uuid().toString()).toList();
        check.accept(LegioSql.on(Datasets.on(a)).withTable("t", SCHEMA, new Traced(dir.toString(), members, null)));
        assertEquals(new HashSet<>(members), readers());

        String lost = remote.uuid().toString();
        Path again = Files.createDirectory(dir.resolve("again"));
        LegioSql sql = LegioSql.on(Datasets.on(a)).withTable("t", SCHEMA, new Traced(again.toString(), members, lost));
        CompletableFuture<Void> query = CompletableFuture.runAsync(() -> check.accept(sql));
        TestCluster.await("a task on the third member", () -> Files.exists(again.resolve("read-" + lost)));
        child.destroyForcibly();
        assertTrue(child.waitFor(10, TimeUnit.SECONDS));
        query.get(60, TimeUnit.SECONDS);
    }

    /** Ids 600 apart match: half of each side has none. */
    private static void assertJoins(LegioSql sql) {
        String query = "SELECT COUNT(*) AS n, COUNT(x.id) AS lefts, COUNT(y.id) AS rights, SUM(x.id) AS total"
                + " FROM t x # JOIN t y ON x.id = y.id + 600";
        BiConsumer<String, List<Object>> check = (kind, expected) -> assertEquals(
                expected,
                sql.query(query.replace("#", kind)).rows().collect().getFirst().values(),
                kind);
        check.accept("INNER", List.of(600L, 600L, 600L, 539_700L));
        check.accept("LEFT", List.of(1200L, 1200L, 600L, 719_400L));
        check.accept("FULL", List.of(1800L, 1200L, 1200L, 719_400L));
        // The 400 rows without a city match nothing.
        assertEquals(
                400L * 400 * 2 + 400,
                sql.query("SELECT x.id FROM t x LEFT JOIN t y ON x.city = y.city")
                        .rows()
                        .count());
        // Of the rows of x, those of a multiple of 3 have no city, and only id 1198 or 1199 pass nothing.
        assertEquals(
                2 * (399L * 400 / 2) + 2 + 400,
                sql.query("SELECT x.id FROM t x LEFT JOIN t y ON x.city = y.city AND x.id < y.id")
                        .rows()
                        .count());
    }

    private static void assertGroups(LegioSql sql) {
        List<List<Object>> groups = sql
                .query("SELECT city, COUNT(*) AS n, SUM(id) AS total, MAX(id) AS last FROM t GROUP BY city")
                .rows()
                .collect()
                .stream()
                .map(Row::values)
                .sorted(java.util.Comparator.comparing(String::valueOf))
                .toList();
        assertEquals(
                List.of(
                        List.of("Lyon", 400L, 239_800L, 1198),
                        List.of("Paris", 400L, 240_200L, 1199),
                        Arrays.asList(null, 400L, 239_400L, 1197)),
                groups);
        assertEquals(
                List.of(List.of(1200L, 719_400L)),
                sql.query("SELECT COUNT(city) + 400 AS n, SUM(id) AS total FROM t").rows().collect().stream()
                        .map(Row::values)
                        .toList());
    }

    private static List<Integer> result(LegioSql sql) {
        return sql
                .query("SELECT id * 2 AS twice FROM t WHERE city = 'Lyon' AND id >= 100 OR city IS NULL")
                .rows()
                .collect()
                .stream()
                .map(r -> (Integer) r.get("twice"))
                .sorted()
                .toList();
    }

    private static List<Integer> expected() {
        return IntStream.range(0, ROWS)
                .filter(i -> i % 3 == 1 && i >= 100 || i % 3 == 0)
                .mapToObj(i -> i * 2)
                .toList();
    }

    private static Row row(int i) {
        return new Row(List.of("id", "city"), Arrays.asList(i, i % 3 == 0 ? null : i % 3 == 1 ? "Lyon" : "Paris"));
    }

    /** The members a split of {@link Traced} was read on. */
    private Set<String> readers() {
        try (var files = Files.list(dir)) {
            return files.map(f -> f.getFileName().toString())
                    .filter(f -> f.startsWith("read-"))
                    .map(f -> f.substring("read-".length()))
                    .collect(Collectors.toSet());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * A source that leaves a file named after each member reading it.
     *
     * @param readers the members that should read, in turn
     * @param stuck   the member on which reading never ends, or {@code null}
     */
    record Traced(String dir, List<String> readers, String stuck) implements DataSource<Row, Traced.Part> {

        record Part(int index, String reader) implements DataSource.Split {
            @Override
            public List<String> preferredMembers() {
                return List.of(reader);
            }
        }

        @Override
        public List<Part> splits() {
            return IntStream.range(0, PARTS)
                    .mapToObj(i -> new Part(i, readers.get(i % readers.size())))
                    .toList();
        }

        @Override
        public Iterator<Row> read(Part part, Filter filter, TaskContext task) throws Exception {
            String member = task.member().uuid().toString();
            Files.writeString(Path.of(dir, "read-" + member), "");
            if (member.equals(stuck)) {
                Thread.sleep(TimeUnit.MINUTES.toMillis(5));
            }
            return IntStream.range(0, ROWS)
                    .filter(i -> i % PARTS == part.index())
                    .mapToObj(SqlClusterTest::row)
                    .iterator();
        }
    }

    /** The third member. Its class path has Legio and nothing of Calcite. */
    static final class OtherMember {

        private OtherMember() {}

        public static void main(String[] args) throws InterruptedException {
            try {
                Class.forName("org.apache.calcite.rel.RelNode");
                throw new IllegalStateException("Calcite is on the class path");
            } catch (ClassNotFoundException expected) {
                // As a member that only runs tasks.
            }
            try (LegioNode node = TestCluster.start(args[0], Integer.parseInt(args[1]), Integer.parseInt(args[2]))) {
                TestCluster.await("ready", node::isReady);
                Thread.sleep(TimeUnit.MINUTES.toMillis(5));
            }
        }
    }
}
