package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.sql.SqlStep.Filter;
import io.fginc.legio.sql.SqlStep.Group;
import io.fginc.legio.sql.SqlStep.GroupFilter;
import io.fginc.legio.sql.SqlStep.Join;
import io.fginc.legio.sql.SqlStep.JoinStrategy;
import io.fginc.legio.sql.SqlStep.JoinType;
import io.fginc.legio.sql.SqlStep.Read;
import io.fginc.legio.sql.SqlStep.Result;
import io.fginc.legio.sql.SqlStep.ResultColumn;
import java.nio.file.Path;
import java.util.List;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The steps of a query, compared with what its rows are computed by. */
class SqlPlanTest {

    private static final OptionalInt NONE = OptionalInt.empty();
    private static final Pattern REDUCED_IN_STAGE_1 = Pattern.compile("Stage 1 \\(\\d+ tasks?\\): reduce by key");
    private static final Pattern PUSHED = Pattern.compile(" where (.*?) → ");

    private static LegioNode node;
    private static LegioSql sql;

    @TempDir
    static Path dir;

    @BeforeAll
    static void start() throws Exception {
        node = TestCluster.start("sql-plan-" + UUID.randomUUID(), TestPorts.free(1)[0]);
        TestCluster.await("ready", node::isReady);
        sql = LegioSql.on(Datasets.on(node));
        try (Reference duckdb = new Reference()) {
            duckdb.execute("COPY (SELECT range AS id, 'ville ' || range % 5 AS ville, range % 3 AS client,"
                    + " CAST(range * 1.5 AS DECIMAL(12, 2)) AS montant, CAST(range AS DOUBLE) / 3 AS poids,"
                    + " DATE '2026-01-01' + CAST(range AS INTEGER) AS \"jour de vente\", range % 2 = 0 AS ok"
                    + " FROM range(200)) TO '" + dir.resolve("ventes.parquet") + "' (FORMAT parquet)");
            duckdb.execute("COPY (SELECT range AS numero, 'client ' || range AS nom, range % 2 AS rang"
                    + " FROM range(4)) TO '" + dir.resolve("clients.parquet") + "' (FORMAT parquet)");
        }
        for (String table : List.of("ventes", "clients")) {
            sql = sql.withTable(
                    table, ParquetSource.of(dir.resolve(table + ".parquet").toString()));
        }
        SqlSchema schema = sql.query("SELECT * FROM ventes").schema();
        List<Row> rows = sql.query("SELECT * FROM ventes").rows().collect();
        sql = sql.withTable("maison", schema, new Rows(rows, 2)).withMap("en_map", schema, "ventes");
        for (Row row : rows) {
            node.<Object, Row>memberMap("ventes").put(row.get("id"), row);
        }
    }

    @AfterAll
    static void stop() {
        node.close();
    }

    @Test
    void readingGroupingAndHavingAreToldApart() {
        assertEquals(
                List.of(
                        new Read("ventes", "ventes", List.of("ville", "montant"), List.of(), List.of(), stage(0)),
                        new Group(List.of("ville"), List.of("COUNT(*)", "SUM(montant)"), stage(1)),
                        new GroupFilter(List.of("SUM(montant) >= 10"), stage(1)),
                        new Result(
                                List.of(
                                        new ResultColumn("ville", "ville"),
                                        new ResultColumn("nb", "COUNT(*)"),
                                        new ResultColumn("total", "SUM(montant)")),
                                stage(1))),
                sql.query("""
                        SELECT ville, COUNT(*) AS nb, SUM(montant) AS total
                        FROM ventes
                        GROUP BY ville
                        HAVING SUM(montant) >= 10
                        """).plan());
    }

    @Test
    void aWhereGivenInPartToTheSourceShowsBothParts() {
        SqlDataset query = sql.query("SELECT ville FROM ventes WHERE montant > 5 AND id + 1 > 3 AND ok IS TRUE");

        Read read = only(Read.class, query);
        assertEquals(List.of("id", "ville", "montant", "ok"), read.columns());
        assertEquals(List.of("montant > 5"), read.pushed());
        assertEquals(List.of("id + 1 > 3", "ok IS TRUE"), read.remaining());
        assertEquals(List.of("montant > 5"), pushedInExplain(query));
        assertEquals(List.of(Read.class, Result.class), kinds(query));
    }

    @Test
    void aConditionGivenInAWeakerFormIsInBothParts() {
        SqlDataset query = sql.query("SELECT id FROM ventes WHERE (montant > 5 AND id + 1 > 3) OR id = 0");

        Read read = only(Read.class, query);
        assertEquals(List.of("montant > 5 OR id = 0"), read.pushed());
        assertEquals(List.of("montant > 5 AND id + 1 > 3 OR id = 0"), read.remaining());
    }

    @Test
    void aSourceThatRefusesFiltersLeavesThemToTheCluster() {
        for (String table : List.of("maison", "en_map")) {
            SqlDataset query = sql.query("SELECT ville FROM " + table + " WHERE montant > 5");
            Read read = only(Read.class, query);
            assertEquals(table, read.table());
            assertEquals(List.of("ville", "montant"), read.columns());
            assertEquals(List.of(), read.pushed(), table);
            assertEquals(List.of("montant > 5"), read.remaining(), table);
        }
    }

    @Test
    void aJoinShowsTheStrategyItRunsWith() {
        String text = "SELECT v.id, c.nom FROM ventes v %s JOIN clients c ON v.client = c.numero";
        for (JoinType type : JoinType.values()) {
            String joined = text.formatted(type);
            JoinStrategy expected = switch (type) {
                // The smaller side, unless its rows without a match are kept.
                case INNER, LEFT -> JoinStrategy.COPY_RIGHT;
                case RIGHT -> JoinStrategy.COPY_LEFT;
                case FULL -> JoinStrategy.REDISTRIBUTE;
            };
            assertJoin(type, expected, sql.query(joined));
            assertJoin(
                    type, JoinStrategy.REDISTRIBUTE, sql.withBroadcastLimit(0).query(joined));
        }
        assertJoin(
                JoinType.INNER,
                JoinStrategy.COPY_LEFT,
                sql.query("SELECT v.id FROM clients c JOIN ventes v ON v.client = c.numero"));
    }

    private static void assertJoin(JoinType type, JoinStrategy strategy, SqlDataset query) {
        Join join = only(Join.class, query);
        assertEquals(type, join.type());
        assertEquals(strategy, join.strategy(), type::toString);
        String explained = query.rows().explain();
        assertEquals(strategy != JoinStrategy.REDISTRIBUTE, explained.contains("broadcast "), explained);
    }

    @Test
    void theConditionsOfAJoinAreWhereTheyAreTested() {
        assertEquals(
                List.of(
                        new Read(
                                "ventes",
                                "v",
                                List.of("id", "client", "montant"),
                                List.of("v.montant > 10"),
                                List.of(),
                                NONE),
                        new Read(
                                "clients",
                                "c",
                                List.of("numero", "nom", "rang"),
                                List.of("c.rang = 1"),
                                List.of(),
                                NONE),
                        new Join(
                                JoinType.INNER,
                                List.of("v"),
                                List.of("c"),
                                List.of("v.client = c.numero"),
                                List.of("v.id > c.rang"),
                                JoinStrategy.COPY_RIGHT,
                                NONE),
                        new Filter(List.of("v.id + c.rang > 3"), NONE),
                        new Result(List.of(new ResultColumn("id", "v.id"), new ResultColumn("nom", "c.nom")), NONE)),
                sql.query("""
                        SELECT v.id, c.nom
                        FROM ventes v JOIN clients c ON v.client = c.numero AND c.rang = 1 AND v.id > c.rang
                        WHERE v.montant > 10 AND v.id + c.rang > 3
                        """).plan());

        // The left side is kept whole: its condition decides of the match, not of the reading.
        SqlDataset left = sql.query("""
                SELECT v.id FROM ventes v LEFT JOIN clients c ON v.client = c.numero AND v.montant > 10 AND c.rang = 1
                WHERE c.nom IS NULL
                """);
        Read ventes = (Read) left.plan().get(0);
        assertEquals(List.of(), concat(ventes.pushed(), ventes.remaining()));
        assertEquals(List.of("c.rang = 1"), ((Read) left.plan().get(1)).pushed());
        assertEquals(List.of("v.montant > 10"), only(Join.class, left).conditions());
        assertEquals(List.of("c.nom IS NULL"), only(Filter.class, left).conditions());
    }

    @Test
    void joinsOfJoinsNameTheTablesOfEachSide() {
        String nested = "SELECT a.id FROM ventes a JOIN %s ON a.id = b.id";
        List<Join> after = joins(sql.query(nested.formatted("ventes b") + " JOIN clients ON b.client = numero"));
        assertEquals(List.of("a"), after.get(0).left());
        assertEquals(List.of("b"), after.get(0).right());
        assertEquals(List.of("a", "b"), after.get(1).left());
        assertEquals(List.of("clients"), after.get(1).right());
        assertEquals(List.of("b.client = clients.numero"), after.get(1).equalities());

        List<Join> inside = joins(sql.query(nested.formatted("(ventes b JOIN clients c ON b.client = c.numero)")));
        assertEquals(List.of("b"), inside.get(0).left());
        assertEquals(List.of("c"), inside.get(0).right());
        assertEquals(List.of("a"), inside.get(1).left());
        assertEquals(List.of("b", "c"), inside.get(1).right());
        assertEquals(List.of("a.id = b.id"), inside.get(1).equalities());
    }

    @Test
    void aStageIsTheOneOfExplainOrAbsent() {
        for (String table : List.of("ventes", "maison", "en_map")) {
            SqlDataset flat = sql.query("SELECT id FROM " + table + " WHERE id > 3");
            assertEquals(List.of(stage(0), stage(0)), stages(flat));
            assertEquals(1, stagesInExplain(flat));

            SqlDataset grouped = sql.query("SELECT ville, SUM(id) AS s FROM " + table + " GROUP BY ville");
            assertEquals(List.of(stage(0), stage(1), stage(1)), stages(grouped));
            assertEquals(2, stagesInExplain(grouped));
            String explained = grouped.rows().explain();
            assertTrue(REDUCED_IN_STAGE_1.matcher(explained).find(), explained);

            SqlDataset whole = sql.query("SELECT SUM(id) AS s FROM " + table);
            assertEquals(List.of(NONE, NONE, NONE), stages(whole));
            assertEquals(new Group(List.of(), List.of("SUM(id)"), NONE), only(Group.class, whole));
        }
        SqlDataset join = sql.query("SELECT v.id FROM ventes v JOIN clients c ON v.client = c.numero");
        assertTrue(join.plan().stream().allMatch(step -> step.stage().isEmpty()));
    }

    @Test
    void askingForThePlanRunsNoJob() {
        int before = Datasets.on(node).jobDiagnostics().size();
        SqlDataset query = sql.query(
                "SELECT c.nom, SUM(v.montant) AS total FROM ventes v JOIN clients c ON v.client = c.numero GROUP BY c.nom");
        assertEquals(5, query.plan().size());
        assertEquals(before, Datasets.on(node).jobDiagnostics().size());

        // What is counted does count.
        query.rows().collect();
        assertTrue(Datasets.on(node).jobDiagnostics().size() > before);
    }

    @Test
    void expressionsNameTheColumnsOfTheTables() {
        assertExpression("SUM(montant)", "SUM(montant)");
        assertExpression("AVG(montant + 1)", "AVG(montant + 1)");
        assertExpression("client * (id - (client - 1))", "client * (id - (client - 1))");
        assertExpression("\"jour de vente\"", "\"jour de vente\"");
        assertExpression("COALESCE(ville, 'l''autre')", "COALESCE(ville, 'l''autre')");
        assertExpression("CASE WHEN ok THEN 'a' ELSE ville END", "CASE WHEN ok THEN 'a' ELSE ville END");
        assertExpression("CAST(id AS DOUBLE)", "CAST(id AS DOUBLE)");

        assertCondition("id >= 1 AND id <= 5", "id BETWEEN 1 AND 5");
        assertCondition("id IN (1, 2, 3)", "id IN (1, 2, 3)");
        assertCondition("ville IS NOT NULL", "ville IS NOT NULL");
        assertCondition("\"jour de vente\" >= DATE '2026-02-01'", "\"jour de vente\" >= DATE '2026-02-01'");
    }

    private static void assertExpression(String shown, String written) {
        Result result = only(Result.class, sql.query("SELECT " + written + " AS x FROM ventes"));
        assertEquals(List.of(new ResultColumn("x", shown)), result.columns());
    }

    private static void assertCondition(String shown, String written) {
        Read read = only(Read.class, sql.query("SELECT id FROM maison WHERE " + written));
        assertEquals(shown, String.join(" AND ", read.remaining()));
    }

    /** What no step describes is not run either. */
    @Test
    void whatThePlanCannotShowIsRefused() {
        for (String text : List.of(
                "SELECT id FROM ventes ORDER BY id",
                "SELECT id FROM ventes LIMIT 3",
                "SELECT DISTINCT ville FROM ventes",
                "SELECT COUNT(DISTINCT ville) FROM ventes",
                "SELECT id FROM ventes UNION SELECT numero FROM clients",
                "SELECT id FROM (SELECT id FROM ventes) t",
                "SELECT id FROM ventes WHERE id IN (SELECT numero FROM clients)",
                "SELECT SUM(id) OVER (PARTITION BY ville) FROM ventes")) {
            assertThrows(SqlRefusedException.class, () -> sql.query(text), text);
        }
    }

    @Test
    void aRefusalSaysWhereInTheQuery() {
        assertRefusedAt(2, 6, "SELECT id\nFROM FROM ventes");
        assertRefusedAt(2, 3, "SELECT id,\n  inconnue\nFROM ventes");
        assertRefusedAt(3, 14, "SELECT id\nFROM ventes\nWHERE id IN (SELECT numero FROM clients)");

        SqlRefusedException nowhere = new SqlRefusedException("no position", null);
        assertTrue(nowhere.line().isEmpty() && nowhere.column().isEmpty());
    }

    private static void assertRefusedAt(int line, int column, String text) {
        SqlRefusedException refused = assertThrows(SqlRefusedException.class, () -> sql.query(text));
        assertEquals(OptionalInt.of(line), refused.line(), refused.getMessage());
        assertEquals(OptionalInt.of(column), refused.column(), refused.getMessage());
    }

    private static <T extends SqlStep> T only(Class<T> kind, SqlDataset query) {
        List<T> steps =
                query.plan().stream().filter(kind::isInstance).map(kind::cast).toList();
        assertEquals(1, steps.size(), () -> query.plan().toString());
        return steps.getFirst();
    }

    private static List<Join> joins(SqlDataset query) {
        return query.plan().stream()
                .filter(Join.class::isInstance)
                .map(Join.class::cast)
                .toList();
    }

    private static List<Class<?>> kinds(SqlDataset query) {
        return query.plan().stream().<Class<?>>map(Object::getClass).toList();
    }

    private static List<OptionalInt> stages(SqlDataset query) {
        return query.plan().stream().map(SqlStep::stage).toList();
    }

    private static long stagesInExplain(SqlDataset query) {
        return query.rows()
                .explain()
                .lines()
                .filter(line -> line.strip().startsWith("Stage "))
                .count();
    }

    /** What the dataset engine says its files are read with. */
    private static List<String> pushedInExplain(SqlDataset query) {
        Matcher where = PUSHED.matcher(query.rows().explain());
        assertTrue(where.find(), query.rows().explain());
        return List.of(where.group(1).split(" and "));
    }

    private static List<String> concat(List<String> first, List<String> second) {
        return Stream.concat(first.stream(), second.stream()).toList();
    }

    private static OptionalInt stage(int number) {
        return OptionalInt.of(number);
    }
}
