package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** The schema of a result: what its rows hold, known without running the query. */
class SqlDatasetTest {

    private static final SqlSchema SCHEMA = SqlSchema.of(
            new SqlColumn("i", SqlType.INTEGER),
            new SqlColumn("l", SqlType.BIGINT),
            new SqlColumn("d", SqlType.DOUBLE),
            new SqlColumn("m", SqlType.decimal(12, 2)),
            new SqlColumn("s", SqlType.VARCHAR),
            new SqlColumn("day of sale", SqlType.DATE),
            new SqlColumn("p", SqlType.BOOLEAN));

    private static LegioNode node;
    private static LegioSql sql;

    @BeforeAll
    static void start() throws Exception {
        node = TestCluster.start("sql-dataset-" + UUID.randomUUID(), TestPorts.free(1)[0]);
        TestCluster.await("ready", node::isReady);
        List<String> names = SCHEMA.columns().stream().map(SqlColumn::name).toList();
        LocalDate day = LocalDate.of(2026, 12, 24);
        List<Row> rows = List.of(
                new Row(names, List.of(1, 10L, 0.5, new BigDecimal("12.50"), "Lyon", day, true)),
                new Row(names, List.of(-7, 3L, -2.0, new BigDecimal("-0.01"), "Évry", day.plusDays(1), false)),
                // Values a table accepts and a result never gives: they come in the class of the schema.
                new Row(names, List.of((short) 2, 4, 1.5f, 3, "", day, true)),
                new Row(names, Arrays.asList(null, null, null, null, null, null, null)));
        sql = LegioSql.on(Datasets.on(node))
                .withTable("t", SCHEMA, new Rows(rows, 2))
                .withTable("nothing", SCHEMA, new Rows(List.of(), 0));
    }

    @AfterAll
    static void stop() {
        node.close();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            *                                              | i INTEGER, l BIGINT, d DOUBLE, m DECIMAL(12, 2), s VARCHAR, day of sale DATE, p BOOLEAN
            s AS town, i                                   | town VARCHAR, i INTEGER
            i, l AS "I l"                                  | i INTEGER, I l BIGINT
            i + 1, m * 2 AS twice                          | EXPR$0 INTEGER, twice DECIMAL(22, 2)
            i + l AS a, l + d AS b, i + m AS c             | a BIGINT, b DOUBLE, c DECIMAL(13, 2)
            m / 3 AS q, i / 2 AS r                         | q DECIMAL(38, 16), r INTEGER
            i > 1 AS a, s IS NULL AS b                     | a BOOLEAN, b BOOLEAN
            1 AS a, 5000000000 AS b, 1.50 AS c, 1e0 AS d   | a INTEGER, b BIGINT, c DECIMAL(3, 2), d DOUBLE
            0.001 AS a, 'x' AS b, DATE '2026-12-24' AS c   | a DECIMAL(4, 3), b VARCHAR, c DATE
            CASE WHEN p THEN 'a' ELSE 'abc' END AS a       | a VARCHAR
            CASE WHEN p THEN i ELSE l END AS a             | a BIGINT
            CASE WHEN p THEN i ELSE m END AS a             | a DECIMAL(12, 2)
            COALESCE(m, 0) AS a, COALESCE(s, 'none') AS b  | a DECIMAL(12, 2), b VARCHAR
            CAST(i AS DOUBLE) AS a, CAST(NULL AS DATE) AS b| a DOUBLE, b DATE
            COUNT(*) AS n, COUNT(s) AS c                   | n BIGINT, c BIGINT
            SUM(i) AS a, SUM(l) AS b, SUM(m) AS c, SUM(d) AS d | a BIGINT, b DECIMAL(38, 0), c DECIMAL(38, 2), d DOUBLE
            AVG(i) AS a, AVG(l) AS b, AVG(m) AS c, AVG(d) AS d | a DECIMAL(38, 16), b DECIMAL(38, 16), c DECIMAL(38, 16), d DOUBLE
            MIN(i) AS a, MAX(l) AS b, MIN(m) AS c, MAX(d) AS d | a INTEGER, b BIGINT, c DECIMAL(12, 2), d DOUBLE
            MIN(s) AS a, MAX("day of sale") AS b           | a VARCHAR, b DATE
            """)
    void theSchemaIsThatOfTheRows(String select, String expected) {
        for (String table : List.of("t", "nothing")) {
            int jobs = Datasets.on(node).jobDiagnostics().size();
            SqlDataset result = sql.query("SELECT " + select + " FROM " + table);
            assertEquals(
                    expected,
                    result.schema().columns().stream()
                            .map(c -> c.name() + " " + c.type())
                            .collect(Collectors.joining(", ")));
            assertEquals(jobs, Datasets.on(node).jobDiagnostics().size(), "a job ran for the schema");
            // Compares the class, precision and scale of each value with the schema.
            Reference.values(result);
        }
    }

    @Test
    void groupsAndJoinsHaveTheirSchemaToo() {
        String query = "SELECT s, COUNT(*) AS n, SUM(m) AS total FROM # GROUP BY s HAVING COUNT(*) > 0";
        SqlSchema expected = SqlSchema.of(
                new SqlColumn("s", SqlType.VARCHAR),
                new SqlColumn("n", SqlType.BIGINT),
                new SqlColumn("total", SqlType.decimal(38, 2)));
        SqlDataset groups = sql.query(query.replace("#", "t"));
        assertEquals(expected, groups.schema());
        assertEquals(4, Reference.values(groups).size());
        SqlDataset none = sql.query(query.replace("#", "nothing"));
        assertEquals(expected, none.schema());
        assertEquals(List.of(), none.rows().collect());

        SqlDataset join = sql.query("SELECT b.m, a.l AS \"left\" FROM t a LEFT JOIN t b ON a.i = b.i AND b.p");
        assertEquals(
                SqlSchema.of(new SqlColumn("m", SqlType.decimal(12, 2)), new SqlColumn("left", SqlType.BIGINT)),
                join.schema());
        assertEquals(4, Reference.values(join).size());
        assertTrue(join.toString().contains("name=left"), join::toString);
    }

    /** The point of a schema: a result put in a map is a table, without declaring its columns again. */
    @Test
    void aResultCanBecomeATable() throws Exception {
        SqlDataset byTown = sql.query("SELECT s AS town, SUM(m) AS total FROM t WHERE s IS NOT NULL GROUP BY s");
        byTown.rows().keyBy(row -> row.get("town")).saveToMap("by-town");
        assertThrows(
                RuntimeException.class,
                () -> sql.query("SELECT s FROM t")
                        .rows()
                        .keyBy(row -> row.get("s"))
                        .saveToMap("no-null-key"));
        SqlDataset again = LegioSql.on(Datasets.on(node))
                .withMap("totals", byTown.schema(), "by-town")
                .query("SELECT * FROM totals WHERE total > 1");
        assertEquals(byTown.schema(), again.schema());
        assertEquals(
                List.of(Arrays.asList("", new BigDecimal("3")), Arrays.asList("Lyon", new BigDecimal("12.5"))),
                Reference.values(again));
    }

    @Test
    void aColumnWithoutNameOrTypeIsRefused() {
        assertRefused("without a name", "SELECT i AS \" \" FROM t");
        for (String select : List.of("NULL AS x", "COALESCE(NULL, NULL) AS x", "CASE WHEN p THEN NULL END AS x")) {
            assertRefused("SQL", "SELECT " + select + " FROM t");
        }
    }

    private static void assertRefused(String message, String query) {
        SqlRefusedException refused = assertThrows(SqlRefusedException.class, () -> sql.query(query), query);
        assertTrue(refused.getMessage().contains(message), refused::getMessage);
        assertFalse(refused.getMessage().contains("null:"), refused::getMessage);
    }
}
