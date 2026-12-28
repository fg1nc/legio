package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.parquet.ParquetSource;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Joins, compared with DuckDB's on the same rows: nulls, duplicate keys and keys without a match on both sides. */
class SqlJoinTest {

    private static final List<String> KINDS = List.of("JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN");

    private static final SqlSchema A = SqlSchema.of(
            new SqlColumn("id", SqlType.INTEGER),
            new SqlColumn("i", SqlType.INTEGER),
            new SqlColumn("m", SqlType.decimal(10, 2)),
            new SqlColumn("d", SqlType.DOUBLE),
            new SqlColumn("s", SqlType.VARCHAR),
            new SqlColumn("p", SqlType.BOOLEAN),
            new SqlColumn("sold", SqlType.DATE),
            new SqlColumn("v", SqlType.INTEGER));

    private static final SqlSchema B = SqlSchema.of(
            new SqlColumn("id", SqlType.BIGINT),
            new SqlColumn("j", SqlType.BIGINT),
            new SqlColumn("n", SqlType.decimal(18, 4)),
            new SqlColumn("e", SqlType.DOUBLE),
            new SqlColumn("t", SqlType.VARCHAR),
            new SqlColumn("q", SqlType.BOOLEAN),
            new SqlColumn("paid", SqlType.DATE),
            new SqlColumn("w", SqlType.INTEGER));

    private static LegioNode node;
    private static Reference reference;
    private static LegioSql sql;

    @TempDir
    static Path dir;

    @BeforeAll
    static void start() throws Exception {
        Random random = new Random(7);
        List<Row> a = rows(random, 60, A, id -> id, 1, 2);
        List<Row> b = rows(random, 45, B, id -> (long) id * 2, 1L, 4);
        reference = new Reference();
        node = TestCluster.start("sql-join-" + UUID.randomUUID(), TestPorts.free(1)[0]);
        TestCluster.await("ready", node::isReady);
        for (int i = 0; i < b.size(); i++) {
            node.<String, Row>memberMap("b").put("b" + i, b.get(i));
        }
        reference.table("a", A, a);
        reference.table("b", B, b);
        reference.table("nothing", B, List.of());
        reference.execute("COPY b TO '" + dir.resolve("b.parquet") + "' (FORMAT parquet)");
        sql = LegioSql.on(Datasets.on(node))
                .withTable("a", A, new Rows(a, 3))
                .withMap("b", B, "b")
                .withTable("nothing", B, new Rows(List.of(), 0))
                .withTable("files", B, ParquetSource.of(dir.resolve("b.parquet").toString()));
    }

    @AfterAll
    static void stop() throws SQLException {
        node.close();
        reference.close();
    }

    /** Few values, so that keys repeat, are missing on one side, are null, or equal in another type. */
    private static List<Row> rows(
            Random random,
            int count,
            SqlSchema schema,
            java.util.function.IntFunction<Object> id,
            Number one,
            int scale) {
        List<Row> rows = new ArrayList<>();
        boolean second = one instanceof Long;
        for (int i = 0; i < count; i++) {
            int n = random.nextInt(12);
            rows.add(new Row(
                    schema.columns().stream().map(SqlColumn::name).toList(),
                    Arrays.asList(
                            id.apply(i),
                            random.nextInt(6) == 0 ? null : second ? (Object) (long) (n + 3) : (Object) n,
                            decimal(random, scale, "0", "1", "2.5", second ? "-7.0001" : "9.99", "3"),
                            pick(random, 0.0, -0.0, 1.0, 2.5, Double.NaN, second ? -1.5 : 0.1),
                            pick(random, "", "a", "A", "é", "日本", second ? "x" : "y"),
                            pick(random, true, false),
                            pick(random, LocalDate.of(1969, 12, 31), LocalDate.of(2026, second ? 1 : 2, 28)),
                            pick(random, 0, 1, 2, 3))));
        }
        return rows;
    }

    private static Object decimal(Random random, int scale, String... decimals) {
        Object value = pick(random, (Object[]) decimals);
        return value == null ? null : new BigDecimal((String) value).setScale(scale);
    }

    private static Object pick(Random random, Object... values) {
        int i = random.nextInt(values.length + 1);
        return i == values.length ? null : values[i];
    }

    @Test
    void everyKindOnEveryTypeOfKey() throws SQLException {
        for (String kind : KINDS) {
            for (String on : List.of(
                    "a.id = b.id",
                    "a.i = b.j",
                    "b.j = a.i",
                    "a.m = b.n",
                    "a.i = b.n",
                    "a.m = b.j",
                    "a.d = b.e",
                    "a.i = b.e",
                    "a.m = b.e",
                    "a.s = b.t",
                    "a.p = b.q",
                    "a.sold = b.paid",
                    "a.i = b.j AND a.s = b.t",
                    "a.m = b.n AND a.d = b.e AND a.p = b.q",
                    "a.i + 1 = b.j",
                    "a.i * 2 = b.j - a.i AND a.p = b.q",
                    "COALESCE(a.i, -1) = COALESCE(b.j, -1)")) {
                assertSame("SELECT a.id AS x, b.id AS y, a.m, b.n, a.s, b.t, a.sold FROM a " + kind + " b ON " + on);
            }
        }
    }

    /** What the ON says decides which rows match; what the WHERE says, which are kept. */
    @Test
    void everyKindWithMoreConditions() throws SQLException {
        for (String kind : KINDS) {
            for (String on : List.of(
                    "",
                    " AND a.v > 1",
                    " AND b.w > 1",
                    " AND a.v > 1 AND b.w > 1",
                    " AND a.v < b.w",
                    " AND a.v <> b.w AND a.p",
                    " AND (a.v = 1 OR b.w = 2)",
                    " AND a.v IS NOT DISTINCT FROM b.w",
                    " AND a.v + b.w > 2 AND b.q",
                    " AND a.v * 2 > 2",
                    " AND 1 = 0",
                    " AND TRUE")) {
                for (String where : List.of(
                        "",
                        " WHERE a.p",
                        " WHERE b.q",
                        " WHERE b.id IS NULL",
                        " WHERE a.id IS NULL",
                        " WHERE a.v = 1 AND b.w IS NOT NULL",
                        " WHERE COALESCE(b.w, 2) = 2",
                        " WHERE NOT (b.w < 2 OR a.v IS NULL)",
                        " WHERE (b.w > 1) IS NOT TRUE",
                        " WHERE a.v IS DISTINCT FROM b.w",
                        " WHERE a.v * 2 > 2 OR b.w IS NULL",
                        " WHERE 1 = 0")) {
                    assertSame("SELECT a.id AS x, b.id AS y FROM a " + kind + " b ON a.i = b.j" + on + where);
                }
            }
        }
    }

    @Test
    void emptySides() throws SQLException {
        for (String kind : KINDS) {
            for (String more : List.of("", " AND a.v < x.w", " WHERE a.v = 1", " WHERE x.w = 1")) {
                assertSame("SELECT a.id AS y, x.id AS z FROM a " + kind + " nothing x ON a.i = x.j" + more);
                assertSame("SELECT a.id AS y, x.id AS z FROM nothing x " + kind + " a ON a.i = x.j" + more);
            }
            assertSame("SELECT x.id AS y, z.id AS z FROM nothing x " + kind + " nothing z ON z.j = x.j");
            assertSame("SELECT COUNT(*), COUNT(x.id) FROM a " + kind + " nothing x ON a.i = x.j");
        }
    }

    @Test
    void selfJoinsThreeTablesAndGroups() throws SQLException {
        for (String query : List.of(
                "SELECT x.id AS a, y.id AS b FROM a x JOIN a y ON x.i = y.i AND x.id < y.id",
                "SELECT x.id AS a, y.id AS b FROM a x LEFT JOIN a y ON x.i = y.v AND x.id <> y.id",
                "SELECT a.*, b.j, n FROM a LEFT JOIN b ON a.i = b.j AND w = 1 WHERE m > 0",
                "SELECT x.s, COUNT(*), SUM(y.m) FROM a x JOIN a y ON x.v = y.v GROUP BY x.s",
                "SELECT a.s, COUNT(*), COUNT(b.id), SUM(b.w), MIN(b.paid) FROM a LEFT JOIN b ON a.i = b.j"
                        + " GROUP BY a.s HAVING COUNT(b.id) > 1",
                "SELECT COUNT(*), SUM(a.m), SUM(b.n) FROM a FULL JOIN b ON a.i = b.j",
                "SELECT COALESCE(a.i, b.j), COUNT(*) FROM a FULL JOIN b ON a.i = b.j GROUP BY COALESCE(a.i, b.j)",
                "SELECT a.id AS x, b.id AS y, c.id AS z FROM a JOIN b ON a.i = b.j JOIN a c ON c.i = a.i AND c.v = b.w",
                "SELECT a.id AS x, b.id AS y, c.id AS z FROM a LEFT JOIN b ON a.i = b.j AND b.q"
                        + " LEFT JOIN a c ON c.v = b.w AND c.p WHERE a.v = 1",
                "SELECT a.id AS x, b.id AS y, c.id AS z FROM a RIGHT JOIN b ON a.i = b.j FULL JOIN a c ON c.i = b.w"
                        + " AND c.id > a.id WHERE c.v = 1 OR c.v IS NULL",
                "SELECT a.id AS x, b.id AS y, c.id AS z FROM a LEFT JOIN (b JOIN a c ON b.w = c.v) ON a.i = b.j")) {
            assertSame(query);
        }
        assertEquals(
                reference.query("SELECT a.s, COUNT(*) FROM a JOIN b ON a.i = b.j GROUP BY a.s"),
                Reference.values(
                        sql.query("SELECT a.s AS town, COUNT(*) AS c FROM a JOIN b ON a.i = b.j GROUP BY town")));
    }

    @Test
    void mapsWithParquetFiles() throws SQLException {
        for (String kind : KINDS) {
            String query = "SELECT a.id AS x, b.id AS y, f.n FROM a " + kind + " b ON a.i = b.j JOIN files f"
                    + " ON f.id = b.id AND f.n > 0 WHERE f.paid < DATE '2026-01-01'";
            assertEquals(
                    reference.query(query.replace("files", "'" + dir.resolve("b.parquet") + "'")),
                    Reference.values(sql.query(query)),
                    query);
        }
    }

    @Test
    void sourcesGetTheConditionsThatChangeNoRowOfTheJoin() {
        String from = "SELECT a.id FROM a # files f ON a.i = f.j";
        assertPushed(true, from.replace("#", "JOIN") + " WHERE f.w > 1");
        assertPushed(true, from.replace("#", "JOIN") + " AND f.w > 1");
        assertPushed(true, from.replace("#", "RIGHT JOIN") + " WHERE f.w > 1");
        assertPushed(true, from.replace("#", "LEFT JOIN") + " AND f.w > 1");
        // Without a row of the file, those of the other table come with nulls, which the WHERE drops too.
        assertPushed(true, from.replace("#", "LEFT JOIN") + " WHERE f.w > 1");
        assertPushed(false, from.replace("#", "LEFT JOIN") + " WHERE f.w > 1 OR f.w IS NULL");
        assertPushed(false, from.replace("#", "RIGHT JOIN") + " AND f.w > 1");
        assertPushed(false, from.replace("#", "FULL JOIN") + " AND f.w > 1");
        assertPushed(true, from.replace("#", "FULL JOIN") + " WHERE f.w > 1");
        assertPushed(false, from.replace("#", "FULL JOIN") + " WHERE f.w > 1 OR f.w IS NULL");
        assertPushed(false, from.replace("#", "LEFT JOIN") + " WHERE f.w > 1 OR a.v = 1");
    }

    private static void assertPushed(boolean pushed, String query) {
        String plan = sql.query(query).rows().explain();
        assertEquals(pushed, plan.contains("w > 1"), query + "\n" + plan);
    }

    /** A condition that fails is computed for the rows that match only, as they are written. */
    @Test
    void conditionsThatFailAreTestedOnMatchingRowsOnly() throws SQLException {
        for (String kind : KINDS) {
            for (String more : List.of(
                    " AND a.v <> 0 AND 6 / a.v > 1",
                    " AND a.v <> 0 AND 6 / a.v > b.w",
                    " AND b.w <> 0 AND 6 / b.w > 1",
                    " AND b.w > 0 WHERE CASE WHEN a.v > 0 THEN 6 / a.v END > 1")) {
                String query = "SELECT a.id AS x, b.id AS y FROM a " + kind + " b ON a.i = b.j" + more;
                // DuckDB divides before it tests the rest.
                assertEquals(
                        reference.query(query.replaceAll("6 / (\\w\\.\\w)", "6 // NULLIF($1, 0)")),
                        Reference.values(sql.query(query)),
                        query);
            }
        }
        Exception e = assertThrows(
                RuntimeException.class,
                () -> sql.query("SELECT a.id FROM a JOIN b ON a.i = b.j AND 6 / a.v > 1")
                        .rows()
                        .collect());
        StringBuilder messages = new StringBuilder();
        for (Throwable t = e; t != null; t = t.getCause()) {
            messages.append(t).append('\n');
        }
        assertTrue(messages.toString().contains("by zero"), messages::toString);
    }

    private static void assertSame(String query) throws SQLException {
        List<List<Object>> expected = reference.query(query);
        List<List<Object>> actual;
        try {
            actual = Reference.values(sql.query(query));
        } catch (RuntimeException e) {
            throw new AssertionError(query, e);
        }
        assertEquals(
                expected.stream().map(SqlJoinTest::numbers).toList(),
                actual.stream().map(SqlJoinTest::numbers).toList(),
                query);
    }

    private static List<Object> numbers(List<Object> row) {
        return Arrays.asList(row.stream()
                .map(v -> v instanceof Number && !(v instanceof Double) ? new BigDecimal(v.toString()) : v)
                .toArray());
    }
}
