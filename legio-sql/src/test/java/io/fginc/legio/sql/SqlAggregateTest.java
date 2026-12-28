package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Groups, aggregates and division, compared with DuckDB's where it computes the same thing. */
class SqlAggregateTest {

    private static final List<String> NUMBERS = List.of("i", "l", "d", "m", "n");
    private static final List<String> COLUMNS = List.of("p", "i", "l", "d", "m", "s", "sold");

    private static LegioNode node;
    private static Reference reference;
    private static LegioSql sql;

    @BeforeAll
    static void start() throws Exception {
        List<Row> rows = SqlReferenceTest.rows();
        reference = new Reference();
        reference.table("t", SqlReferenceTest.SCHEMA, rows);
        node = TestCluster.start("sql-" + UUID.randomUUID(), TestPorts.free(1)[0]);
        TestCluster.await("ready", node::isReady);
        sql = LegioSql.on(Datasets.on(node)).withTable("t", SqlReferenceTest.SCHEMA, new Rows(rows, 3));
    }

    @AfterAll
    static void stop() throws SQLException {
        node.close();
        reference.close();
    }

    @Test
    void everyAggregateOfEveryColumnWithoutGroups() throws SQLException {
        for (String where : List.of("", " WHERE i > 0", " WHERE i IS NULL", " WHERE d <> d")) {
            assertSame("SELECT " + aggregates() + " FROM t" + where);
        }
    }

    /** Every column is a key in turn: each has nulls, d has both zeros and NaN. */
    @Test
    void everyAggregateOfEveryColumnByEveryKey() throws SQLException {
        for (String key : COLUMNS) {
            assertSame("SELECT " + key + ", " + aggregates() + " FROM t GROUP BY " + key);
        }
        assertSame("SELECT p, q, " + aggregates() + " FROM t WHERE j <> 1 GROUP BY p, q");
        assertSame("SELECT s, sold, i, COUNT(*) FROM t GROUP BY sold, s, i");
    }

    @Test
    void expressionsInKeysArgumentsResultsAndHaving() throws SQLException {
        for (String query : List.of(
                "SELECT s FROM t GROUP BY s",
                "SELECT COUNT(*) FROM t GROUP BY s",
                "SELECT i + j, COUNT(*) FROM t GROUP BY i + j",
                "SELECT i > 0, q, MAX(l) FROM t GROUP BY i > 0, q",
                "SELECT (i + j) * 2, SUM(i * 2 + j) FROM t GROUP BY i + j",
                "SELECT COALESCE(s, 'none'), COUNT(i) FROM t GROUP BY COALESCE(s, 'none')",
                "SELECT CASE WHEN p THEN 'yes' ELSE 'other' END, COUNT(*) FROM t"
                        + " GROUP BY CASE WHEN p THEN 'yes' ELSE 'other' END",
                "SELECT SUM(CASE WHEN p THEN 1 ELSE 0 END), COUNT(CASE WHEN q THEN 1 END), COUNT(1) FROM t",
                "SELECT SUM(m * 2), SUM(m) * 2, MIN(m) + MAX(n), COALESCE(SUM(m), 0) FROM t",
                "SELECT s, COUNT(*) AS c FROM t WHERE i IS NOT NULL GROUP BY s HAVING COUNT(*) > 8",
                "SELECT s FROM t GROUP BY s HAVING SUM(i) > 10 AND s <> 'a'",
                "SELECT s FROM t GROUP BY s HAVING s IS NULL OR MAX(sold) = DATE '1582-10-04'",
                "SELECT COUNT(*) FROM t HAVING COUNT(*) > 1000",
                "SELECT COUNT(*) FROM t HAVING MIN(i) = -3",
                "SELECT id, COUNT(*), MIN(s) FROM t GROUP BY id",
                "SELECT s, id FROM t GROUP BY id, s")) {
            assertSame(query);
        }
    }

    @Test
    void averagesOfExactNumbersAreExactToTheirScale() throws SQLException {
        for (String key : List.of("s", "p", "i", "d")) {
            for (String number : List.of("i", "l", "m", "n")) {
                Map<Object, BigDecimal> expected = new HashMap<>();
                for (List<Object> row : reference.query(
                        "SELECT " + key + ", SUM(" + number + "), COUNT(" + number + ") FROM t GROUP BY " + key)) {
                    expected.put(
                            row.get(0),
                            row.get(1) == null
                                    ? null
                                    : exact(row.get(1))
                                            .divide(BigDecimal.valueOf((Long) row.get(2)), 16, RoundingMode.HALF_UP));
                }
                Map<Object, Object> actual = new HashMap<>();
                sql.query("SELECT " + key + " AS k, AVG(" + number + ") AS average FROM t GROUP BY " + key)
                        .rows()
                        .collect()
                        .forEach(row -> actual.put(row.get("k"), row.get("average")));
                assertEquals(expected, actual, number + " by " + key);
            }
        }
        assertSame("SELECT i, AVG(d), AVG(e) FROM t WHERE d < 100 GROUP BY i");
    }

    @Test
    void resultsHaveTheDocumentedTypes() {
        Row row = sql.query("SELECT COUNT(*) AS c, SUM(i) AS si, SUM(l) AS sl, SUM(d) AS sd, SUM(m) AS sm,"
                        + " AVG(i) AS ai, AVG(l) AS al, AVG(d) AS ad, AVG(m) AS am,"
                        + " AVG(CAST(i AS DECIMAL(38, 20))) AS wide, AVG(CAST(i AS DECIMAL(38, 0))) AS whole,"
                        + " MIN(i) AS mi, MAX(m) AS mm, MAX(sold) AS md FROM t WHERE i = 2 AND l = 7")
                .rows()
                .collect()
                .getFirst();
        long count = (Long) row.get("c");
        assertTrue(count > 0);
        assertEquals(count * 2, row.get("si"));
        assertEquals(BigDecimal.valueOf(count * 7), row.get("sl"));
        assertTrue(row.get("sd") == null || row.get("sd") instanceof Double);
        assertEquals(2, ((BigDecimal) row.get("sm")).scale());
        assertEquals(new BigDecimal("2.0000000000000000"), row.get("ai"));
        assertEquals(new BigDecimal("7.0000000000000000"), row.get("al"));
        assertTrue(row.get("ad") == null || row.get("ad") instanceof Double);
        assertEquals(16, ((BigDecimal) row.get("am")).scale());
        assertEquals(new BigDecimal("2.00000000000000000000"), row.get("wide"));
        assertEquals(new BigDecimal("2"), row.get("whole"));
        assertEquals(2, row.get("mi"));
    }

    /** 1, 1.0 and 1.00, both zeros, every NaN: equal, so one group each; the nulls make one too. */
    @Test
    void equalValuesOfDifferentRepresentationsMakeOneGroup() {
        List<String> columns = List.of("m", "d");
        double otherNaN = Double.longBitsToDouble(0x7ff8000000000001L);
        List<Row> rows = List.of(
                new Row(columns, Arrays.asList(new BigDecimal("1"), -0.0)),
                new Row(columns, Arrays.asList(new BigDecimal("1.0"), 0.0)),
                new Row(columns, Arrays.asList(new BigDecimal("1.00"), Double.NaN)),
                new Row(columns, Arrays.asList(1, otherNaN)),
                new Row(columns, Arrays.asList(null, null)),
                new Row(columns, Arrays.asList(null, null)));
        LegioSql own = LegioSql.on(Datasets.on(node))
                .withTable(
                        "t",
                        SqlSchema.of(new SqlColumn("m", SqlType.decimal(4, 2)), new SqlColumn("d", SqlType.DOUBLE)),
                        new Rows(rows, 4));
        assertEquals(
                List.of(List.of(new BigDecimal("1.00"), 4L), Arrays.asList(null, 2L)),
                sorted(own.query("SELECT m, COUNT(*) AS c FROM t GROUP BY m")
                        .rows()
                        .collect()));
        assertEquals(
                List.of(List.of(0.0, 2L), List.of(Double.NaN, 2L), Arrays.asList(null, 2L)),
                sorted(own.query("SELECT d, COUNT(*) AS c FROM t GROUP BY d")
                        .rows()
                        .collect()));
        assertEquals(
                List.of(List.of(0.0, 0.0)),
                sorted(own.query("SELECT MIN(d) AS a, MAX(d) AS b FROM t WHERE d < 1")
                        .rows()
                        .collect()));
    }

    @Test
    void noRowGivesOneRowWithoutGroupsAndNoneWithThem() {
        LegioSql empty = LegioSql.on(Datasets.on(node))
                .withTable("t", SqlReferenceTest.SCHEMA, new Rows(List.of(), 1))
                .withTable("nosplit", SqlReferenceTest.SCHEMA, new Rows(List.of(), 0))
                .withMap("nomap", SqlReferenceTest.SCHEMA, "nothing-" + UUID.randomUUID());
        for (String table : List.of("t", "nosplit", "nomap")) {
            List<Row> rows = empty.query("SELECT COUNT(*) AS a, COUNT(i) AS b, SUM(i) AS c, AVG(m) AS d, MIN(s) AS e,"
                            + " MAX(d) AS f, SUM(d) + 1 AS g FROM " + table)
                    .rows()
                    .collect();
            assertEquals(
                    List.of(Arrays.asList(0L, 0L, null, null, null, null, null)),
                    rows.stream().map(Row::values).toList(),
                    table);
            assertEquals(
                    List.of(),
                    empty.query("SELECT s, COUNT(*) FROM " + table + " GROUP BY s")
                            .rows()
                            .collect());
            assertEquals(
                    List.of(),
                    empty.query("SELECT COUNT(*) FROM " + table + " HAVING COUNT(*) > 0")
                            .rows()
                            .collect());
        }
    }

    @Test
    void sumsFailRatherThanWrap() {
        SqlSchema schema = SqlSchema.of(
                new SqlColumn("l", SqlType.BIGINT),
                new SqlColumn("d", SqlType.DOUBLE),
                new SqlColumn("m", SqlType.decimal(38, 0)));
        BigDecimal most = new BigDecimal("9".repeat(38));
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            // The last two bring the exact sums back within range.
            boolean back = i >= 4;
            rows.add(Row.of(
                    schema.columns().stream().map(SqlColumn::name).toList(),
                    back ? Long.MIN_VALUE : Long.MAX_VALUE,
                    back ? -Double.MAX_VALUE : Double.MAX_VALUE,
                    back ? most.negate() : most));
        }
        LegioSql all = LegioSql.on(Datasets.on(node)).withTable("t", schema, new Rows(rows, 1));
        // Beyond BIGINT, not beyond DECIMAL(38, 0).
        assertEquals(
                BigDecimal.valueOf(Long.MAX_VALUE).multiply(BigDecimal.TWO).subtract(BigDecimal.TWO),
                all.query("SELECT SUM(l) AS x FROM t")
                        .rows()
                        .collect()
                        .getFirst()
                        .get("x"));
        assertEquals(
                new BigDecimal(BigInteger.valueOf(Long.MAX_VALUE)).setScale(16),
                all.query("SELECT AVG(l) AS x FROM t WHERE l > 0")
                        .rows()
                        .collect()
                        .getFirst()
                        .get("x"));
        assertEquals(
                most,
                all.query("SELECT AVG(m) AS x FROM t WHERE m > 0")
                        .rows()
                        .collect()
                        .getFirst()
                        .get("x"));
        assertFails(all, "SELECT SUM(m) FROM t", "38 digits");
        assertFails(all, "SELECT SUM(d) FROM t", "overflow");
        assertFails(all, "SELECT AVG(d) FROM t WHERE d > 0", "overflow");
        LegioSql within =
                LegioSql.on(Datasets.on(node)).withTable("t", schema, new Rows(List.copyOf(rows.subList(2, 5)), 1));
        assertEquals(
                most,
                within.query("SELECT SUM(m) AS x FROM t")
                        .rows()
                        .collect()
                        .getFirst()
                        .get("x"));
    }

    @ParameterizedTest
    @CsvSource(textBlock = """
            7 / 2,                                             3
            -7 / 2,                                           -3
            7 / -2,                                           -3
            -7 / -2,                                           3
            1 / 2,                                             0
            7 / 2 * 2,                                         6
            CAST(7 AS BIGINT) / 2,                             3
            9223372036854775807 / 2,         4611686018427387903
            """)
    void integerDivisionTruncatesTowardsZero(String expression, long expected) {
        Object value = sql.query("SELECT " + expression + " AS x FROM t WHERE id = 0")
                .rows()
                .collect()
                .getFirst()
                .get("x");
        assertEquals(expected, ((Number) value).longValue());
        assertTrue(value instanceof Integer || value instanceof Long);
    }

    @Test
    void divisions() throws SQLException {
        // DuckDB writes the division of integers //, and gives null for one by zero.
        for (String[] pair : new String[][] {{"i", "j"}, {"l", "i"}, {"i", "l"}, {"l", "l"}, {"i * 10", "3"}}) {
            String rest = " FROM t WHERE " + pair[1] + " <> 0 OR " + pair[1] + " IS NULL";
            assertEquals(
                    reference.query("SELECT id, " + pair[0] + " // " + pair[1] + rest).stream()
                            .map(SqlAggregateTest::numbers)
                            .toList(),
                    Reference.values(sql.query("SELECT id, " + pair[0] + " / " + pair[1] + rest)).stream()
                            .map(SqlAggregateTest::numbers)
                            .toList());
        }
        assertSame("SELECT id, d / 4, e / d, i / d, m / d FROM t WHERE d <> 0");
        assertSame("SELECT id, CASE WHEN j <> 0 THEN CAST(i AS DOUBLE) / j END FROM t");
        assertEquals(
                reference.query("SELECT i // 2 AS k, COUNT(*) FROM t GROUP BY k").stream()
                        .map(SqlAggregateTest::numbers)
                        .toList(),
                Reference.values(sql.query("SELECT i / 2, COUNT(*) FROM t GROUP BY i / 2")).stream()
                        .map(SqlAggregateTest::numbers)
                        .toList());
        for (String byZero : List.of("i / (j - j)", "l / 0", "d / 0", "d / (e - e)", "1 / 0", "i / -0e0")) {
            assertFails(sql, "SELECT " + byZero + " AS x FROM t WHERE e = 2 AND i = i AND j = j AND l = l", "by zero");
        }
        assertFails(sql, "SELECT (-9223372036854775807 - 1) / (i - i - 1) FROM t", "overflow");
    }

    /** The results of PostgreSQL 18, at the scale of ours: never fewer than 16 digits after the point. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            7 / 2.0 |                                                    3.5000000000000000
            7.00 / 2 |                                                   3.5000000000000000
            1 / 3.0 |                                                    0.3333333333333333
            2 / 3.0 |                                                    0.6666666666666667
            -2 / 3.0 |                                                  -0.6666666666666667
            0 / 3.0 |                                                    0.0000000000000000
            CAST(1 AS BIGINT) / 0.5 |                                    2.0000000000000000
            0.00000000000000000001 / 1 |                             0.00000000000000000001
            CAST(1 AS DECIMAL(38, 20)) / 8 |                         0.12500000000000000000
            CAST(1 AS DECIMAL(38, 20)) / CAST(3 AS DECIMAL(38, 20)) |    0.3333333333333333
            0.00000000000000000000000000000000000001 / 1 | 0.00000000000000000000000000000000000001
            1 / 30000000000.0 |                                          0.0000000000333333
            0.5 / 10000000000000000 |                                    0.0000000000000001
            0.4 / 10000000000000000 |                                    0.0000000000000000
            1 / 4.0 * 100 |                                            25.0000000000000000
            """)
    void divisionOfDecimalsRoundsLikePostgreSql(String expression, BigDecimal expected) {
        assertEquals(
                expected,
                sql.query("SELECT " + expression + " AS x FROM t WHERE id = 0")
                        .rows()
                        .collect()
                        .getFirst()
                        .get("x"));
    }

    @Test
    void divisionsOfDecimals() throws SQLException {
        for (String[] pair : new String[][] {
            {"m", "n"},
            {"n", "m"},
            {"m", "i"},
            {"i", "n"},
            {"l", "m"},
            {"m", "l"},
            {"SUM(l)", "COUNT(*)"},
            {"SUM(m)", "COUNT(m)"},
            {"SUM(n)", "SUM(i)"}
        }) {
            // DuckDB divides them as doubles.
            boolean groups = pair[0].startsWith("SUM");
            String division = pair[0] + " / " + pair[1];
            String query = groups
                    ? "SELECT s, " + division + " FROM t GROUP BY s HAVING " + pair[1] + " <> 0"
                    : "SELECT id, " + division + " FROM t WHERE " + pair[1] + " <> 0 OR " + pair[1] + " IS NULL";
            Map<Object, Object> expected = new HashMap<>();
            reference.query(query).forEach(row -> expected.put(row.get(0), row.get(1)));
            List<Row> actual = sql.query(query).rows().collect();
            assertEquals(expected.size(), actual.size(), division);
            for (Row row : actual) {
                Double e = (Double) expected.get(row.get(0));
                BigDecimal a = (BigDecimal) row.get(1);
                assertTrue(
                        e == null ? a == null : Math.abs(e - a.doubleValue()) <= 1e-15 + 1e-12 * Math.abs(e),
                        division + ": " + e + ", " + a);
            }
        }
        for (String byZero :
                List.of("1 / 0.0", "m / 0", "m / (n - n)", "SUM(m) / 0.0", "SUM(l) / (COUNT(*) - COUNT(*))")) {
            String nothing = byZero.startsWith("SUM") ? "" : " WHERE m > 0 AND n > 0";
            assertFails(sql, "SELECT " + byZero + " FROM t" + nothing, "by zero");
        }
        // 23 digits before the point, 16 after.
        assertFails(sql, "SELECT 10000000000000000000000.0 / 1 FROM t", "38 digits");
        assertEquals(
                List.of(new BigDecimal("1000000000000000000000.0000000000000000")),
                sql.query("SELECT 1000000000000000000000.0 / 1 FROM t WHERE id = 0")
                        .rows()
                        .collect()
                        .getFirst()
                        .values());
    }

    @Test
    void groupsByPositionAndAlias() throws SQLException {
        for (String[] pair : new String[][] {
            {"SELECT s, COUNT(*) FROM t GROUP BY 1", "s"},
            {"SELECT COUNT(*), s, i FROM t GROUP BY 3, 2", "s, i"},
            {"SELECT s AS k, COUNT(*) FROM t GROUP BY k", "s"},
            {"SELECT s AS k, COUNT(*) FROM t GROUP BY K", "s"},
            {"SELECT i + j AS k, COUNT(*) FROM t GROUP BY k HAVING COUNT(*) > 2", "i + j"},
            {"SELECT i + j AS k, COUNT(*) FROM t GROUP BY 1 HAVING i + j > 2", "i + j"},
            {"SELECT (i + j) * 2, i + j AS k FROM t GROUP BY k", "i + j"},
            {"SELECT i IN (1, 2) AS k, COUNT(*) FROM t GROUP BY k", "i IN (1, 2)"},
            {"SELECT x.i AS k, COUNT(*) FROM t AS x GROUP BY k, 1", "i"},
            {"SELECT i AS k, i AS K2, COUNT(*) FROM t GROUP BY k, k2", "i"},
            {"SELECT 1 AS k, COUNT(*) FROM t GROUP BY k", "1 + 0"},
            {"SELECT 'x' AS k, COUNT(*) FROM t GROUP BY 1", "s = s OR TRUE"},
            // A column of the table before an alias.
            {"SELECT i AS s, COUNT(*) FROM t GROUP BY s, i", "s, i"},
            {"SELECT MAX(i) AS s, COUNT(*) FROM t GROUP BY s", "s"},
        }) {
            String query = pair[0];
            String keys = query.substring(
                    query.indexOf("GROUP BY"), query.contains("HAVING") ? query.indexOf("HAVING") : query.length());
            assertSame(query, query.replace(keys, "GROUP BY " + pair[1] + " "));
        }
    }

    private static void assertFails(LegioSql sql, String query, String why) {
        Exception e = assertThrows(
                RuntimeException.class, () -> sql.query(query).rows().collect(), query);
        StringBuilder messages = new StringBuilder();
        for (Throwable t = e; t != null; t = t.getCause()) {
            messages.append(t).append('\n');
        }
        assertTrue(messages.toString().contains(why), messages::toString);
    }

    /** The averages are of doubles only: DuckDB gives a double for every one. */
    private static String aggregates() {
        List<String> aggregates = new ArrayList<>(List.of("COUNT(*)", "AVG(d)", "AVG(e)"));
        for (String column : COLUMNS) {
            aggregates.add("COUNT(" + column + ")");
            aggregates.add("MIN(" + column + ")");
            aggregates.add("MAX(" + column + ")");
        }
        for (String number : NUMBERS) {
            aggregates.add("SUM(" + number + ")");
        }
        return String.join(", ", aggregates);
    }

    /** The same rows, exact numbers equal whatever their class, doubles to their last digits: sums depend on order. */
    private static void assertSame(String query) throws SQLException {
        assertSame(query, query);
    }

    private static void assertSame(String query, String referenceQuery) throws SQLException {
        List<List<Object>> expected = rows(reference.query(referenceQuery));
        List<List<Object>> actual = rows(Reference.values(sql.query(query)));
        assertEquals(expected.size(), actual.size(), query);
        for (int r = 0; r < expected.size(); r++) {
            for (int c = 0; c < expected.get(r).size(); c++) {
                Object e = expected.get(r).get(c);
                Object a = actual.get(r).get(c);
                boolean close = e instanceof Double x
                        && a instanceof Double y
                        && (x.equals(y) || Math.abs(x - y) <= 1e-12 * Math.abs(x));
                assertTrue(
                        close || java.util.Objects.equals(e, a), query + "\n" + expected.get(r) + "\n" + actual.get(r));
            }
        }
    }

    private static List<List<Object>> rows(List<List<Object>> rows) {
        return rows.stream()
                .map(SqlAggregateTest::numbers)
                .sorted(java.util.Comparator.comparing(row -> row.stream()
                        .filter(v -> !(v instanceof Double d) || d == Math.rint(d))
                        .toList()
                        .toString()))
                .toList();
    }

    private static List<Object> numbers(List<Object> row) {
        return row.stream()
                .map(v -> v instanceof Number && !(v instanceof Double) ? exact(v).stripTrailingZeros() : v)
                .collect(java.util.stream.Collectors.toList());
    }

    private static BigDecimal exact(Object number) {
        return new BigDecimal(number.toString());
    }

    private static List<List<Object>> sorted(List<Row> rows) {
        return rows.stream()
                .map(Row::values)
                .sorted(java.util.Comparator.comparing(String::valueOf))
                .toList();
    }
}
