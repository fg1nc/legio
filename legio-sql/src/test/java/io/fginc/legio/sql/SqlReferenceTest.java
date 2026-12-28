package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Every answer is compared with DuckDB's on the same rows. */
class SqlReferenceTest {

    private static final List<String> COMPARISONS = List.of("=", "<>", "<", "<=", ">", ">=");
    private static final List<String> NUMBERS = List.of("i", "j", "l", "d", "e", "m", "n");

    static final SqlSchema SCHEMA = SqlSchema.of(
            new SqlColumn("id", SqlType.INTEGER),
            new SqlColumn("p", SqlType.BOOLEAN),
            new SqlColumn("q", SqlType.BOOLEAN),
            new SqlColumn("i", SqlType.INTEGER),
            new SqlColumn("j", SqlType.INTEGER),
            new SqlColumn("l", SqlType.BIGINT),
            new SqlColumn("d", SqlType.DOUBLE),
            new SqlColumn("e", SqlType.DOUBLE),
            new SqlColumn("m", SqlType.decimal(10, 2)),
            new SqlColumn("n", SqlType.decimal(18, 4)),
            new SqlColumn("s", SqlType.VARCHAR),
            new SqlColumn("t", SqlType.VARCHAR),
            new SqlColumn("sold", SqlType.DATE),
            new SqlColumn("paid", SqlType.DATE));

    private static final List<List<Object>> POOLS = List.of(
            pool(true, false),
            pool(true, false),
            pool(-3, 0, 1, 2, 7),
            pool(-3, 0, 1, 2, 7),
            pool(-3L, 0L, 2L, 7L, 9_007_199_254_740_993L),
            pool(-2.5, -0.0, 0.0, 0.1, 2.0, 2.5, Double.NaN, Double.POSITIVE_INFINITY),
            pool(-2.5, -0.0, 0.0, 0.1, 2.0, 2.5, Double.NaN, Double.NEGATIVE_INFINITY),
            pool(new BigDecimal("-2.50"), new BigDecimal("0.00"), new BigDecimal("0.10"), new BigDecimal("2.00")),
            pool(
                    new BigDecimal("-2.5000"),
                    new BigDecimal("0.1000"),
                    new BigDecimal("2.0000"),
                    new BigDecimal("2.0001")),
            pool("", "a", "A", "a ", "b", "é", "日本", "\uFFFD", "\uD83D\uDE00"),
            pool("", "a", "A", "a ", "b", "é", "日本", "\uFFFD", "\uD83D\uDE00"),
            pool(LocalDate.of(1582, 10, 4), LocalDate.of(1969, 12, 31), LocalDate.of(2026, 2, 28)),
            pool(LocalDate.of(1582, 10, 4), LocalDate.of(1969, 12, 31), LocalDate.of(2026, 2, 28)));

    private static LegioNode node;
    private static Reference reference;
    private static LegioSql sql;

    @BeforeAll
    static void start() throws Exception {
        List<Row> rows = rows();
        reference = new Reference();
        reference.table("t", SCHEMA, rows);
        node = TestCluster.start("sql-" + UUID.randomUUID(), TestPorts.free(1)[0]);
        TestCluster.await("ready", node::isReady);
        sql = LegioSql.on(Datasets.on(node)).withTable("t", SCHEMA, new Rows(rows, 3));
    }

    @AfterAll
    static void stop() throws SQLException {
        node.close();
        reference.close();
    }

    @Test
    void everyComparisonOfEveryPairOfNumbersNullsIncluded() throws SQLException {
        List<String> expressions = new ArrayList<>();
        for (String left : NUMBERS) {
            for (String right : NUMBERS) {
                for (String op : COMPARISONS) {
                    expressions.add(left + " " + op + " " + right);
                }
            }
        }
        assertEquals(294, expressions.size());
        assertSame(expressions);
    }

    @Test
    void everyComparisonOfNumbersWithLiterals() throws SQLException {
        List<String> expressions = new ArrayList<>();
        for (String column : NUMBERS) {
            for (String literal : List.of("0", "2", "-3", "0.1", "2.5", "-2.5", "2.0001", "0e0", "1e-1", "NULL")) {
                for (String op : COMPARISONS) {
                    expressions.add(column + " " + op + " " + literal);
                    expressions.add(literal + " " + op + " " + column);
                }
            }
        }
        assertSame(expressions);
        assertSameRows(expressions.stream()
                .filter(e -> e.contains("2.5") || e.contains(" 0"))
                .toList());
    }

    @Test
    void everyComparisonOfTextsDatesAndBooleans() throws SQLException {
        List<String> expressions = new ArrayList<>();
        for (String op : COMPARISONS) {
            for (String pair : List.of(
                    "s # t",
                    "s # 'a'",
                    "'a ' # s",
                    "s # ''",
                    "s # '日本'",
                    "s # '\uD83D\uDE00'",
                    "s # NULL",
                    "sold # paid",
                    "sold # DATE '1969-12-31'",
                    "DATE '1582-10-04' # sold",
                    "p # q",
                    "p # TRUE")) {
                expressions.add(pair.replace("#", op));
            }
        }
        assertSame(expressions);
        assertSameRows(expressions);
    }

    /** The rows hold the nine pairs of true, false and unknown. */
    @Test
    void theTruthTablesOfEveryBooleanOperator() throws SQLException {
        List<String> expressions = new ArrayList<>();
        for (String pair : List.of(
                "p AND q",
                "p OR q",
                "NOT p",
                "NOT (p AND q)",
                "NOT (p OR q)",
                "p = q",
                "p <> q",
                "p AND CAST(NULL AS BOOLEAN)",
                "p OR CAST(NULL AS BOOLEAN)",
                "NOT p AND q OR p",
                "p IS DISTINCT FROM q",
                "p IS NOT DISTINCT FROM q")) {
            expressions.add(pair);
            for (String is : List.of("NULL", "TRUE", "FALSE", "UNKNOWN")) {
                expressions.add("(" + pair + ") IS " + is);
                expressions.add("(" + pair + ") IS NOT " + is);
            }
        }
        assertEquals(9, reference.query("SELECT DISTINCT p, q FROM t").size());
        assertSame(expressions);
        assertSameRows(expressions);
    }

    @Test
    void nullsInListsRangesAndDistinctness() throws SQLException {
        List<String> expressions = new ArrayList<>();
        for (String not : List.of("", "NOT ")) {
            for (String column : NUMBERS) {
                expressions.add(column + " " + not + "IN (2)");
                expressions.add(column + " " + not + "IN (1, 2.5, 7)");
                expressions.add(column + " " + not + "IN (2, NULL)");
                expressions.add(column + " " + not + "IN (i, j)");
                expressions.add(column + " " + not + "BETWEEN 0 AND 2.5");
                expressions.add(column + " " + not + "BETWEEN i AND NULL");
                expressions.add(column + " " + not + "BETWEEN j AND i");
                expressions.add(column + " IS " + not + "NULL");
                expressions.add(column + " IS " + not + "DISTINCT FROM i");
                expressions.add(column + " IS " + not + "DISTINCT FROM NULL");
            }
            expressions.add("s " + not + "IN ('a', 'é', '')");
            expressions.add("s " + not + "IN ('a', NULL)");
            expressions.add("s " + not + "BETWEEN 'a' AND 'b'");
            expressions.add("sold " + not + "IN (DATE '2026-02-28', paid)");
            expressions.add("s IS " + not + "DISTINCT FROM t");
        }
        assertSame(expressions);
        assertSameRows(expressions);
    }

    @Test
    void arithmeticAndConditionalExpressions() throws SQLException {
        List<String> small = List.of("i", "j", "m", "n", "2", "0.25");
        List<String> expressions = new ArrayList<>();
        for (String op : List.of("+", "-", "*")) {
            for (String left : small) {
                for (String right : small) {
                    expressions.add(left + " " + op + " " + right);
                }
                expressions.add(left + " " + op + " d");
                expressions.add("d " + op + " " + left);
            }
            expressions.add("l " + op + " i");
            expressions.add("d " + op + " e");
        }
        expressions.addAll(List.of(
                "-i",
                "-l",
                "-d",
                "-m",
                "+i",
                "i + j * 2 - 1",
                "(i + j) * 2",
                "CASE WHEN p THEN i WHEN q THEN j END",
                "CASE WHEN p THEN i ELSE m END",
                "CASE WHEN p THEN i ELSE d END",
                "CASE WHEN p THEN 'a' ELSE 'abc' END",
                "CASE i WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE s END",
                "CASE WHEN i > 0 THEN 1 ELSE NULL END",
                "COALESCE(i, j, 0)",
                "COALESCE(s, t, 'none')",
                "COALESCE(i, m)",
                "NULLIF(i, j)",
                "NULLIF(s, 'a')",
                "CAST(i AS BIGINT)",
                "CAST(i AS DOUBLE)",
                "CAST(l AS DOUBLE)",
                "CAST(m AS DOUBLE)",
                "CAST(m AS DECIMAL(20, 6))",
                "CAST(NULL AS INTEGER)"));
        assertSame(expressions);
    }

    @Test
    void randomConditions() throws SQLException {
        long seed = 20_261_224;
        Random random = new Random(seed);
        List<String> conditions = new ArrayList<>();
        for (int n = 0; n < 300; n++) {
            conditions.add(condition(random, 4));
        }
        assertSame(conditions);
        assertSameRows(conditions.subList(0, 60));
    }

    private static String condition(Random random, int depth) {
        if (depth == 0 || random.nextInt(5) == 0) {
            return switch (random.nextInt(8)) {
                case 0 -> pick(random, List.of("p", "q", "TRUE", "FALSE"));
                case 1 -> pick(random, List.of("s", "t")) + " " + pick(random, COMPARISONS) + " 'a'";
                case 2 -> pick(random, NUMBERS) + " IS NULL";
                case 3 -> pick(random, NUMBERS) + " IN (0, 2, 2.5)";
                case 4 -> pick(random, NUMBERS) + " NOT IN (2, i)";
                case 5 -> "i * 2 " + pick(random, COMPARISONS) + " " + pick(random, NUMBERS);
                default -> pick(random, NUMBERS) + " " + pick(random, COMPARISONS) + " " + pick(random, NUMBERS);
            };
        }
        String left = condition(random, depth - 1);
        return switch (random.nextInt(6)) {
            case 0 -> "NOT (" + left + ")";
            case 1 -> "(" + left + ") IS NOT TRUE";
            case 2, 3 -> "(" + left + ") AND (" + condition(random, depth - 1) + ")";
            default -> "(" + left + ") OR (" + condition(random, depth - 1) + ")";
        };
    }

    @Test
    void starAliasesQuotesCaseAndConstantConditions() throws SQLException {
        for (String query : List.of(
                "SELECT * FROM t",
                "SELECT T.ID, x.I AS \"Two words\" FROM t AS x".replace("T.ID", "x.ID"),
                "SELECT t.* FROM t WHERE TRUE",
                "SELECT id FROM t WHERE FALSE",
                "SELECT 1 AS single, CAST(NULL AS DATE) AS nothing, 'it''s' AS quoted FROM t",
                "select ID from T where I != 2")) {
            assertEquals(reference.query(query), Reference.values(sql.query(query)), query);
        }
        Row row = sql.query("SELECT i AS \"Two words\", id, i + 1 FROM t WHERE id = 0")
                .rows()
                .collect()
                .getFirst();
        assertEquals(List.of("Two words", "id", "EXPR$2"), row.columns());
    }

    @Test
    void integersThatOverflowFailTheJobInsteadOfWrapping() {
        for (String overflow : List.of("(i + 2147483640) * 2", "l * 9223372036854775807", "i * 2147483647 * 2")) {
            Exception e = assertThrows(
                    RuntimeException.class,
                    () -> sql.query("SELECT " + overflow + " AS x FROM t WHERE i = 7 AND l = 7")
                            .rows()
                            .collect(),
                    overflow);
            assertTrue(
                    e.getMessage().contains("overflow")
                            || String.valueOf(e.getCause()).contains("overflow"),
                    e::toString);
        }
    }

    /** The value of each expression on each row, many at a time. */
    private static void assertSame(List<String> expressions) throws SQLException {
        int batch = 60;
        for (int from = 0; from < expressions.size(); from += batch) {
            StringBuilder select = new StringBuilder("SELECT id");
            for (int i = from; i < Math.min(from + batch, expressions.size()); i++) {
                select.append(", ").append(expressions.get(i)).append(" AS x").append(i);
            }
            String query = select + " FROM t";
            List<List<Object>> expected = reference.query(query);
            List<List<Object>> actual = Reference.values(sql.query(query));
            assertEquals(expected.size(), actual.size());
            for (int r = 0; r < expected.size(); r++) {
                for (int c = 1; c < expected.get(r).size(); c++) {
                    String at = expressions.get(from + c - 1) + " on row "
                            + expected.get(r).getFirst();
                    assertEquals(expected.get(r).get(c), actual.get(r).get(c), at);
                }
            }
        }
    }

    /** The rows each condition keeps. */
    private static void assertSameRows(List<String> conditions) throws SQLException {
        for (String condition : conditions) {
            String query = "SELECT id FROM t WHERE " + condition;
            assertEquals(reference.query(query), Reference.values(sql.query(query)), query);
        }
    }

    /** The nine pairs of booleans, then random picks, a quarter of them null. */
    static List<Row> rows() {
        Random random = new Random(7);
        List<String> columns = SCHEMA.columns().stream().map(SqlColumn::name).toList();
        List<Row> rows = new ArrayList<>();
        for (int id = 0; id < 120; id++) {
            List<Object> values = new ArrayList<>();
            values.add(id);
            for (List<Object> pool : POOLS) {
                values.add(random.nextInt(4) == 0 ? null : pick(random, pool));
            }
            if (id < 9) {
                Boolean[] three = {true, false, null};
                values.set(1, three[id / 3]);
                values.set(2, three[id % 3]);
            }
            if (id == 9) {
                values.set(3, 7);
                values.set(5, 7L);
            }
            rows.add(new Row(columns, values));
        }
        return rows;
    }

    private static List<Object> pool(Object... values) {
        return List.of(values);
    }

    private static <T> T pick(Random random, List<T> values) {
        return values.get(random.nextInt(values.size()));
    }
}
