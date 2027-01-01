package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** What a query leaves unread in a map, and that it gives the same rows as when it reads everything. */
class SqlMapReadTest {

    /**
     * A type of key, and values of it that are close to each other or equal in SQL.
     *
     * @param literals what conditions compare the key to, of other types and out of range included
     */
    private record Keys(SqlType type, List<Object> values, List<String> literals) {
        String name() {
            return "t_" + type.kind().name();
        }
    }

    private static final List<Keys> KEYS = List.of(
            new Keys(
                    SqlType.INTEGER,
                    List.of(-3, 0, 1, 2, 7, Integer.MAX_VALUE),
                    List.of("-3", "0", "1", "2.0", "2.5", "2147483647", "2147483648", "2e0", "9", "NULL")),
            new Keys(
                    SqlType.BIGINT,
                    List.of(-3L, 0L, 2L, 7L, 9_007_199_254_740_992L, 9_007_199_254_740_993L),
                    List.of(
                            "-3",
                            "0",
                            "2.00",
                            "0.1",
                            "9007199254740993",
                            "9007199254740992e0",
                            "99999999999999999999",
                            "NULL")),
            new Keys(
                    SqlType.decimal(10, 2),
                    List.of(
                            new BigDecimal("-2.50"),
                            new BigDecimal("0.00"),
                            new BigDecimal("2.00"),
                            new BigDecimal("2.10")),
                    List.of("-2.5", "0", "2", "2.1000", "2.101", "2.1e0", "123456789012.5", "NULL")),
            new Keys(
                    SqlType.DOUBLE,
                    List.of(-2.5, -0.0, 0.0, 0.1, 2.0, Double.NaN, Double.POSITIVE_INFINITY),
                    List.of("-2.5", "0", "0e0", "-0e0", "0.1", "1e-1", "2", "3", "NULL")),
            new Keys(
                    SqlType.VARCHAR,
                    List.of("", "a", "A", "a ", "b", "é", "日本", "o'x"),
                    List.of("''", "'a'", "'A'", "'a '", "'a  '", "'é'", "'日本'", "'o''x'", "'zz'", "NULL")),
            new Keys(
                    SqlType.DATE,
                    List.of(LocalDate.of(1582, 10, 4), LocalDate.of(1969, 12, 31), LocalDate.of(2026, 2, 28)),
                    List.of("DATE '1582-10-04'", "DATE '2026-02-28'", "DATE '2026-03-01'", "NULL")));

    private static final List<String> OTHERS = List.of(
            "n > 2",
            "n <= 3",
            "n IS NULL",
            "n IS NOT NULL",
            "label = 'x'",
            "label <> 'x'",
            "NOT (n = 1)",
            "k IS NULL",
            "k IS NOT NULL",
            "k <> n",
            "10 / n > 2",
            "TRUE",
            "FALSE",
            "NULL = 1");

    private static LegioNode node;
    private static LegioNode other;
    /** The tables named after their type: the keys of a map of rows, then ({@code e_}) those of a map of values. */
    private static LegioSql keyed;
    /** The same rows, in the same order, from tables that do not say where the key is. */
    private static LegioSql full;

    @BeforeAll
    static void start() throws Exception {
        String cluster = "sql-map-" + UUID.randomUUID();
        int[] ports = TestPorts.free(2);
        node = TestCluster.start(cluster, ports[0], ports[1]);
        other = TestCluster.start(cluster, ports[1], ports[0]);
        TestCluster.await(
                "two members",
                () -> Stream.of(node, other)
                        .allMatch(n -> n.isReady() && n.members().size() == 2));
        keyed = LegioSql.on(Datasets.on(node));
        full = keyed;
        Random random = new Random(11);
        for (Keys keys : KEYS) {
            String name = keys.name();
            SqlSchema schema = SqlSchema.of(
                    new SqlColumn("label", SqlType.VARCHAR),
                    new SqlColumn("k", keys.type()),
                    new SqlColumn("n", SqlType.INTEGER));
            LegioMap<Object, Row> rows = node.memberMap(name);
            LegioMap<Object, Integer> values = node.memberMap("e_" + name);
            for (Object key : keys.values()) {
                Integer n = random.nextInt(4) == 0 ? null : random.nextInt(6);
                rows.put(key, Row.of(List.of("label", "k", "n"), random.nextBoolean() ? "x" : null, key, n));
                values.put(key, n == null ? 9 : n);
            }
            // Expired, and still asked for by conditions.
            Object gone = keys.values().get(1);
            rows.put(gone, Row.of(List.of("label", "k", "n"), "gone", gone, 1), Duration.ofMillis(1));
            TestCluster.await("expired", () -> rows.get(gone) == null);
            SqlSchema pair = SqlSchema.of(new SqlColumn("k", keys.type()), new SqlColumn("n", SqlType.INTEGER));
            keyed = keyed.withMap(name, schema, name, "k").withMapEntries("e_" + name, pair, "e_" + name);
            full = full.withMap(name, schema, name).withTable("e_" + name, pair, entries("e_" + name));
        }
    }

    /** The entries of a map as rows in the order a query reads them, from a source that takes no condition. */
    private static Rows entries(String map) {
        return new Rows(
                Datasets.on(node)
                        .fromMap(map)
                        .entries()
                        .map(e -> Row.of(List.of("k", "n"), e.getKey(), e.getValue()))
                        .collect(),
                1);
    }

    @AfterAll
    static void stop() {
        node.close();
        other.close();
    }

    @Test
    void aKeyReadGivesTheRowsOfAFullRead() {
        Random random = new Random(5);
        int direct = 0;
        for (Keys keys : KEYS) {
            for (String table : List.of(keys.name(), "e_" + keys.name())) {
                for (int i = 0; i < 60; i++) {
                    String query = "SELECT * FROM " + table + " WHERE " + condition(random, keys, 2);
                    if (table.startsWith("e_")) {
                        query = query.replace("label = 'x'", "n = 2").replace("label <> 'x'", "n <> 2");
                    }
                    assertSame(query);
                    direct += keyed.query(query).rows().explain().contains(" of map '") ? 1 : 0;
                }
            }
        }
        assertTrue(direct > 100, "only " + direct + " queries read keys");
    }

    private static String condition(Random random, Keys keys, int depth) {
        String literal = pick(random, keys.literals());
        return switch (random.nextInt(depth == 0 ? 5 : 9)) {
            case 0, 1 -> "k = " + literal;
            case 2 -> literal + " = k";
            case 3 -> "k IN (" + literal + ", " + pick(random, keys.literals()) + ")";
            case 4 -> pick(random, OTHERS).replace("k <> n", "k <> " + literal);
            case 5 -> "NOT (" + condition(random, keys, depth - 1) + ")";
            case 6 -> "(" + condition(random, keys, depth - 1) + " OR " + condition(random, keys, depth - 1) + ")";
            default -> "(" + condition(random, keys, depth - 1) + " AND " + condition(random, keys, depth - 1) + ")";
        };
    }

    private static <T> T pick(Random random, List<T> values) {
        return values.get(random.nextInt(values.size()));
    }

    /** Same rows in the same order, or same failure. */
    private static void assertSame(String query) {
        assertEquals(outcome(full, query), outcome(keyed, query), query);
    }

    private static List<?> outcome(LegioSql sql, String query) {
        try {
            return sql.query(query).rows().collect().stream().map(Row::values).toList();
        } catch (RuntimeException e) {
            Throwable cause = e;
            while (cause.getCause() != null) cause = cause.getCause();
            return List.of(cause.getClass(), String.valueOf(cause.getMessage()));
        }
    }

    @Test
    void aJoinAndAGroupReadTheKeysOfTheirTable() {
        for (String query : List.of(
                "SELECT a.k, b.n FROM t_integer a JOIN e_t_integer b ON a.k = b.k WHERE a.k = 2",
                "SELECT a.k, b.n FROM t_integer a LEFT JOIN e_t_integer b ON a.k = b.k AND b.k = 1 WHERE a.k IN (1, 2)",
                "SELECT COUNT(*) AS c, SUM(n) AS s FROM t_integer WHERE k = 7",
                "SELECT COUNT(*) AS c FROM t_integer WHERE k = 12345",
                "SELECT label, COUNT(*) AS c FROM t_varchar WHERE k IN ('a', 'b', 'a') GROUP BY label")) {
            assertSame(query);
            assertTrue(keyed.query(query).rows().explain().contains(" of map '"), query);
        }
    }

    @Test
    void theOtherEntriesAreNotRead() {
        LegioMap<Object, Object> map = node.memberMap("mixed");
        map.put(1L, Row.of(List.of("id", "n"), 1L, 10));
        map.put(2L, "not a row");
        SqlSchema schema = SqlSchema.of(new SqlColumn("id", SqlType.BIGINT), new SqlColumn("n", SqlType.INTEGER));
        LegioSql sql = LegioSql.on(Datasets.on(node)).withMap("t", schema, "mixed", "id");
        assertEquals(
                List.of(List.of(10)),
                sql.query("SELECT n FROM t WHERE id = ? AND n > 5", List.of(1L)).rows().collect().stream()
                        .map(Row::values)
                        .toList());
        assertThrows(
                RuntimeException.class,
                () -> sql.query("SELECT n FROM t WHERE n = 10").rows().collect());
    }

    @Test
    void thePlanSaysWhichConditionChoseTheKeys() {
        SqlStep.Read read = (SqlStep.Read) keyed.query("SELECT n FROM t_bigint WHERE n > 1 AND k IN (2, 7) AND k = 2")
                .plan()
                .getFirst();
        assertEquals(List.of("k = 2"), read.pushed());
        assertEquals(2, read.remaining().size(), read.remaining()::toString);
    }

    @Test
    void theKeyColumnIsOneOfTheTable() {
        assertThrows(
                IllegalArgumentException.class,
                () -> LegioSql.on(Datasets.on(node))
                        .withMap("t", SqlSchema.of(new SqlColumn("id", SqlType.BIGINT)), "m", "key"));
    }

    // --- the first rows -----------------------------------------------------------------------

    @Test
    void theFirstRowsAreThoseOfAFullRead() {
        LegioSql sql = numbers("firsts", 3000);
        for (String query : List.of(
                "SELECT * FROM t",
                "SELECT id FROM t WHERE n > 90",
                "SELECT n, id FROM t WHERE n < 0",
                "SELECT a.id, b.n FROM t a JOIN t b ON a.id = b.id WHERE a.n > 50",
                "SELECT a.id, b.n FROM t a LEFT JOIN t b ON a.n = b.id AND b.n > 50",
                "SELECT n, COUNT(*) AS c FROM t GROUP BY n",
                "SELECT COUNT(*) AS c FROM t",
                "SELECT id + 1 AS i FROM t")) {
            SqlDataset result = sql.query(query);
            List<Row> all = result.rows().collect();
            for (int limit : new int[] {1, 2, 17, 500, 5000}) {
                List<Row> rows = result.rows(limit).collect();
                int expected = Math.min(limit, all.size());
                assertEquals(all.subList(0, expected), rows.subList(0, expected), query + ", " + limit);
            }
        }
        assertEquals(3000, sql.query("SELECT * FROM t").rows(5000).count());
        assertThrows(
                IllegalArgumentException.class,
                () -> sql.query("SELECT * FROM t").rows(0));
    }

    private static LegioSql numbers(String map, int count) {
        LegioMap<Integer, Row> rows = node.memberMap(map);
        Random random = new Random(count);
        IntStream.range(0, count).forEach(i -> rows.put(i, Row.of(List.of("id", "n"), i, random.nextInt(100))));
        return LegioSql.on(Datasets.on(node))
                .withMap(
                        "t",
                        SqlSchema.of(new SqlColumn("id", SqlType.INTEGER), new SqlColumn("n", SqlType.INTEGER)),
                        map);
    }

    @Test
    void aTaskStopsAfterTheRowsAsked() {
        LegioSql sql = numbers("stopped", 2000);
        node.memberMap("stopped").put(notFirst("stopped"), "not a row");
        assertThrows(
                RuntimeException.class,
                () -> sql.query("SELECT id FROM t").rows().collect());
        assertEquals(
                1, sql.query("SELECT id FROM t").rows(1).take(1).size(), "the entry after the first one is not read");
    }

    /** A key that is not the first of its partition. */
    private static Integer notFirst(String map) {
        return Datasets.on(node)
                .<Integer, Row>fromMap(map)
                .keys()
                .mapPartitions(new LastOfSeveral())
                .collect()
                .getFirst();
    }

    private record LastOfSeveral() implements Dataset.PartitionFunction<Integer, Integer> {
        @Override
        public java.util.Iterator<Integer> apply(java.util.Iterator<Integer> keys) {
            List<Integer> all = new ArrayList<>();
            keys.forEachRemaining(all::add);
            return (all.size() > 1 ? List.of(all.getLast()) : List.<Integer>of()).iterator();
        }
    }

    @Test
    void aFailureIsNotHiddenByTheRowsAsked() {
        LegioMap<Integer, Row> map = node.memberMap("zeros");
        IntStream.range(0, 2000).forEach(i -> map.put(i, Row.of(List.of("id", "n"), i, 5)));
        map.put(notFirst("zeros"), Row.of(List.of("id", "n"), -1, 0));
        LegioSql sql = LegioSql.on(Datasets.on(node))
                .withMap(
                        "t",
                        SqlSchema.of(new SqlColumn("id", SqlType.INTEGER), new SqlColumn("n", SqlType.INTEGER)),
                        "zeros",
                        "id");
        for (String query : List.of(
                "SELECT 10 / n AS q FROM t",
                "SELECT id FROM t WHERE 10 / n = 2",
                "SELECT id FROM t WHERE 10 / n = 2 AND id = 1")) {
            assertThrows(RuntimeException.class, () -> sql.query(query).rows().collect(), query);
            assertThrows(RuntimeException.class, () -> sql.query(query).rows(1).collect(), query);
        }
    }
}
