package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** What a query may not contain is refused by {@code query}, before any job. */
class SqlRefusalTest {

    private static final SqlSchema SCHEMA = SqlSchema.of(
            new SqlColumn("id", SqlType.INTEGER),
            new SqlColumn("big", SqlType.BIGINT),
            new SqlColumn("ratio", SqlType.DOUBLE),
            new SqlColumn("price", SqlType.decimal(10, 2)),
            new SqlColumn("wide", SqlType.decimal(38, 10)),
            new SqlColumn("huge", SqlType.decimal(38, 0)),
            new SqlColumn("city", SqlType.VARCHAR),
            new SqlColumn("sold", SqlType.DATE),
            new SqlColumn("ok", SqlType.BOOLEAN));

    private static LegioNode node;
    private static LegioSql sql;

    @BeforeAll
    static void start() throws Exception {
        node = TestCluster.start("sql-refusal-" + UUID.randomUUID(), TestPorts.free(1)[0]);
        TestCluster.await("ready", node::isReady);
        sql = LegioSql.on(Datasets.on(node))
                .withTable("t", SCHEMA, new Rows(List.of(), 1))
                .withTable("u", SCHEMA, new Rows(List.of(), 1));
    }

    @AfterAll
    static void stop() {
        node.close();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '~', quoteCharacter = '`', textBlock = """
            SELECT city, id FROM t GROUP BY city                            ~ not being grouped
            SELECT city FROM t GROUP BY 2                                   ~ GROUP BY position 2 is not in the select list of 1
            SELECT city FROM t GROUP BY 0                                   ~ GROUP BY position 0 is not
            SELECT city FROM t GROUP BY -1                                  ~ GROUP BY position -1 is not
            SELECT city FROM t GROUP BY 99999999999                         ~ GROUP BY position 99999999999 is not
            SELECT city FROM t GROUP BY 1.0                                 ~ GROUP BY a constant that is not a position
            SELECT city FROM t GROUP BY 1e0                                 ~ GROUP BY a constant that is not a position
            SELECT city FROM t GROUP BY 'city'                              ~ GROUP BY a constant that is not a position
            SELECT city FROM t GROUP BY NULL                                ~ GROUP BY a constant that is not a position
            SELECT city, COUNT(*) FROM t GROUP BY 2                         ~ GROUP BY 2 is an aggregate, COUNT(*)
            SELECT city, 1 + SUM(id) AS s FROM t GROUP BY city, s           ~ GROUP BY s is an aggregate
            SELECT * FROM t GROUP BY 1                                      ~ GROUP BY a position beside *
            SELECT t.* FROM t GROUP BY 1                                    ~ GROUP BY a position beside *
            SELECT id AS x, big AS x FROM t GROUP BY x                      ~ GROUP BY x is the alias of several result columns
            SELECT id / 2 AS half FROM t GROUP BY half + 1                  ~ Not valid SQL
            SELECT id / 2 AS city FROM t GROUP BY city                      ~ not being grouped
            SELECT id / 2 AS half FROM t GROUP BY 1 HAVING half > 1         ~ Not valid SQL
            SELECT id FROM t GROUP BY nothing                               ~ Not valid SQL
            SELECT COUNT(*) FROM t GROUP BY ()                              ~ GROUP BY ()
            SELECT city FROM t GROUP BY ROLLUP (city)                       ~ ROLLUP in GROUP BY
            SELECT city FROM t GROUP BY CUBE (city)                         ~ CUBE in GROUP BY
            SELECT city FROM t GROUP BY GROUPING SETS (city, ())            ~ GROUPING SETS in GROUP BY
            SELECT city FROM t GROUP BY DISTINCT city                       ~ GROUP BY DISTINCT
            SELECT city FROM t GROUP BY (city, id)                          ~ row values
            SELECT COUNT(*) FROM t GROUP BY COUNT(*)                        ~ Not valid SQL
            SELECT id FROM t WHERE COUNT(*) > 1                             ~ Not valid SQL
            SELECT id FROM t HAVING COUNT(*) > 1                            ~ not being grouped
            SELECT SUM(COUNT(*)) FROM t                                     ~ Not valid SQL
            SELECT COUNT(DISTINCT city) FROM t                              ~ aggregate function COUNT of DISTINCT values
            SELECT SUM(DISTINCT id) FROM t                                  ~ aggregate function SUM of DISTINCT values
            SELECT COUNT(id, city) FROM t                                   ~ aggregate function COUNT of several values
            SELECT COUNT(*) FILTER (WHERE id > 1) FROM t                    ~ FILTER
            SELECT SUM(id) OVER () FROM t                                   ~ window functions
            SELECT SUM(city) FROM t                                         ~ Not valid SQL
            SELECT AVG(sold) FROM t                                         ~ Not valid SQL
            SELECT SUM(*) FROM t                                            ~ Not valid SQL
            SELECT STDDEV_POP(id) FROM t                                    ~ STDDEV_POP
            SELECT price / city FROM t                                      ~ Not valid SQL
            SELECT city / 2 FROM t                                          ~ Not valid SQL
            SELECT t.id FROM t, u                                           ~ a join without ON, by a comma
            SELECT t.id FROM t CROSS JOIN u                                 ~ CROSS JOIN
            SELECT t.id FROM t NATURAL JOIN u                               ~ NATURAL JOIN
            SELECT t.id FROM t JOIN u USING (id)                            ~ JOIN with USING
            SELECT t.id FROM t JOIN u                                       ~ a join without ON
            SELECT t.id FROM t JOIN u ON TRUE                               ~ a join without an equality
            SELECT t.id FROM t JOIN u ON t.id < u.id                        ~ a join without an equality
            SELECT t.id FROM t LEFT JOIN u ON t.id = t.big                  ~ a join without an equality
            SELECT t.id FROM t LEFT JOIN u ON t.id = 1                      ~ a join without an equality
            SELECT t.id FROM t JOIN u ON t.id = u.id OR t.big = u.big       ~ a join without an equality
            SELECT t.id FROM t JOIN u ON t.id + u.id = 3                    ~ a join without an equality
            SELECT t.id FROM t JOIN u ON t.id IS NOT DISTINCT FROM u.id     ~ a join without an equality
            SELECT t.id FROM t JOIN u ON t.id = u.city                      ~ comparing INTEGER with VARCHAR
            SELECT t.id FROM t JOIN u ON t.id = u.sold                      ~ Not valid SQL
            SELECT id FROM t JOIN u ON t.id = u.id                          ~ ambiguous
            SELECT t.id FROM t JOIN u ON id = big                           ~ ambiguous
            SELECT t.id FROM t JOIN t ON t.id = t.id                        ~ Duplicate relation name
            SELECT * FROM t JOIN u ON t.id = u.id                           ~ Two result columns
            SELECT t.*, u.* FROM t JOIN u ON t.id = u.id                    ~ Two result columns
            SELECT t.id FROM t JOIN u ON t.id = u.id AND SUM(t.id) > 1      ~ Not valid SQL
            SELECT t.id FROM t JOIN u ON t.id = (SELECT 1 FROM u)           ~ subqueries
            SELECT t.id FROM t JOIN (SELECT id FROM u) x ON t.id = x.id     ~ a subquery in FROM
            SELECT city, COUNT(*) FROM t JOIN u ON t.id = u.id GROUP BY city~ ambiguous
            SELECT t.city, u.city AS k FROM t JOIN u ON t.id = u.id GROUP BY k~ not being grouped
            SELECT id FROM (SELECT id FROM t)                               ~ a subquery in FROM
            SELECT id FROM t WHERE id IN (SELECT id FROM u)                 ~ subqueries
            SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u)                 ~ EXISTS
            SELECT (SELECT 1 FROM u) FROM t                                 ~ subqueries
            SELECT id FROM t WHERE id > ALL (SELECT id FROM u)              ~ ALL
            SELECT id FROM t WHERE id = SOME (1, 2)                         ~ SOME
            SELECT id FROM t ORDER BY id                                    ~ ORDER BY
            SELECT id FROM t LIMIT 3                                        ~ LIMIT
            SELECT id FROM t OFFSET 3 ROWS                                  ~ OFFSET
            SELECT id FROM t FETCH FIRST 3 ROWS ONLY                        ~ FETCH
            SELECT DISTINCT id FROM t                                       ~ SELECT DISTINCT
            SELECT STREAM id FROM t                                         ~ SELECT STREAM
            SELECT id FROM t UNION SELECT id FROM u                         ~ UNION
            SELECT id FROM t INTERSECT SELECT id FROM u                     ~ INTERSECT
            SELECT id FROM t EXCEPT SELECT id FROM u                        ~ EXCEPT
            WITH w AS (SELECT id FROM t) SELECT id FROM w                   ~ WITH
            VALUES (1, 2)                                                   ~ VALUES
            SELECT 1                                                        ~ SELECT without FROM
            SELECT RANK() OVER (ORDER BY id) FROM t                         ~ window functions
            SELECT id FROM t WINDOW w AS (ORDER BY id)                      ~ WINDOW
            SELECT id FROM t AS x (a, b, c, d, e, f, g, h, i)                ~ column aliases
            SELECT id FROM t TABLESAMPLE BERNOULLI(10)                      ~ TABLESAMPLE
            SELECT id FROM s.t                                              ~ table names of several parts
            INSERT INTO t (id) SELECT id FROM u                             ~ INSERT
            DELETE FROM t                                                   ~ DELETE
            UPDATE t SET id = 1                                             ~ UPDATE
            SELECT MOD(id, 2) FROM t                                        ~ MOD
            SELECT UPPER(city) FROM t                                       ~ UPPER
            SELECT city || 'x' FROM t                                       ~ ||
            SELECT id FROM t WHERE city LIKE 'a%'                           ~ LIKE
            SELECT id FROM t WHERE city SIMILAR TO 'a'                      ~ SIMILAR TO
            SELECT CURRENT_DATE FROM t                                      ~ CURRENT_DATE
            SELECT RAND() FROM t                                            ~ RAND
            SELECT nothing(id) FROM t                                       ~ function nothing
            SELECT EXTRACT(YEAR FROM sold) FROM t                           ~ EXTRACT
            SELECT sold + INTERVAL '1' DAY FROM t                           ~ INTERVAL
            SELECT id FROM t WHERE id = ?                                   ~ parameters
            SELECT id FROM t WHERE (id, big) = (1, 2)                       ~ row values
            SELECT ROW(id, big) FROM t                                      ~ row values
            SELECT ARRAY[id] FROM t                                         ~ ARRAY
            SELECT TIMESTAMP '2026-01-01 00:00:00' FROM t                   ~ TIMESTAMP literals
            SELECT TIME '10:00:00' FROM t                                   ~ TIME literals
            SELECT X'00' FROM t                                             ~ BINARY literals
            SELECT CAST(ratio AS INTEGER) FROM t                            ~ CAST from DOUBLE to INTEGER
            SELECT CAST(2.5 AS INTEGER) FROM t                              ~ CAST from DECIMAL(2, 1) to INTEGER
            SELECT CAST(big AS INTEGER) FROM t                              ~ CAST from BIGINT to INTEGER
            SELECT CAST(price AS DECIMAL(10, 1)) FROM t                     ~ CAST from DECIMAL(10, 2) to DECIMAL(10, 1)
            SELECT CAST(city AS VARCHAR(2)) FROM t                          ~ CAST from VARCHAR
            SELECT CAST(id AS VARCHAR) FROM t                               ~ CAST from INTEGER to VARCHAR
            SELECT CAST('1' AS INTEGER) FROM t                              ~ CAST from VARCHAR to INTEGER
            SELECT CAST(id AS SMALLINT) FROM t                              ~ SMALLINT
            SELECT CAST(ratio AS REAL) FROM t                               ~ REAL
            SELECT id FROM t WHERE city = 1                                 ~ comparing VARCHAR with INTEGER
            SELECT id FROM t WHERE id IN (1, 'a')                           ~ comparing INTEGER with VARCHAR
            SELECT id FROM t WHERE sold = DATE '2026-02-30'                 ~ Not valid SQL
            SELECT id FROM t WHERE sold = '2026-01-01'                      ~ comparing DATE with VARCHAR
            SELECT id FROM t WHERE ok = 1                                   ~ Not valid SQL
            SELECT id FROM t WHERE id                                       ~ Not valid SQL
            SELECT id FROM t WHERE city                                     ~ Not valid SQL
            SELECT city + 1 FROM t                                          ~ Not valid SQL
            SELECT -city FROM t                                             ~ Not valid SQL
            SELECT NULL AS x FROM t                                         ~ Illegal use of 'NULL'
            SELECT CASE WHEN ok THEN 1 ELSE 'a' END FROM t                  ~ Not valid SQL
            SELECT wide * wide * wide * wide FROM t                               ~ 38 digits
            SELECT CASE WHEN ok THEN wide ELSE huge END FROM t              ~ converting
            SELECT 1e400 FROM t                                             ~ out of range
            SELECT missing FROM t                                           ~ Column 'missing' not found
            SELECT id FROM missing                                          ~ Object 'missing' not found
            SELECT id, big AS ID FROM t                                     ~ Two result columns named 'ID'
            SELECT id, id FROM t                                            ~ Two result columns
            SELEC id FROM t                                                 ~ Not valid SQL
            SELECT id FROM t; SELECT id FROM u                              ~ Not valid SQL
            ``                                                              ~ Not valid SQL
            """)
    void refuses(String query, String why) {
        int jobs = Datasets.on(node).jobs().size();
        SqlRefusedException refused = assertThrows(SqlRefusedException.class, () -> sql.query(query));
        assertTrue(refused.getMessage().contains(why), refused::getMessage);
        assertEquals(1, refused.getMessage().lines().count(), refused::getMessage);
        assertEquals(jobs, Datasets.on(node).jobs().size());
    }

    @Test
    void aLongListRunsAndADeepExpressionIsRefused() {
        String values = IntStream.range(0, 5_000).mapToObj(String::valueOf).collect(Collectors.joining(", "));
        assertEquals(
                List.of(),
                sql.query("SELECT id FROM t WHERE id IN (" + values + ")")
                        .rows()
                        .collect());

        String sum = "id" + " + 1".repeat(40);
        assertEquals(List.of(), sql.query("SELECT " + sum + " FROM t").rows().collect());
        String nested = "(".repeat(60) + "id" + " IS NULL)".repeat(60);
        assertEquals(
                List.of(), sql.query("SELECT id FROM t WHERE " + nested).rows().collect());
        for (String deep : List.of(
                "id" + " + 1".repeat(100),
                "id" + " + 1".repeat(40_000),
                "(".repeat(40_000) + "id",
                "id" + " ".repeat(100_000))) {
            assertThrows(SqlRefusedException.class, () -> sql.query("SELECT " + deep + " FROM t"));
        }
    }

    @Test
    void declarationsAreChecked() {
        SqlColumn id = new SqlColumn("id", SqlType.INTEGER);
        assertThrows(IllegalArgumentException.class, () -> SqlSchema.of());
        assertThrows(IllegalArgumentException.class, () -> SqlSchema.of(id, new SqlColumn("ID", SqlType.BIGINT)));
        assertThrows(IllegalArgumentException.class, () -> new SqlColumn(" ", SqlType.BIGINT));
        assertThrows(IllegalArgumentException.class, () -> SqlType.decimal(39, 0));
        assertThrows(IllegalArgumentException.class, () -> SqlType.decimal(4, 5));
        assertThrows(IllegalArgumentException.class, () -> sql.withMap("T", SCHEMA, "map"));
    }

    @Test
    void aRowThatDoesNotMatchItsSchemaFailsTheJobWithoutShowingTheValue() {
        for (Object wrong : new Object[] {"secret", 2.5, 3_000_000_000L}) {
            LegioSql one = LegioSql.on(Datasets.on(node))
                    .withTable(
                            "t",
                            SqlSchema.of(new SqlColumn("id", SqlType.INTEGER)),
                            new Rows(List.of(Row.of(List.of("id"), wrong)), 1));
            Exception e = assertThrows(
                    RuntimeException.class,
                    () -> one.query("SELECT id FROM t").rows().collect());
            String all = e + " " + e.getCause();
            assertTrue(all.contains("Column 'id' of table t is declared INTEGER"), all);
            assertTrue(!all.contains("secret") && !all.contains("3000000000"), all);
            assertEquals(1, one.query("SELECT 1 AS x FROM t").rows().collect().size(), "a column not used is not read");
        }
    }
}
