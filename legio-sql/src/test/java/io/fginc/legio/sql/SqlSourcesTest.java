package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.jdbc.JdbcConnector;
import io.fginc.legio.dataset.jdbc.JdbcSource;
import io.fginc.legio.dataset.parquet.ParquetSchema;
import io.fginc.legio.dataset.parquet.ParquetSink;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.dataset.parquet.ParquetType;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Tables made of a map, of Parquet files another tool wrote, and of a database table. */
class SqlSourcesTest {

    private static final SqlColumn ID = new SqlColumn("id", SqlType.INTEGER);

    private static LegioNode node;
    private static Reference duckdb;

    @TempDir
    Path dir;

    @BeforeAll
    static void start() throws Exception {
        node = TestCluster.start("sql-" + UUID.randomUUID(), TestPorts.free(1)[0]);
        TestCluster.await("ready", node::isReady);
        duckdb = new Reference();
    }

    @AfterAll
    static void stop() throws SQLException {
        node.close();
        duckdb.close();
    }

    // --- maps ---------------------------------------------------------------------------------

    @Test
    void aMapOfRows() {
        for (int i = 0; i < 100; i++) {
            node.<String, Row>memberMap("clients")
                    .put(
                            "k" + i,
                            new Row(
                                    List.of("name", "id", "unused"),
                                    Arrays.asList(i % 10 == 0 ? null : "client " + i, i, "x")));
        }
        LegioSql sql = LegioSql.on(Datasets.on(node)).withMap("clients", SqlSchema.of(ID, text("name")), "clients");
        assertEquals(
                List.of(List.of(96, "client 96"), List.of(97, "client 97")),
                Reference.values(sql.query("SELECT id, name FROM Clients WHERE id > 95 AND id < 98")));
        assertEquals(
                10, sql.query("SELECT * FROM clients WHERE name IS NULL").rows().count());
    }

    @Test
    void anEmptyMapHasNoRow() {
        LegioSql sql = LegioSql.on(Datasets.on(node)).withMap("t", SqlSchema.of(ID), "nothing-" + UUID.randomUUID());
        assertEquals(
                List.of(), sql.query("SELECT id + 1 AS following FROM t").rows().collect());
    }

    // --- Parquet ------------------------------------------------------------------------------

    private static final SqlSchema MEASURES = SqlSchema.of(
            ID,
            new SqlColumn("big", SqlType.BIGINT),
            new SqlColumn("small", SqlType.DOUBLE),
            new SqlColumn("weight", SqlType.DOUBLE),
            text("city"),
            new SqlColumn("ok", SqlType.BOOLEAN));

    private void writeMeasures() throws SQLException {
        for (int file = 0; file < 2; file++) {
            duckdb.execute("COPY (SELECT CAST(range AS INTEGER) AS id,"
                    + " CASE WHEN range % 7 = 0 THEN NULL ELSE range * 10000000000 END AS big,"
                    + " CAST(range AS REAL) / 10 AS small,"
                    + " CASE range % 6 WHEN 0 THEN NULL WHEN 1 THEN CAST('NaN' AS DOUBLE)"
                    + "   WHEN 2 THEN CAST('-0.0' AS DOUBLE) ELSE range / 10 END AS weight,"
                    + " CASE range % 5 WHEN 0 THEN NULL WHEN 1 THEN 'Lyon' WHEN 2 THEN '東京' ELSE 'city ' || range END"
                    + "   AS city,"
                    + " CASE range % 3 WHEN 0 THEN NULL ELSE range % 3 = 1 END AS ok,"
                    + " CAST(range AS DECIMAL(10, 2)) AS undeclared"
                    + " FROM range(" + file * 5000 + ", " + (file + 1) * 5000 + ")) TO '"
                    + dir.resolve("part-" + file + ".parquet") + "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");
        }
    }

    /** DuckDB compares a REAL with a literal as REALs; a table of SQL on Legio has only doubles. */
    @Test
    void parquetFilesOfAnotherToolGiveTheSameAnswers() throws Exception {
        writeMeasures();
        for (ParquetSource source : List.of(parquet(), parquet().byRowGroup())) {
            LegioSql sql = LegioSql.on(Datasets.on(node)).withTable("t", MEASURES, source);
            for (String query : List.of(
                    "SELECT * FROM t",
                    "SELECT id, big + 1 AS following, city FROM t WHERE id BETWEEN 4990 AND 5010",
                    "SELECT id FROM t WHERE big > 99000000000000 OR id < 3",
                    "SELECT id, weight FROM t WHERE weight > 999.5",
                    "SELECT id, weight FROM t WHERE weight = 0",
                    "SELECT id FROM t WHERE weight <> 0.3",
                    "SELECT id, small FROM t WHERE small = 0.5",
                    "SELECT id, small FROM t WHERE small < 0.1",
                    "SELECT id FROM t WHERE city = 'Lyon' AND ok",
                    "SELECT id FROM t WHERE city <> 'Lyon' AND NOT ok",
                    "SELECT id FROM t WHERE NOT (city = '東京' OR big < 90000000000000)",
                    "SELECT id FROM t WHERE city IN ('city 9999', 'city 4') OR city IS NULL AND id > 9990",
                    "SELECT id FROM t WHERE 9990 <= id AND ok IS NOT TRUE")) {
                String reference = query.replace(
                                "*",
                                MEASURES.columns().stream()
                                        .map(SqlColumn::name)
                                        .reduce((a, b) -> a + ", " + b)
                                        .orElseThrow())
                        .replace(
                                " FROM t",
                                " FROM (SELECT * REPLACE (CAST(small AS DOUBLE) AS small) FROM '" + dir
                                        + "/*.parquet')");
                List<List<Object>> expected = duckdb.query(reference);
                List<List<Object>> actual = Reference.values(sql.query(query));
                assertFalse(expected.isEmpty(), query);
                assertEquals(expected.size(), actual.size(), query);
                for (int i = 0; i < expected.size(); i++) {
                    assertEquals(expected.get(i), actual.get(i), query);
                }
            }
        }
    }

    @Test
    void aFileSkipsTheRowGroupsTheConditionRulesOut() throws Exception {
        writeMeasures();
        LegioSql sql = LegioSql.on(Datasets.on(node)).withTable("t", MEASURES, parquet());
        assertPushed("id > 5", sql.query("SELECT city FROM t WHERE id > 5 AND ok"));
        assertPushed("city = 'Lyon'", sql.query("SELECT id FROM t WHERE 'Lyon' = city"));
        assertPushed("weight < 2.0", sql.query("SELECT id FROM t WHERE weight < 2"));
        assertPushed("id = 1 or id = 2 or id = 3", sql.query("SELECT city FROM t WHERE id IN (1, 2, 3)"));
        for (String kept : List.of("ok", "id = 1 OR ok", "id > 2.5", "city IS NOT DISTINCT FROM 'Lyon'")) {
            String plan = sql.query("SELECT id FROM t WHERE " + kept).rows().explain();
            assertFalse(plan.contains("where"), plan);
        }
    }

    /** Every way DuckDB holds decimals, scales 0 and maximal, dates of both sides of 1970. */
    @Test
    void parquetDatesAndDecimalsGiveTheSameAnswers() throws Exception {
        for (int file = 0; file < 2; file++) {
            duckdb.execute("COPY (SELECT CAST(range AS INTEGER) AS id,"
                    + " CASE WHEN range % 11 = 0 THEN NULL ELSE CAST((range - 2000) / 1000 AS DECIMAL(4, 3)) END AS tiny,"
                    + " CASE WHEN range % 7 = 0 THEN NULL ELSE CAST((range - 2000) * 1.01 AS DECIMAL(9, 2)) END AS small,"
                    + " CASE WHEN range % 5 = 0 THEN NULL"
                    + "   ELSE CAST((range - 2000) * 1000000.0001 AS DECIMAL(18, 4)) END AS medium,"
                    + " CASE WHEN range % 3 = 0 THEN NULL"
                    + "   ELSE CAST(range - 2000 AS DECIMAL(38, 0)) * 100000000000000000000000000000000 END AS huge,"
                    + " CAST((range - 2000) / 10000 AS DECIMAL(38, 38)) AS fine,"
                    + " CASE WHEN range % 13 = 0 THEN NULL ELSE DATE '1970-01-01' + CAST((range - 2000) * 30 AS INTEGER)"
                    + "   END AS sold"
                    + " FROM range(" + file * 2000 + ", " + (file + 1) * 2000 + ")) TO '"
                    + dir.resolve("part-" + file + ".parquet") + "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");
        }
        SqlSchema schema = SqlSchema.of(
                ID,
                new SqlColumn("tiny", SqlType.decimal(6, 4)),
                new SqlColumn("small", SqlType.decimal(9, 2)),
                new SqlColumn("medium", SqlType.decimal(18, 4)),
                new SqlColumn("huge", SqlType.decimal(38, 0)),
                new SqlColumn("fine", SqlType.decimal(38, 38)),
                new SqlColumn("sold", SqlType.DATE));
        LegioSql sql = LegioSql.on(Datasets.on(node)).withTable("t", schema, parquet());
        for (String query : List.of(
                "SELECT id, tiny, small, medium, huge, fine, sold FROM t",
                "SELECT id FROM t WHERE tiny = -0.5",
                "SELECT id, tiny FROM t WHERE tiny < 0 AND tiny <> -1.999",
                "SELECT id, small + 1 AS more FROM t WHERE small >= 1010 OR small < -2000",
                "SELECT id FROM t WHERE medium BETWEEN -3000000.0003 AND 3000000.0003",
                "SELECT id FROM t WHERE medium > 1998000000",
                "SELECT id FROM t WHERE huge = -100000000000000000000000000000000",
                "SELECT id, huge FROM t WHERE huge > 199700000000000000000000000000000000",
                "SELECT id FROM t WHERE huge < 0 AND id > 1990",
                "SELECT id FROM t WHERE fine = -0.1999 OR fine > 0.1997",
                "SELECT id, sold FROM t WHERE sold < DATE '1806-01-01'",
                "SELECT id, sold FROM t WHERE sold = DATE '1969-12-02'",
                "SELECT id, sold FROM t WHERE sold >= DATE '2134-01-01'",
                "SELECT id FROM t WHERE sold IS NULL AND small IS NOT NULL",
                "SELECT sold, COUNT(*), SUM(small), MIN(tiny), MAX(huge) FROM t GROUP BY sold",
                "SELECT small, COUNT(medium), SUM(medium) FROM t GROUP BY small HAVING COUNT(*) > 1",
                "SELECT huge, MIN(sold), MAX(sold) FROM t WHERE sold < DATE '1970-01-01' GROUP BY huge",
                "SELECT COUNT(*), MIN(sold), MAX(sold), SUM(tiny), SUM(small), SUM(medium), MAX(fine) FROM t"
                        + " WHERE sold < DATE '1970-01-01'")) {
            List<List<Object>> expected = duckdb.query(query.replace(" FROM t", " FROM '" + dir + "/*.parquet'"));
            assertFalse(expected.isEmpty(), query);
            assertEquals(expected, Reference.values(sql.query(query)), query);
        }
        assertPushed("sold >= 2134-01-01", sql.query("SELECT id FROM t WHERE sold >= DATE '2134-01-01'"));
        assertPushed("tiny < -0.5", sql.query("SELECT id FROM t WHERE tiny < -0.5"));
        assertPushed("small > 10", sql.query("SELECT id FROM t WHERE small > 10"));
    }

    @Test
    void aResultIsSavedAsParquet() throws Exception {
        duckdb.execute("COPY (SELECT range AS id, 'c' || range % 7 AS city,"
                + " CASE WHEN range % 5 = 0 THEN NULL ELSE CAST(range * 1.01 - 900 AS DECIMAL(12, 2)) END AS amount,"
                + " DATE '1970-01-01' + CAST(range % 60 - 30 AS INTEGER) AS sold"
                + " FROM range(2000)) TO '" + dir.resolve("sales.parquet") + "' (FORMAT parquet)");
        SqlSchema schema = SqlSchema.of(
                new SqlColumn("id", SqlType.BIGINT),
                new SqlColumn("city", SqlType.VARCHAR),
                new SqlColumn("amount", SqlType.decimal(12, 2)),
                new SqlColumn("sold", SqlType.DATE));
        LegioSql sql = LegioSql.on(Datasets.on(node)).withTable("sales", schema, parquet());
        String query = "SELECT sold, city, SUM(amount) AS total, AVG(amount) AS mean, COUNT(*) AS sales FROM sales"
                + " WHERE sold < DATE '1970-01-20' GROUP BY sold, city";
        Path out = dir.resolve("out");

        long written = sql.query(query)
                .rows()
                .write(ParquetSink.to(
                        out.toString(),
                        ParquetSchema.of(
                                ParquetSchema.required("sold", ParquetType.DATE),
                                ParquetSchema.optional("city", ParquetType.STRING),
                                ParquetSchema.optionalDecimal("total", 38, 2),
                                ParquetSchema.optionalDecimal("mean", 38, 16),
                                ParquetSchema.required("sales", ParquetType.INT64))));

        // Both as decimals of the scales written: DuckDB averages decimals as doubles.
        List<List<Object>> expected = duckdb.query("SELECT sold, city, CAST(SUM(amount) AS DECIMAL(38, 2)),"
                + " COUNT(*) FROM '" + dir + "/sales.parquet' WHERE sold < DATE '1970-01-20' GROUP BY sold, city");
        assertEquals(expected.size(), written);
        assertEquals(expected, duckdb.query("SELECT sold, city, total, sales FROM '" + out + "/*.parquet'"));
        SqlSchema saved = SqlSchema.of(
                new SqlColumn("sold", SqlType.DATE),
                new SqlColumn("city", SqlType.VARCHAR),
                new SqlColumn("total", SqlType.decimal(38, 2)),
                new SqlColumn("mean", SqlType.decimal(38, 16)),
                new SqlColumn("sales", SqlType.BIGINT));
        assertEquals(
                Reference.values(sql.query(query)),
                Reference.values(LegioSql.on(Datasets.on(node))
                        .withTable("saved", saved, ParquetSource.of(out.toString()))
                        .query("SELECT * FROM saved")));
    }

    /** The reader gives these as the raw number of the file, or cannot read them at all, or they would not fit. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            CAST(12.34 AS DECIMAL(4, 2))   | DECIMAL(4, 1)  | DECIMAL(4, 2)
            CAST(12.34 AS DECIMAL(4, 2))   | DECIMAL(4, 3)  | DECIMAL(4, 2)
            CAST(12.34 AS DECIMAL(4, 2))   | DECIMAL(3, 2)  | DECIMAL(4, 2)
            CAST(12.34 AS DECIMAL(4, 2))   | INTEGER        | DECIMAL(4, 2)
            CAST(12.34 AS DECIMAL(4, 2))   | DOUBLE         | DECIMAL(4, 2)
            CAST(12 AS DECIMAL(18, 0))     | BIGINT         | DECIMAL(18, 0)
            CAST(12.34 AS DECIMAL(30, 2))  | DECIMAL(29, 2) | DECIMAL(30, 2)
            TIMESTAMP '2026-12-24 10:00:00'| DATE           | TIMESTAMP
            CAST('a' AS VARCHAR)           | DATE           | STRING
            CAST(gen_random_uuid() AS UUID)| VARCHAR        | UUID
            DATE '2026-12-24'              | INTEGER        | DATE
            TIMESTAMP '2026-12-24 10:00:00'| BIGINT         | TIMESTAMP
            TIME '10:00:00'                | BIGINT         | TIME
            CAST(5 AS UINTEGER)            | INTEGER        | unsigned
            CAST(5 AS UBIGINT)             | BIGINT         | unsigned
            CAST(5 AS BIGINT)              | INTEGER        | INT64
            CAST(5 AS DOUBLE)              | BIGINT         | DOUBLE
            CAST(5 AS INTEGER)             | DOUBLE         | INT32
            CAST(5 AS INTEGER)             | DECIMAL(4, 0)  | INT32
            CAST('a' AS BLOB)              | VARCHAR        | BINARY
            [5]                            | INTEGER        | holds a LIST
            {'a': 5}                       | INTEGER        | holds a STRUCT
            CAST(5 AS VARCHAR)             | INTEGER        | STRING
            """)
    void refusesAParquetColumnItWouldMisread(String value, String declared, String why) throws Exception {
        duckdb.execute(
                "COPY (SELECT 1 AS id, " + value + " AS x) TO '" + dir.resolve("a.parquet") + "' (FORMAT parquet)");
        LegioSql sql = LegioSql.on(Datasets.on(node))
                .withTable("t", SqlSchema.of(ID, new SqlColumn("x", type(declared))), parquet());
        // Even a query that does not use the column: the declaration is wrong.
        SqlRefusedException refused = assertThrows(SqlRefusedException.class, () -> sql.query("SELECT id FROM t"));
        assertTrue(refused.getMessage().contains(why), refused::getMessage);
    }

    @Test
    void everyParquetFileMustHoldTheDeclaredColumns() throws Exception {
        copy("a", "SELECT 1 AS ID, 'x' AS city");
        SqlSchema schema = SqlSchema.of(ID, text("city"));
        LegioSql sql = LegioSql.on(Datasets.on(node)).withTable("t", schema, parquet());
        SqlDataset before = sql.query("SELECT id, city FROM t");
        assertEquals(List.of(List.of(1, "x")), Reference.values(before));

        copy("b", "SELECT 2 AS id, DATE '2026-12-24' AS city");
        // The dataset made before reads the files it checked, not the new one.
        assertEquals(List.of(List.of(1, "x")), Reference.values(before));
        assertRefused(sql, "DATE");
        copy("b", "SELECT 2 AS id");
        assertRefused(sql, "no such column");
        Files.writeString(dir.resolve("b.parquet"), "not parquet");
        assertRefused(sql, "Cannot read the files of table t");
    }

    private static void assertRefused(LegioSql sql, String why) {
        SqlRefusedException refused = assertThrows(SqlRefusedException.class, () -> sql.query("SELECT id FROM t"));
        assertTrue(refused.getMessage().contains(why), refused::getMessage);
    }

    private void copy(String file, String select) throws SQLException {
        duckdb.execute("COPY (" + select + ") TO '" + dir.resolve(file + ".parquet") + "' (FORMAT parquet)");
    }

    private ParquetSource parquet() {
        return ParquetSource.of(dir.toUri().toString());
    }

    // --- databases ----------------------------------------------------------------------------

    @Test
    void aDatabaseTable() throws Exception {
        String url = "jdbc:h2:mem:legio-sql-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        try (Connection connection = DriverManager.getConnection(url);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE sales (id INT, amount DECIMAL(12, 2), sold DATE, rate REAL,"
                    + " city VARCHAR_IGNORECASE(20))");
            statement.execute("INSERT INTO sales VALUES (1, 10.50, DATE '2026-01-01', 0.1, 'Lyon'),"
                    + " (2, 0.10, DATE '2026-06-30', 0.5, 'LYON'), (3, NULL, NULL, NULL, NULL),"
                    + " (4, 9999999999.99, DATE '2026-12-24', -0.0, 'Paris')");
            LegioSql sql = LegioSql.on(Datasets.on(node))
                    .withTable(
                            "sales",
                            SqlSchema.of(
                                    ID,
                                    new SqlColumn("amount", SqlType.decimal(12, 2)),
                                    new SqlColumn("sold", SqlType.DATE),
                                    new SqlColumn("rate", SqlType.DOUBLE),
                                    text("city")),
                            JdbcSource.table(JdbcConnector.url(url), "sales").partitionedBy("id", 1, 5, 2));

            assertEquals(
                    List.of(
                            List.of(1, new BigDecimal("11.5"), LocalDate.of(2026, 1, 1)),
                            List.of(4, new BigDecimal("10000000000.99"), LocalDate.of(2026, 12, 24))),
                    Reference.values(sql.query("SELECT id, amount + 1 AS more, sold FROM sales WHERE amount > 0.1")));
            assertEquals(List.of(2, 4), ids(sql, "sold >= DATE '2026-06-30'"));
            assertEquals(List.of(3), ids(sql, "sold IS NULL AND amount IS NULL"));
            // The table ignores case; the query does not, whichever side the database tests.
            assertEquals(List.of(1), ids(sql, "city = 'Lyon'"));
            assertEquals(List.of(2, 4), ids(sql, "city <> 'Lyon'"));
            assertEquals(List.of(2), ids(sql, "city < 'Lyon'"));
            // A REAL is widened: it is not the double nearest to 0.1.
            assertEquals(List.of(), ids(sql, "rate = 0.1"));
            assertEquals(List.of(1, 2), ids(sql, "rate > 0.1"));
            assertEquals(List.of(4), ids(sql, "rate = 0"));
            assertPushed(
                    ", columns [id, sold] where sold > 2026-06-30",
                    sql.query("SELECT id FROM sales WHERE sold > DATE '2026-06-30'"));
            assertPushed(
                    ", columns [id, amount] where amount > 0.1", sql.query("SELECT id FROM sales WHERE amount > 0.1"));
            // The order of the texts of a database is its own.
            assertPushed(
                    ", columns [id, city] where city is not null",
                    sql.query("SELECT id FROM sales WHERE city > 'L' AND city IS NOT NULL"));
        }
    }

    private static List<Integer> ids(LegioSql sql, String condition) {
        return sql.query("SELECT id FROM sales WHERE " + condition).rows().collect().stream()
                .map(r -> (Integer) r.get("id"))
                .sorted()
                .toList();
    }

    /** The source applies {@code filter}, and the query tests its whole condition again. */
    private static void assertPushed(String filter, SqlDataset query) {
        String plan = query.rows().explain();
        assertTrue(plan.contains(filter), plan);
    }

    private static SqlColumn text(String name) {
        return new SqlColumn(name, SqlType.VARCHAR);
    }

    private static SqlType type(String name) {
        return switch (name) {
            case "INTEGER" -> SqlType.INTEGER;
            case "BIGINT" -> SqlType.BIGINT;
            case "DOUBLE" -> SqlType.DOUBLE;
            case "VARCHAR" -> SqlType.VARCHAR;
            case "DATE" -> SqlType.DATE;
            default -> {
                String[] digits = name.replaceAll("[^0-9,]", "").split(",");
                yield SqlType.decimal(Integer.parseInt(digits[0]), Integer.parseInt(digits[1]));
            }
        };
    }
}
