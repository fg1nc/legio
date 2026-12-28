package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.parquet.ParquetSchema;
import io.fginc.legio.dataset.parquet.ParquetSink;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.dataset.parquet.ParquetType;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Tables whose columns are read from their Parquet files. */
class ParquetTableSchemaTest {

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

    @Test
    void theColumnsAndTypesComeFromTheFiles() throws Exception {
        for (int file = 0; file < 3; file++) {
            copy(
                    "part-" + file,
                    "SELECT CAST(range AS INTEGER) AS id, range * 10000000000 AS big, range % 3 = 0 AS ok,"
                            + " CAST(range % 8 AS REAL) / 8 AS ratio, CAST(range AS DOUBLE) / 7 AS weight,"
                            + " CASE WHEN range % 5 = 0 THEN NULL ELSE 'city ' || range % 11 END AS City,"
                            + " DATE '2026-12-24' - CAST(range % 90 AS INTEGER) AS sold,"
                            + " CAST(range * 1.01 AS DECIMAL(12, 2)) AS amount,"
                            + " CAST(range AS DECIMAL(38, 0)) AS huge"
                            + " FROM range(" + file * 1000 + ", " + (file + 1) * 1000 + ")");
        }
        SqlSchema expected = SqlSchema.of(
                new SqlColumn("id", SqlType.INTEGER),
                new SqlColumn("big", SqlType.BIGINT),
                new SqlColumn("ok", SqlType.BOOLEAN),
                new SqlColumn("ratio", SqlType.DOUBLE),
                new SqlColumn("weight", SqlType.DOUBLE),
                new SqlColumn("City", SqlType.VARCHAR),
                new SqlColumn("sold", SqlType.DATE),
                new SqlColumn("amount", SqlType.decimal(12, 2)),
                new SqlColumn("huge", SqlType.decimal(38, 0)));
        for (ParquetSource source : List.of(parquet(), parquet().byRowGroup())) {
            LegioSql sql = sql(source);
            assertEquals(expected, sql.query("SELECT * FROM t").schema());
            for (String query : List.of(
                    "SELECT id, big, ok, CAST(ratio AS DOUBLE) AS ratio, weight, city, sold, amount, huge FROM t",
                    "SELECT city, COUNT(*), SUM(amount), MAX(sold) FROM t WHERE ok AND id > 500 GROUP BY city")) {
                List<List<Object>> reference = duckdb.query(query.replace(" FROM t", " FROM '" + dir + "/*.parquet'"));
                assertFalse(reference.isEmpty(), query);
                assertEquals(reference, Reference.values(sql.query(query)), query);
            }
        }
    }

    @Test
    void onlyTheChosenColumnsMakeTheSchema() throws Exception {
        copy("a", "SELECT 1 AS id, 'Lyon' AS city, TIMESTAMP '2026-12-24 10:00:00' AS at, [1] AS tags, 2.5 AS amount");
        copy("b", "SELECT 2 AS id, 'Nice' AS city, 'noon' AS at, 'x' AS tags");
        LegioSql sql = sql(parquet().columns("city", "ID"));

        SqlDataset all = sql.query("SELECT * FROM t");
        assertEquals(
                SqlSchema.of(new SqlColumn("city", SqlType.VARCHAR), new SqlColumn("id", SqlType.INTEGER)),
                all.schema());
        assertEquals(List.of(List.of("Lyon", 1), List.of("Nice", 2)), Reference.values(all));
        assertThrows(SqlRefusedException.class, () -> sql.query("SELECT amount FROM t"));
    }

    /** The same table without the column answers, and a declared schema can leave the column out too. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            TIME '10:00:00'                 | TIME
            TIMESTAMP '2026-12-24 10:00:00' | TIMESTAMP
            CAST(5 AS UINTEGER)             | an unsigned integer
            CAST(5 AS UBIGINT)              | an unsigned integer
            CAST('a' AS BLOB)               | BINARY
            CAST(gen_random_uuid() AS UUID) | UUID
            [5]                             | LIST
            {'a': 5}                        | STRUCT
            MAP {'a': 5}                    | MAP
            """)
    void refusesAColumnWithoutSqlType(String value, String why) throws Exception {
        copy("a", "SELECT 1 AS id, " + value + " AS x");
        assertRefused(
                parquet(), "Table t has columns SQL does not support yet: {x=" + why + "}", "ParquetSource.columns(");
        assertRefused(parquet().columns("id", "x"), "{x=" + why + "}");

        assertEquals(
                List.of(List.of(1)),
                Reference.values(sql(parquet().columns("id")).query("SELECT * FROM t")));
        LegioSql declared = LegioSql.on(Datasets.on(node))
                .withTable("t", SqlSchema.of(new SqlColumn("id", SqlType.INTEGER)), parquet());
        assertEquals(List.of(List.of(1)), Reference.values(declared.query("SELECT * FROM t")));
    }

    @Test
    void namesEveryColumnWithoutSqlTypeOfEveryFile() throws Exception {
        copy("a", "SELECT 1 AS id, TIME '10:00:00' AS start, [1] AS tags");
        copy("b", "SELECT 1 AS id, TIME '10:00:00' AS start, CAST('a' AS BLOB) AS photo");
        assertRefused(parquet(), "start=TIME", "tags=LIST", "photo=BINARY");
    }

    @Test
    void refusesADecimalOfMoreDigitsThanSql() {
        write(
                new Row(List.of("id", "x"), List.of(1, new BigDecimal("1.50"))),
                ParquetSchema.required("id", ParquetType.INT32),
                ParquetSchema.requiredDecimal("x", 39, 2));
        assertRefused(parquet(), "{x=DECIMAL(39, 2)}", "ParquetSource.columns(");
        assertEquals(
                List.of(List.of(1)),
                Reference.values(sql(parquet().columns("id")).query("SELECT * FROM t")));
    }

    @Test
    void refusesNamesThatDifferOnlyByCase() {
        write(
                new Row(List.of("id", "ID"), List.of(1, 2)),
                ParquetSchema.required("id", ParquetType.INT32),
                ParquetSchema.required("ID", ParquetType.INT32));
        assertRefused(parquet(), "'id' and 'ID'", "ParquetSource.columns(");
        assertRefused(parquet().columns("ID", "id"), "'ID' and 'id'");
        assertEquals(
                List.of(List.of(2)),
                Reference.values(sql(parquet().columns("ID")).query("SELECT id FROM t")));
    }

    @Test
    void refusesABlankName() {
        write(
                new Row(List.of("id", " "), List.of(1, 2)),
                ParquetSchema.required("id", ParquetType.INT32),
                ParquetSchema.required(" ", ParquetType.INT32));
        assertRefused(parquet(), "a blank name");
    }

    @Test
    void refusesFilesOfDifferentTypes() throws Exception {
        copy("a", "SELECT 1 AS id, CAST(5 AS INTEGER) AS x");
        copy("b", "SELECT 2 AS id, CAST(5 AS BIGINT) AS x");
        assertRefused(parquet(), "Column 'x' of table t is INTEGER in ", "a.parquet and BIGINT in ", "b.parquet");
        copy("b", "SELECT 2 AS id");
        assertRefused(parquet(), "Column 'x' of table t is in ", "a.parquet but not in ", "b.parquet");
        copy("b", "SELECT 2 AS id, 5 AS x, 6 AS y");
        assertRefused(parquet(), "Column 'y' of table t is in ", "b.parquet but not in ", "a.parquet");

        LegioSql sql = sql(parquet().columns("id"));
        assertEquals(List.of(List.of(1), List.of(2)), Reference.values(sql.query("SELECT * FROM t")));
    }

    /** Another order, another case, or a REAL for a DOUBLE: the same table for SQL. */
    @Test
    void filesOfTheSameTypesCanDifferInOrderAndCase() throws Exception {
        copy("a", "SELECT 1 AS id, CAST(0.5 AS DOUBLE) AS x");
        copy("b", "SELECT CAST(0.25 AS REAL) AS X, 2 AS Id");
        assertEquals(
                List.of(List.of(1, 0.5), List.of(2, 0.25)),
                Reference.values(sql(parquet()).query("SELECT * FROM t")));
    }

    @Test
    void refusesASelectionWithoutColumnOrOfAnUnknownOne() throws Exception {
        copy("a", "SELECT 1 AS id");
        assertRefused(parquet().columns(new String[0]), "Table t has no column");
        assertRefused(parquet().columns("id", "city"), "'city', which a file does not have", "a.parquet");
    }

    @Test
    void refusesATableWithoutReadableFile() throws Exception {
        assertRefused(parquet(), "Table t has no file");
        assertRefused(ParquetSource.of(dir.resolve("missing").toString()), "Cannot read the files of table t");
        copy("a", "SELECT 1 AS id");
        Files.writeString(dir.resolve("b.parquet"), "not parquet");
        assertRefused(parquet(), "Cannot read the files of table t", "b.parquet");
    }

    /** By row group, such a file has no part to read, but it has columns. */
    @Test
    void aFileWithoutRowHasColumns() throws Exception {
        copy("a", "SELECT 1 AS id, 'x' AS city WHERE 1 = 0");
        for (ParquetSource source : List.of(parquet(), parquet().byRowGroup())) {
            SqlDataset result = sql(source).query("SELECT * FROM t");
            assertEquals(
                    SqlSchema.of(new SqlColumn("id", SqlType.INTEGER), new SqlColumn("city", SqlType.VARCHAR)),
                    result.schema());
            assertEquals(List.of(), result.rows().collect());
        }
    }

    @Test
    void theSchemaStaysWhenTheFilesChange() throws Exception {
        copy("a", "SELECT 1 AS id, 'Lyon' AS city");
        LegioSql sql = sql(parquet());
        SqlSchema schema = sql.query("SELECT * FROM t").schema();

        copy("b", "SELECT 2 AS id, TIME '10:00:00' AS start, 'Nice' AS city");
        SqlDataset more = sql.query("SELECT * FROM t");
        assertEquals(schema, more.schema());
        assertEquals(List.of(List.of(1, "Lyon"), List.of(2, "Nice")), Reference.values(more));

        copy("b", "SELECT CAST(2 AS BIGINT) AS id, 'Nice' AS city");
        SqlRefusedException refused = assertThrows(SqlRefusedException.class, () -> sql.query("SELECT city FROM t"));
        assertTrue(refused.getMessage().contains("'id' of table t is declared INTEGER"), refused::getMessage);
        assertTrue(refused.getMessage().contains("INT64"), refused::getMessage);
    }

    @Test
    void aNameIsTakenOnce() throws Exception {
        copy("a", "SELECT 1 AS id");
        LegioSql sql = sql(parquet());
        assertThrows(IllegalArgumentException.class, () -> sql.withTable("T", parquet()));
    }

    private static LegioSql sql(ParquetSource source) {
        return LegioSql.on(Datasets.on(node)).withTable("t", source);
    }

    private static void assertRefused(ParquetSource source, String... why) {
        SqlRefusedException refused = assertThrows(SqlRefusedException.class, () -> sql(source));
        for (String part : why) {
            assertTrue(refused.getMessage().contains(part), refused::getMessage);
        }
    }

    private void copy(String file, String select) throws SQLException {
        duckdb.execute("COPY (" + select + ") TO '" + dir.resolve(file + ".parquet") + "' (FORMAT parquet)");
    }

    /** For the columns DuckDB does not write. */
    private void write(Row row, ParquetSchema.Column... columns) {
        Datasets.on(node)
                .fromCollection(List.of(row), 1)
                .write(ParquetSink.to(dir.toUri().toString(), ParquetSchema.of(columns)));
    }

    private ParquetSource parquet() {
        return ParquetSource.of(dir.toUri().toString());
    }
}
