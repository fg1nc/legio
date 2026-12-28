package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TaskContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.jdbc.JdbcConnector;
import io.fginc.legio.dataset.jdbc.JdbcSource;
import io.fginc.legio.dataset.parquet.ParquetCodec;
import io.fginc.legio.dataset.parquet.ParquetFile;
import io.fginc.legio.dataset.parquet.ParquetSchema;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.dataset.parquet.ParquetType;
import io.fginc.legio.dataset.parquet.ParquetWriter;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * What queries ask of their sources: the columns and the conditions they receive, and the same rows as DuckDB and as a
 * source that applies nothing. The databases are H2 and, when {@code LEGIO_TEST_POSTGRESQL} holds its JDBC URL,
 * PostgreSQL, in a table {@code legio_pushdown} the test creates.
 */
class SqlPushdownTest {

    private static final int ROWS = 3_000;
    private static final int GROUP = 40;

    private static final SqlSchema SCHEMA = SqlSchema.of(
            new SqlColumn("id", SqlType.INTEGER),
            new SqlColumn("big", SqlType.BIGINT),
            new SqlColumn("price", SqlType.decimal(12, 2)),
            new SqlColumn("huge", SqlType.decimal(30, 4)),
            new SqlColumn("ratio", SqlType.DOUBLE),
            new SqlColumn("city", SqlType.VARCHAR),
            new SqlColumn("sold", SqlType.DATE),
            new SqlColumn("ok", SqlType.BOOLEAN));

    /** The literals conditions compare each column with, some of its values and some it does not have. */
    private static final List<List<String>> LITERALS = List.of(
            List.of("0", "17", "1500", "2999", "-1", "5000", "2.5", "NULL"),
            List.of("0", "-9000000000000", "123456789012", "70000000000"),
            List.of("0", "-3.10", "12.5", "4.999", "700", "-100000"),
            List.of("0", "-0.0001", "99999999999999999999.0001", "-31000000000000000000"),
            List.of("0", "0.5", "-0.25", "1500", "-1e300", "CAST(3 AS DOUBLE)"),
            List.of("''", "'Lyon'", "'lyon'", "'Lyon '", "'Évry'", "'東京'", "'😀'", "'z'", "'M'"),
            List.of("DATE '1969-12-31'", "DATE '1970-01-01'", "DATE '2026-12-24'", "DATE '1900-01-01'"),
            List.of("TRUE", "FALSE"));

    /** Tables of the same rows as {@code t}. */
    private static final List<String> COPIES = new ArrayList<>(List.of("whole", "h2"));

    @TempDir
    static Path dir;

    private static LegioNode node;
    private static Reference duckdb;
    private static LegioSql sql;

    /** Few rows by row group and values close to those of the rows around, so that conditions skip many groups. */
    @BeforeAll
    static void start() throws Exception {
        List<String> cities = List.of("", "Lyon", "Lyon ", "lyon", "Paris", "Zürich", "Évry", "東京", "\uFFFDx", "😀");
        ParquetSchema schema = ParquetSchema.of(
                ParquetSchema.required("id", ParquetType.INT32),
                ParquetSchema.optional("big", ParquetType.INT64),
                ParquetSchema.optionalDecimal("price", 12, 2),
                ParquetSchema.optionalDecimal("huge", 30, 4),
                ParquetSchema.optional("ratio", ParquetType.DOUBLE),
                ParquetSchema.optional("city", ParquetType.STRING),
                ParquetSchema.optional("sold", ParquetType.DATE),
                ParquetSchema.optional("ok", ParquetType.BOOLEAN),
                ParquetSchema.optional("other", ParquetType.STRING));
        Random random = new Random(11);
        List<List<Object>> rows = new ArrayList<>();
        for (int file = 0; file < 2; file++) {
            try (OutputStream out = Files.newOutputStream(dir.resolve("t" + file + ".parquet"));
                    ParquetWriter writer = new ParquetWriter(out, schema, ParquetCodec.SNAPPY, GROUP)) {
                for (int id = file * ROWS / 2; id < (file + 1) * ROWS / 2; id++) {
                    int group = id / GROUP;
                    int near = group * 10 + random.nextInt(12);
                    // Of each column: some groups without any null, some of nulls only.
                    int seed = id;
                    List<Object> row = Arrays.asList(
                            id,
                            missing(seed, 1) ? null : (near - 300) * 1_000_000_000L,
                            missing(seed, 2) ? null : BigDecimal.valueOf((near - 300) * 31L, 2),
                            missing(seed, 3)
                                    ? null
                                    : new BigDecimal("99999999999999999999.0001")
                                            .multiply(BigDecimal.valueOf(near % 3 - 1)),
                            missing(seed, 4) ? null : ratio(group, random),
                            missing(seed, 5) ? null : cities.get((group / 3 + random.nextInt(2)) % cities.size()),
                            missing(seed, 6) ? null : LocalDate.of(1969, 6, 1).plusDays(near),
                            missing(seed, 7) ? null : group % 2 == 0,
                            "x");
                    writer.write(row);
                    rows.add(row);
                }
            }
        }
        duckdb = new Reference();
        duckdb.execute("CREATE TABLE t AS SELECT * EXCLUDE (other) FROM '" + dir + "/t*.parquet'");
        node = TestCluster.start("sql-pushdown-" + UUID.randomUUID(), TestPorts.free(1)[0]);
        TestCluster.await("ready", node::isReady);
        sql = LegioSql.on(Datasets.on(node))
                .withTable("t", SCHEMA, parquet())
                .withTable("whole", SCHEMA, new Refusing(parquet()))
                .withTable("asked", SCHEMA, new Asked())
                // One that ignores the case of its texts, which the queries must not.
                .withTable(
                        "h2", SCHEMA, database("jdbc:h2:mem:pushdown;DB_CLOSE_DELAY=-1", "VARCHAR_IGNORECASE", rows));
        String postgresql = System.getenv("LEGIO_TEST_POSTGRESQL");
        if (postgresql != null) {
            COPIES.add("postgresql");
            sql = sql.withTable("postgresql", SCHEMA, database(postgresql, "TEXT COLLATE \"und-x-icu\"", rows));
        }
    }

    private static JdbcSource database(String url, String text, List<List<Object>> rows) throws SQLException {
        try (Connection connection = DriverManager.getConnection(url);
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS legio_pushdown");
            statement.execute("CREATE TABLE legio_pushdown (id INT, big BIGINT, price NUMERIC(12, 2),"
                    + " huge NUMERIC(30, 4), ratio DOUBLE PRECISION, city " + text + ", sold DATE, ok BOOLEAN)");
            try (PreparedStatement insert =
                    connection.prepareStatement("INSERT INTO legio_pushdown VALUES (?, ?, ?, ?, ?, ?, ?, ?)")) {
                for (List<Object> row : rows) {
                    for (int i = 0; i < 8; i++) {
                        insert.setObject(i + 1, row.get(i));
                    }
                    insert.addBatch();
                }
                insert.executeBatch();
            }
        }
        return JdbcSource.table(JdbcConnector.url(url), "legio_pushdown").partitionedBy("id", 0, ROWS, 2);
    }

    private static boolean missing(int id, int column) {
        return switch ((id / GROUP + column) % 7) {
            case 0 -> true;
            case 1, 2, 3 -> false;
            default -> (id + column) % 5 == 0;
        };
    }

    private static Double ratio(int group, Random random) {
        return switch (group % 6) {
            case 0 -> 0.0;
            case 1 -> -0.0;
            case 2 -> random.nextInt(8) == 0 ? Double.NaN : -0.25;
            case 3 -> random.nextBoolean() ? 0.0 : -0.0;
            case 4 -> Double.NaN;
            default -> group / 2.0;
        };
    }

    @AfterAll
    static void stop() throws SQLException {
        node.close();
        duckdb.close();
    }

    @Test
    void aConditionKeepsTheSameRowsWhateverTheSourceDoesOfIt() throws SQLException {
        for (int column = 0; column < LITERALS.size(); column++) {
            String name = SCHEMA.columns().get(column).name();
            assertSame(name + " IS NULL");
            assertSame(name + " IS NOT NULL");
            assertSame("NOT (" + name + " IS NULL)");
            for (String literal : LITERALS.get(column)) {
                for (String op : List.of("=", "<>", "<", "<=", ">", ">=")) {
                    assertSame(name + " " + op + " " + literal);
                    assertSame("NOT (" + literal + " " + op + " " + name + ")");
                }
            }
        }
        Random random = new Random(5);
        for (int i = 0; i < 200; i++) {
            assertSame(condition(random, 3));
        }
    }

    private static String condition(Random random, int depth) {
        int column = random.nextInt(LITERALS.size());
        String name = SCHEMA.columns().get(column).name();
        return switch (random.nextInt(depth == 0 ? 6 : 10)) {
            case 0 -> name + " IS " + (random.nextBoolean() ? "" : "NOT ") + "NULL";
            case 1 ->
                name + (random.nextBoolean() ? "" : " NOT") + " IN (" + literal(random, column) + ", "
                        + literal(random, column) + ", " + literal(random, column) + ")";
            case 2 -> name + " BETWEEN " + literal(random, column) + " AND " + literal(random, column);
            case 3 -> name + " IS " + (random.nextBoolean() ? "" : "NOT ") + "DISTINCT FROM " + literal(random, column);
            case 4, 5 -> name + List.of(" = ", " <> ", " < ", " >= ").get(random.nextInt(4)) + literal(random, column);
            case 6, 7 -> "(" + condition(random, depth - 1) + " AND " + condition(random, depth - 1) + ")";
            case 8 -> "(" + condition(random, depth - 1) + " OR " + condition(random, depth - 1) + ")";
            default ->
                random.nextBoolean()
                        ? "NOT (" + condition(random, depth - 1) + ")"
                        : "(" + condition(random, depth - 1) + ") IS NOT TRUE";
        };
    }

    private static String literal(Random random, int column) {
        List<String> literals = LITERALS.get(column);
        return literals.get(random.nextInt(literals.size()));
    }

    private static void assertSame(String condition) throws SQLException {
        String query = "SELECT id, huge, city FROM t WHERE " + condition;
        List<List<Object>> expected = duckdb.query(query);
        assertEquals(expected, Reference.values(sql.query(query)), query);
        for (String table : COPIES) {
            String other = query.replace("FROM t", "FROM " + table);
            assertEquals(expected, Reference.values(sql.query(other)), other);
        }
    }

    @Test
    void everyKindOfQueryReadsItsColumnsOnly() throws SQLException {
        for (String[] example : new String[][] {
            {"SELECT city FROM t", "[city]"},
            {"SELECT SUM(price) AS s FROM t", "[price]"},
            {"SELECT id + big AS n, id FROM t WHERE ok", "[id, big, ok]"},
            {"SELECT city, COUNT(*) AS n FROM t WHERE sold > DATE '1970-01-01' GROUP BY city", "[city, sold]"},
            {"SELECT city AS c, MAX(ratio) AS m FROM t GROUP BY city HAVING MIN(id) > 3", "[id, ratio, city]"},
            {"SELECT CASE WHEN ok THEN price ELSE huge END AS p FROM t", "[price, huge, ok]"},
            {"SELECT * FROM t", "[id, big, price, huge, ratio, city, sold, ok]"},
        }) {
            assertExplained(", columns " + example[1], sql.query(example[0]));
            assertEquals(duckdb.query(example[0]), Reference.values(sql.query(example[0])), example[0]);
        }
        for (String query : List.of("SELECT COUNT(*) AS n FROM t", "SELECT 1 AS n FROM t")) {
            assertExplained(", no column", sql.query(query));
            assertEquals(duckdb.query(query), Reference.values(sql.query(query)), query);
        }
        String join = "SELECT a.city, SUM(b.price) AS s FROM t a # t b ON a.id = b.id AND b.ok GROUP BY a.city";
        for (String kind : List.of("JOIN", "LEFT JOIN", "FULL JOIN")) {
            String query = join.replace("#", kind);
            assertExplained(", columns [id, city]", sql.query(query));
            assertExplained(", columns [id, price, ok]", sql.query(query));
            assertEquals(duckdb.query(query), Reference.values(sql.query(query)), query);
        }
    }

    @Test
    void aDatabaseReceivesTheColumnsAndTheConditions() throws SQLException {
        assertExplained(
                ", columns [id, price, city] where (city = 'a' or city = 'b') and price >= 2",
                sql.query("SELECT id FROM h2 WHERE city IN ('a', 'b') AND price >= 2 AND city < 'c'"));
        assertExplained(", no column", sql.query("SELECT COUNT(*) AS n FROM h2"));
        String join =
                "SELECT a.city, COUNT(*) AS n, SUM(b.price) AS s FROM t a LEFT JOIN t b ON a.id = b.big / 1000000000"
                        + " WHERE b.sold > DATE '1970-01-01' GROUP BY a.city";
        String database = join.replace("JOIN t b", "JOIN h2 b");
        assertExplained(", columns [big, price, sold] where sold > 1970-01-01", sql.query(database));
        assertEquals(duckdb.query(join), Reference.values(sql.query(database)));
    }

    /** Declared in another case and order than the files, by a source that asks for other columns. */
    @Test
    void columnsAreFoundIgnoringCaseWhateverTheSourceAskedFor() throws SQLException {
        SqlSchema schema = SqlSchema.of(new SqlColumn("CITY", SqlType.VARCHAR), new SqlColumn("Id", SqlType.INTEGER));
        LegioSql other = LegioSql.on(Datasets.on(node))
                .withTable("t", schema, parquet().columns("other").byRowGroup());
        String query = "SELECT id FROM t WHERE city = '東京'";
        assertEquals(duckdb.query(query), Reference.values(other.query(query)));
        assertExplained("columns [CITY, Id] where CITY = '東京'", other.query(query));
    }

    @Test
    void theFilesReceiveWhatTheirReaderComparesAsTheQueryDoes() {
        assertFiles("city >= 'L' and city < 'M'", "city >= 'L' AND city < 'M'");
        assertFiles("city >= 'a' and city <= 'b'", "city BETWEEN 'a' AND 'b'");
        assertFiles("city <> 'a' and city <> 'b'", "city NOT IN ('a', 'b')");
        assertFiles("city is null", "city IS NULL");
        assertFiles("sold is null or sold < 1970-01-01", "sold IS NULL OR sold < DATE '1970-01-01'");
        assertFiles("sold is not null", "NOT (sold IS NULL)");
        assertFiles("city <> 'a' and big >= 7", "NOT (city = 'a' OR big < 7)");
        assertFiles("city <> 'a' or big >= 7", "NOT (city = 'a' AND big < 7)");
        assertFiles("big >= 7", "NOT (ok OR big < 7)");
        assertFiles("ratio >= -0.0 and ratio <= 0.0", "ratio = 0");
        assertFiles("ratio = 1.0", "ratio = 1");
        assertFiles("ratio <> 0.1", "ratio <> 0.1");
        assertFiles("ratio < -0.0 or ratio > 0.0", "ratio <> 0");
        assertFiles("ratio > 0.0", "0 < ratio");
        assertFiles("ratio < -0.0", "ratio < 0");
        for (String kept : List.of("ok", "NOT (ok AND big < 7)", "big + 1 > 3", "big = id", "id IS DISTINCT FROM 1")) {
            String plan = sql.query("SELECT id FROM t WHERE " + kept).rows().explain();
            assertFalse(plan.contains("where"), plan);
        }
    }

    /** Another source gets no more than what a database or a reader with its own rules cannot get wrong. */
    @Test
    void anotherSourceReceivesLess() {
        assertAsked("city = 'a' or city = 'b'", "city IN ('a', 'b')");
        assertAsked("city is not null", "city IS NOT NULL AND city > 'a' AND city <> 'b'");
        assertAsked("city is null", "city IS NULL");
        assertAsked("id >= 3", "sold < DATE '1970-01-01' AND id >= 3 AND sold IS NULL");
        assertAsked("sold is not null", "sold IS NOT NULL");
        assertAsked("price < 2 or price is null", "price < 2 OR price IS NULL");
        assertAsked(null, "city = 'a' OR city > 'b'");
        assertAsked(null, "NOT (city = 'a')");
    }

    private static void assertFiles(String filter, String condition) {
        assertExplained(" where " + filter, sql.query("SELECT id FROM t WHERE " + condition));
    }

    private static void assertAsked(String filter, String condition) {
        Asked.last = null;
        assertEquals(
                0,
                sql.query("SELECT id FROM asked WHERE " + condition)
                        .rows()
                        .collect()
                        .size());
        assertEquals(filter, Asked.last == null ? null : Asked.last.toString(), condition);
    }

    private static void assertExplained(String expected, SqlDataset query) {
        String plan = query.rows().explain();
        assertTrue(plan.lines().anyMatch(line -> line.contains(expected)), expected + "\n" + plan);
    }

    /** The test above would prove little if no row group were skipped. */
    @Test
    void conditionsSkipRowGroups() throws Exception {
        try (ParquetFile file = ParquetFile.open(dir.resolve("t0.parquet"))) {
            for (Filter filter : List.of(
                    Filter.isNull("city"),
                    Filter.isNotNull("city"),
                    Filter.ge("city", "東京"),
                    Filter.ne("city", "Lyon"),
                    Filter.lt("sold", LocalDate.of(1969, 12, 31)),
                    Filter.lt("ratio", -0.0),
                    Filter.gt("big", 0))) {
                int read = 0;
                for (int g = 0; g < file.rowGroups(); g++) {
                    read += file.mightMatch(g, filter) ? 1 : 0;
                }
                assertTrue(read > 0 && read < file.rowGroups(), filter + ": " + read + " groups");
            }
        }
    }

    private static ParquetSource parquet() {
        return ParquetSource.of(dir.toString());
    }

    /** The same files, by a source that refuses every condition and gives every column. */
    private record Refusing(ParquetSource source) implements DataSource<Row, ParquetSource.Part> {

        @Override
        public List<ParquetSource.Part> splits() throws Exception {
            return source.splits();
        }

        @Override
        public Iterator<Row> read(ParquetSource.Part part, Filter filter, TaskContext task) throws Exception {
            assertEquals(null, filter);
            return source.read(part, null, task);
        }
    }

    /** No rows; keeps the filter it is given. */
    private record Asked() implements DataSource<Row, Asked.Part> {

        static volatile Filter last;

        record Part() implements DataSource.Split {}

        @Override
        public List<Part> splits() {
            return new ArrayList<>(List.of(new Part()));
        }

        @Override
        public boolean accepts(Filter filter) {
            return true;
        }

        @Override
        public Iterator<Row> read(Part part, Filter filter, TaskContext task) {
            last = filter;
            return List.<Row>of().iterator();
        }
    }
}
