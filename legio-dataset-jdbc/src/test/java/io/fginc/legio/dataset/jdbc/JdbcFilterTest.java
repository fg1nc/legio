package io.fginc.legio.dataset.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * What a database receives of a source, and the rows it gives: those the {@link Filter} keeps when it is tested in Java
 * on every row, whatever the collations and types of the database.
 *
 * <p>On H2, in memory. On PostgreSQL too when {@code LEGIO_TEST_POSTGRESQL} holds the JDBC URL of a database, whose
 * schema {@code legio_filters} the test creates and drops:
 *
 * <pre>{@code
 * docker run --rm -d -p 127.0.0.1:55439:5432 -e POSTGRES_HOST_AUTH_METHOD=trust postgres:18-alpine
 * LEGIO_TEST_POSTGRESQL='jdbc:postgresql://127.0.0.1:55439/postgres?user=postgres' ./gradlew :legio-dataset-jdbc:test
 * }</pre>
 */
class JdbcFilterTest {

    private static final int ROWS = 400;

    private record Database(String url, String table, boolean postgresql) {}

    private static final List<Database> DATABASES = new ArrayList<>();
    private static final List<Connection> OPEN = new ArrayList<>();
    /** The statements since the last {@link #read}, with their parameters. */
    private static final List<String> ASKED = new ArrayList<>();

    @BeforeAll
    static void start() throws SQLException {
        DATABASES.add(new Database("jdbc:h2:mem:filters-" + UUID.randomUUID(), "things", false));
        String postgresql = System.getenv("LEGIO_TEST_POSTGRESQL");
        if (postgresql != null) {
            DATABASES.add(new Database(postgresql, "legio_filters.things", true));
        }
        for (Database database : DATABASES) {
            Connection connection = DriverManager.getConnection(database.url());
            OPEN.add(connection);
            create(connection, database);
        }
    }

    @AfterAll
    static void stop() throws SQLException {
        for (int i = 0; i < OPEN.size(); i++) {
            try (Connection connection = OPEN.get(i);
                    Statement statement = connection.createStatement()) {
                if (DATABASES.get(i).postgresql()) {
                    statement.execute("DROP SCHEMA legio_filters CASCADE");
                }
            }
        }
    }

    private static void create(Connection connection, Database database) throws SQLException {
        String anyCase = "VARCHAR_IGNORECASE(40)";
        String mood = "VARCHAR(10)";
        try (Statement statement = connection.createStatement()) {
            if (database.postgresql()) {
                statement.execute("DROP SCHEMA IF EXISTS legio_filters CASCADE");
                statement.execute("CREATE SCHEMA legio_filters");
                statement.execute("CREATE COLLATION legio_filters.any_case"
                        + " (provider = icu, locale = 'und-u-ks-level1', deterministic = false)");
                statement.execute("CREATE TYPE legio_filters.mood AS ENUM ('sad', 'ok', 'happy')");
                anyCase = "TEXT COLLATE legio_filters.any_case";
                mood = "legio_filters.mood";
            }
            statement.execute("CREATE TABLE " + database.table() + " (id INT, big BIGINT, price NUMERIC(20, 4),"
                    + " ratio DOUBLE PRECISION, small REAL, city VARCHAR(40), anycase " + anyCase
                    + ", code CHAR(6), sold DATE, ok BOOLEAN, mood " + mood
                    + ", at TIMESTAMP WITH TIME ZONE, \"order\" INT, \"Montant TTC \"\"x\"\"\" NUMERIC(8, 2))");
        }
        Random random = new Random(3);
        String cast = database.postgresql() ? "CAST(? AS legio_filters.mood)" : "?";
        try (PreparedStatement insert = connection.prepareStatement(
                "INSERT INTO " + database.table() + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, " + cast + ", ?, ?, ?)")) {
            for (int i = 0; i < ROWS; i++) {
                Object[] values = {
                    i,
                    pick(random, 0L, -1L, 7L, 9_007_199_254_740_992L, 9_007_199_254_740_993L, Long.MIN_VALUE),
                    pick(random, "0", "0.1000", "-0.1000", "12.5000", "9007199254740993.0001", "-7"),
                    pick(random, 0.0, -0.0, 0.1, -0.1, 12.5, Double.NaN, Double.POSITIVE_INFINITY, 1e300),
                    pick(random, 0f, -0f, 0.1f, 12.5f, Float.NaN),
                    pick(random, "", "Lyon", "lyon", "LYON", "Lyon ", "Évry", "Evry", "東京", "😀", "a", "B", "_"),
                    pick(random, "", "Lyon", "lyon", "LYON", "Évry", "evry", "東京", "a", "B"),
                    pick(random, "", "FR", "fr", "ABCDEF"),
                    pick(
                            random,
                            day(1500, 1, 1),
                            day(1969, 12, 31),
                            day(2026, 2, 28),
                            day(2026, 3, 1),
                            day(9999, 12, 31)),
                    pick(random, true, false),
                    pick(random, "sad", "ok", "happy"),
                    pick(random, at(0), at(1)),
                    pick(random, 1, 2),
                    pick(random, "1.50", "2.00")
                };
                for (int c = 0; c < values.length; c++) {
                    boolean decimal = values[c] instanceof String && (c == 2 || c == 13);
                    insert.setObject(c + 1, decimal ? new BigDecimal((String) values[c]) : values[c]);
                }
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    private static LocalDate day(int year, int month, int day) {
        return LocalDate.of(year, month, day);
    }

    private static OffsetDateTime at(int hour) {
        return OffsetDateTime.of(2026, 12, 24, hour, 0, 0, 0, ZoneOffset.UTC);
    }

    private static Object pick(Random random, Object... values) {
        int i = random.nextInt(values.length + 1);
        return i == values.length ? null : values[i];
    }

    /** Constants for each column, those of another type of number included. */
    private static final List<List<Object>> CONSTANTS = List.of(
            List.of("id", 0, 17L, 399.0, 17.5, new BigDecimal("17.0"), new BigDecimal("17.5"), -0.0),
            List.of(
                    "big",
                    0,
                    0.0,
                    -0.0,
                    -1f,
                    9_007_199_254_740_992.0,
                    9_007_199_254_740_993L,
                    new BigInteger("9007199254740993"),
                    Double.NaN,
                    1e300),
            List.of(
                    "price",
                    0,
                    0.0,
                    -0.0,
                    0.1,
                    0.1f,
                    new BigDecimal("0.1"),
                    new BigDecimal("9007199254740993.0001"),
                    9_007_199_254_740_993.0,
                    1e300),
            List.of(
                    "ratio",
                    0,
                    0.0,
                    -0.0,
                    0.1,
                    0.1f,
                    new BigDecimal("0.1"),
                    new BigDecimal("0.10000000000000000001"),
                    BigDecimal.ZERO,
                    12,
                    9_007_199_254_740_993L,
                    1e300),
            List.of("small", 0, -0.0, 0.1, 0.1f, 12.5, new BigDecimal("12.5")),
            List.of("city", "", "Lyon", "lyon", "Lyon ", "Evry", "Évry", "東京", "😀", "B", "nul\0", "\uD83D"),
            List.of("anycase", "", "Lyon", "Évry", "evry", "東京", "b"),
            List.of("code", "", "FR", "FR    ", "ABCDEF"),
            List.of(
                    "sold",
                    day(1500, 1, 1),
                    day(1, 1, 1),
                    day(1970, 1, 1),
                    day(1969, 12, 31),
                    day(2026, 2, 28),
                    day(9999, 12, 31),
                    LocalDate.MAX),
            List.of("ok", true, false),
            List.of("mood", "ok", "none"),
            List.of("order", 1, 2),
            List.of("Montant TTC \"x\"", new BigDecimal("1.5"), 2));

    @Test
    void theRowsAreThoseTheFilterKeeps() throws Exception {
        List<Filter> filters = new ArrayList<>();
        for (List<Object> constants : CONSTANTS) {
            String column = (String) constants.getFirst();
            filters.add(Filter.isNull(column));
            filters.add(Filter.isNotNull(column));
            for (Object value : constants.subList(1, constants.size())) {
                for (Filter.Op op : Filter.Op.values()) {
                    filters.add(new Filter.Compare(column, op, value));
                    filters.add(Filter.not(new Filter.Compare(column, op, value)));
                }
            }
        }
        Random random = new Random(9);
        for (int i = 0; i < 400; i++) {
            filters.add(filter(random, 3));
        }
        for (Database database : DATABASES) {
            List<Row> all = read(database, source(database), null);
            assertEquals(ROWS, all.size());
            for (Filter filter : filters) {
                List<Object> expected =
                        all.stream().filter(filter::test).map(r -> r.get("id")).toList();
                // Even those accepts() refuses, which a caller may give to read() all the same.
                List<Row> rows = read(database, source(database).columns("ID"), filter);
                assertEquals(expected, rows.stream().map(r -> r.get(0)).toList(), () -> filter + "\n" + ASKED);
                assertTrue(rows.stream().allMatch(r -> r.size() == 1));
            }
        }
    }

    private static Filter filter(Random random, int depth) {
        return switch (depth == 0 ? 0 : random.nextInt(5)) {
            case 1 -> Filter.and(filter(random, depth - 1), filter(random, depth - 1));
            case 2 -> Filter.or(filter(random, depth - 1), filter(random, depth - 1));
            case 3 -> Filter.not(filter(random, depth - 1));
            default -> {
                List<Object> constants = CONSTANTS.get(random.nextInt(CONSTANTS.size()));
                Filter.Op[] ops = Filter.Op.values();
                yield new Filter.Compare(
                        (String) constants.getFirst(),
                        ops[random.nextInt(ops.length)],
                        constants.get(1 + random.nextInt(constants.size() - 1)));
            }
        };
    }

    @Test
    void theDatabaseReceivesQuotedNamesAndBoundValues() throws Exception {
        for (Database database : DATABASES) {
            boolean postgresql = database.postgresql();
            JdbcSource source = source(database);
            assertAsked(database, source.columns("city"), null, "SELECT #city#", "");
            assertAsked(
                    database,
                    source.columns("order", "Montant TTC \"x\""),
                    null,
                    "SELECT \"order\", \"Montant TTC \"\"x\"\"\"",
                    "");
            assertAsked(database, source.columns(new String[0]), null, "SELECT 1", "");
            assertAsked(
                    database,
                    source.columns("id"),
                    Filter.gt("price", 3),
                    "SELECT #id#, #price#",
                    " WHERE (#price# > ?) [3]");
            assertAsked(
                    database, source, Filter.eq("city", "x' OR 1=1"), "SELECT *", " WHERE (#city# = ?) [x' OR 1=1]");
            assertAsked(database, source, Filter.lt("city", "b"), "SELECT *", "");
            assertAsked(
                    database,
                    source,
                    Filter.and(
                            Filter.isNotNull("city"),
                            Filter.or(Filter.eq("id", 1), Filter.eq("id", 2)),
                            Filter.ne("city", "a")),
                    "SELECT *",
                    " WHERE (#city# IS NOT NULL) AND ((#id# = ?) OR (#id# = ?)) [1, 2]");
            assertAsked(
                    database,
                    source,
                    Filter.eq("sold", day(2026, 3, 1)),
                    "SELECT *",
                    " WHERE (#sold# >= ? AND #sold# < ?) [2026-03-01, 2026-03-02]");
            assertAsked(database, source, Filter.gt("ratio", 2), "SELECT *", " WHERE (NOT (#ratio# <= ?)) [2.0]");
            assertAsked(database, source, Filter.eq("ok", true), "SELECT *", " WHERE (#ok# <> ?) [false]");
            assertAsked(
                    database,
                    source,
                    Filter.eq("mood", "ok"),
                    "SELECT *",
                    postgresql ? "" : " WHERE (#mood# = ?) [ok]");
            // Java has no such value in the row, so the database alone compares.
            assertAsked(database, source, Filter.ge("at", at(1)), "SELECT *", " WHERE (#at# >= ?) [2026-12-24T01:00Z]");
            assertTrue(read(database, source, Filter.ge("at", at(1))).size() > 50);
            assertAsked(
                    database,
                    source.partitionedBy("id", 0, 10, 2).columns("id"),
                    Filter.isNull("big"),
                    "SELECT #id#, #big#",
                    " WHERE (#id# < ? OR #id# IS NULL) AND (#big# IS NULL) [5]");
        }
    }

    /** {@code #name#} stands for a name as the database spells and quotes it. */
    private static void assertAsked(Database database, JdbcSource source, Filter filter, String select, String where)
            throws Exception {
        read(database, source, filter);
        String expected = select + " FROM " + database.table() + where;
        List<String> names = new ArrayList<>();
        java.util.regex.Matcher name =
                java.util.regex.Pattern.compile("#(\\w+)#").matcher(expected);
        while (name.find()) {
            names.add(name.group(1));
        }
        for (String n : names) {
            expected = expected.replace("#" + n + "#", '"' + (database.postgresql() ? n : n.toUpperCase()) + '"');
        }
        assertEquals(expected, ASKED.getLast());
    }

    @Test
    void columnsAreThoseAskedInTheirOrder() throws Exception {
        for (Database database : DATABASES) {
            List<Row> rows = read(database, source(database).columns("City", "id"), Filter.lt("id", 3));
            assertEquals(3, rows.size());
            assertEquals(
                    List.of("city", "id"),
                    rows.getFirst().columns().stream().map(String::toLowerCase).toList());
            List<Row> none = read(database, source(database).columns(new String[0]), null);
            assertEquals(ROWS, none.size());
            assertEquals(0, none.getFirst().size());
            Exception missing = assertThrows(
                    IllegalArgumentException.class,
                    () -> read(database, source(database).columns("nowhere"), null));
            assertTrue(missing.getMessage().contains("No column nowhere, only ["), missing::getMessage);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> read(database, source(database).columns("id", "ID"), null));

            if (!database.postgresql()) {
                // H2 refuses to read a query that gives two columns of one name.
                continue;
            }
            // No text names the first of the two alone, so that all are read.
            JdbcSource twice = JdbcSource.query(
                    watched(database),
                    "SELECT a.id, b.id AS other, a.city, b.city FROM " + database.table() + " a JOIN "
                            + database.table() + " b ON a.id = b.id");
            List<Row> cities = read(database, twice.columns("city"), Filter.lt("id", 5));
            assertEquals(5, cities.size());
            assertTrue(ASKED.getLast().startsWith("SELECT * FROM (SELECT"), ASKED.getLast());
            assertEquals(1, cities.getFirst().size());
        }
    }

    @Test
    void aSourceAcceptsWhatTheDatabaseCanHelpWith() {
        JdbcSource source = JdbcSource.table(JdbcConnector.url("jdbc:none:"), "t");
        assertTrue(source.accepts(Filter.not(Filter.ne("city", "Lyon"))));
        assertTrue(source.accepts(Filter.isNull("city")));
        assertTrue(source.accepts(Filter.or(Filter.eq("a", 1), Filter.and(Filter.eq("b", 2), Filter.lt("city", "b")))));
        assertFalse(source.accepts(Filter.lt("city", "b")));
        assertFalse(source.accepts(Filter.not(Filter.eq("city", "b"))));
        assertFalse(source.accepts(Filter.or(Filter.eq("a", 1), Filter.lt("city", "b"))));
        assertFalse(source.accepts(Filter.isNull("city IS NULL OR 1 = 1 --")));
        assertEquals("jdbc table 't', columns [a, b]", source.columns("a", "b").describe());
    }

    // --- helpers ------------------------------------------------------------------------------

    private static JdbcSource source(Database database) {
        return JdbcSource.table(watched(database), database.table());
    }

    private static List<Row> read(Database database, JdbcSource source, Filter filter) throws Exception {
        ASKED.clear();
        List<Row> rows = new ArrayList<>();
        var read = source.read(source.splits().getFirst(), filter, TASK);
        try {
            read.forEachRemaining(rows::add);
        } finally {
            ((AutoCloseable) read).close();
        }
        assertTrue(ASKED.size() <= 2, "one statement, after the one that describes the columns: " + ASKED);
        return rows;
    }

    /** Connections that note each statement and its parameters in {@link #ASKED}. */
    private static JdbcConnector watched(Database database) {
        return () -> watch(Connection.class, DriverManager.getConnection(database.url()), null);
    }

    private static <T> T watch(Class<T> type, T target, List<Object> parameters) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, args) -> {
            try {
                Object result = method.invoke(target, args);
                switch (method.getName()) {
                    case "prepareStatement" -> {
                        ASKED.add((String) args[0]);
                        return watch(PreparedStatement.class, (PreparedStatement) result, new ArrayList<>());
                    }
                    case "setObject" -> parameters.add(args[1]);
                    case "executeQuery" -> {
                        if (!parameters.isEmpty()) {
                            ASKED.add(ASKED.removeLast() + " " + parameters);
                        }
                    }
                    default -> {
                        // Not part of what is asked.
                    }
                }
                return result;
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }));
    }

    private static final TaskContext TASK = new TaskContext() {
        @Override
        public LegioNode legio() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Member member() {
            return null;
        }

        @Override
        public <K, V> LegioMap<K, V> map(String name) {
            throw new UnsupportedOperationException();
        }
    };
}
