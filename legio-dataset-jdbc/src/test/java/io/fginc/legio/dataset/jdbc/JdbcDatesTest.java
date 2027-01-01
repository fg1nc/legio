package io.fginc.legio.dataset.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.TimeZone;
import java.util.UUID;
import org.h2.util.DateTimeUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Dates and time stamps read and written as the database holds them, whatever their year and the zone of the JVM.
 *
 * <p>On H2, in memory. On PostgreSQL too when {@code LEGIO_TEST_POSTGRESQL} holds the JDBC URL of a database, as in
 * {@link JdbcFilterTest}. The tables are temporary there.
 */
class JdbcDatesTest {

    /** No date, both calendars, the days between them, offsets before standard time, a day some zones skipped. */
    private static final List<String> DAYS = Arrays.asList(
            "0001-01-01",
            "1000-06-15",
            "1582-10-04",
            "1582-10-10",
            "1582-10-15",
            null,
            "1850-01-01",
            "1899-12-31",
            "1900-01-01",
            "1970-01-01",
            "2011-12-30",
            "2026-12-31",
            "9999-12-31");

    private static final TimeZone ZONE = TimeZone.getDefault();

    @AfterEach
    void restoreTheZone() {
        zone(ZONE);
    }

    private static void zone(TimeZone zone) {
        TimeZone.setDefault(zone);
        DateTimeUtils.resetCalendar(); // H2 keeps the first zone it sees
    }

    /** Runs {@code test} on a connection to each database, whose table {@code days} holds {@link #DAYS}. */
    private static void onEachDatabase(Checked test) throws Exception {
        List<String> urls = new ArrayList<>(List.of("jdbc:h2:mem:" + UUID.randomUUID()));
        if (System.getenv("LEGIO_TEST_POSTGRESQL") != null) {
            urls.add(System.getenv("LEGIO_TEST_POSTGRESQL"));
        }
        for (String url : urls) {
            try (Connection connection = DriverManager.getConnection(url);
                    Statement statement = connection.createStatement()) {
                for (String table : List.of("days", "copy")) {
                    statement.execute("CREATE TEMPORARY TABLE " + table + " (n INT, d DATE, t TIMESTAMP)");
                }
                statement.execute("CREATE TEMPORARY TABLE marks (write_id VARCHAR(128), part INT, row_count BIGINT)");
                for (int i = 0; i < DAYS.size(); i++) {
                    String day = DAYS.get(i);
                    statement.execute("INSERT INTO days VALUES (" + i + ", "
                            + (day == null ? "NULL, NULL" : "DATE '" + day + "', TIMESTAMP '" + day + " 12:30:15'")
                            + ")");
                }
                test.accept(connection);
            }
        }
    }

    private interface Checked {
        void accept(Connection connection) throws Exception;
    }

    @ParameterizedTest
    @ValueSource(strings = {"UTC", "Europe/Paris", "America/New_York", "Pacific/Apia", "Asia/Manila"})
    void datesAreThoseOfTheDatabase(String zone) throws Exception {
        zone(TimeZone.getTimeZone(zone));
        onEachDatabase(connection -> {
            JdbcSource days = JdbcSource.table(kept(connection, null), "days");
            List<Row> rows = read(days, null);
            assertEquals(DAYS, rows.stream().map(r -> text(r.get("d"))).toList());
            assertEquals(LocalDate.class, rows.getFirst().get("d").getClass());

            // What is read is written as it is, and the database finds the same values.
            JdbcSink.into(kept(connection, null), "copy")
                    .commitTable("marks")
                    .write("copy", 0, read(days.columns("n", "d"), null).iterator(), TASK);
            try (Statement statement = connection.createStatement();
                    ResultSet same = statement.executeQuery(
                            "SELECT COUNT(*) FROM days JOIN copy ON days.n = copy.n AND days.d = copy.d")) {
                same.next();
                assertEquals(DAYS.size() - 1, same.getInt(1));
            }

            LocalDate limit = LocalDate.of(1850, 1, 1);
            for (Filter filter : List.of(
                    Filter.eq("d", LocalDate.of(1, 1, 1)),
                    Filter.lt("d", LocalDate.of(1582, 10, 10)),
                    Filter.lt("d", limit),
                    Filter.eq("d", limit),
                    Filter.ge("d", limit),
                    Filter.isNull("d"))) {
                assertEquals(
                        rows.stream().filter(filter::test).map(r -> r.get("n")).toList(),
                        read(days, filter).stream().map(r -> r.get("n")).toList(),
                        filter::toString);
            }
            assertEquals(
                    4, read(days, Filter.lt("d", LocalDate.of(1582, 10, 15))).size());
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"UTC", "Europe/Paris", "America/New_York", "Asia/Manila"})
    void timestampsAreThoseOfTheDatabase(String zone) throws Exception {
        zone(TimeZone.getTimeZone(zone));
        onEachDatabase(connection -> assertEquals(
                DAYS.stream().map(d -> d == null ? null : d + "T12:30:15").toList(),
                read(JdbcSource.table(kept(connection, null), "days"), null).stream()
                        .map(r -> text(r.get("t")))
                        .toList()));
    }

    /** A recent time stamp is the one of {@code java.sql}, which some drivers move to the zone of the member. */
    @Test
    void recentTimestampsAreNotAskedAsLocalOnes() throws Exception {
        onEachDatabase(connection -> {
            List<Class<?>> asked = new ArrayList<>();
            JdbcConnector db = kept(connection, type -> {
                asked.add(type);
                return null;
            });
            LocalDateTime recent = LocalDateTime.of(2026, 12, 31, 12, 30, 15);
            List<Row> rows = read(JdbcSource.query(db, "SELECT t FROM days WHERE n = 11"), null);
            assertEquals(recent, rows.getFirst().get("t"));
            assertEquals(List.of(), asked);
        });
    }

    /** Recent dates stay right, and the read goes on. */
    @Test
    void aDriverWithoutJavaTimeIsAskedOncePerColumn() throws Exception {
        List<Throwable> refusals = List.of(
                new SQLFeatureNotSupportedException("getObject"),
                new UnsupportedOperationException("getObject"),
                new AbstractMethodError("getObject"));
        for (Throwable refusal : refusals) {
            onEachDatabase(connection -> {
                List<Class<?>> asked = new ArrayList<>();
                JdbcConnector db = kept(connection, type -> {
                    asked.add(type);
                    return refusal;
                });
                List<Row> rows = read(JdbcSource.query(db, "SELECT * FROM days ORDER BY n DESC"), null);
                assertEquals(DAYS.size(), rows.size());
                assertEquals(
                        List.of("9999-12-31", "2026-12-31", "2011-12-30", "1970-01-01"),
                        rows.stream().limit(4).map(r -> text(r.get("d"))).toList());
                assertEquals("9999-12-31T12:30:15", text(rows.getFirst().get("t")));
                assertEquals(List.of(LocalDate.class, LocalDateTime.class), asked);
            });
        }
    }

    // --- helpers ------------------------------------------------------------------------------

    private static String text(Object value) {
        return value == null ? null : value.toString();
    }

    private static List<Row> read(JdbcSource source, Filter filter) throws Exception {
        List<Row> rows = new ArrayList<>();
        var read = source.read(source.splits().getFirst(), filter, TASK);
        try {
            read.forEachRemaining(rows::add);
        } finally {
            ((AutoCloseable) read).close();
        }
        return rows;
    }

    /** What a driver throws when it is asked for a value of this type, {@code null} to give it. */
    private interface Refusal {
        Throwable of(Class<?> type);
    }

    /** {@code connection}, which stays open as its tables go with it. */
    private static JdbcConnector kept(Connection connection, Refusal refusal) {
        return () -> wrapped(Connection.class, connection, refusal);
    }

    private static <T> T wrapped(Class<T> type, T target, Refusal refusal) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, args) -> {
            if (type == Connection.class && method.getName().equals("close")) {
                return null;
            }
            if (refusal != null
                    && method.getName().equals("getObject")
                    && args.length == 2
                    && args[1] instanceof Class<?> wanted) {
                Throwable refused = refusal.of(wanted);
                if (refused != null) {
                    throw refused;
                }
            }
            try {
                return switch (method.invoke(target, args)) {
                    case PreparedStatement s -> wrapped(PreparedStatement.class, s, refusal);
                    case ResultSet r -> wrapped(ResultSet.class, r, refusal);
                    case null -> null;
                    case Object result -> result;
                };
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
