package io.fginc.legio.dataset.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.testing.DataSinkContract;
import io.fginc.legio.dataset.testing.Interruptions;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** The contract on H2, in memory; on PostgreSQL too when {@code LEGIO_TEST_POSTGRESQL} is set, as in {@link JdbcFilterTest}. */
class JdbcSinkContractTest extends DataSinkContract {

    private final List<Connection> open = new ArrayList<>();

    @AfterEach
    void dropDatabases() throws SQLException {
        for (Connection connection : open) {
            connection.close();
        }
    }

    @Override
    protected Destination destination(Interruptions interruptions) throws Exception {
        // The database lives as long as this connection.
        JdbcConnector db = JdbcConnector.url("jdbc:h2:mem:contract-" + UUID.randomUUID());
        Connection keep = db.connect();
        open.add(keep);
        return in(db, keep, "", interruptions);
    }

    /** A new table in {@code schema}, empty or ending with a dot, read back by {@code keep}. */
    private static Destination in(JdbcConnector db, Connection keep, String schema, Interruptions interruptions)
            throws SQLException {
        String table = schema + "visits";
        try (Statement s = keep.createStatement()) {
            s.executeUpdate("CREATE TABLE " + table + " (id BIGINT, city VARCHAR(20))");
        }
        JdbcConnector interrupted = () -> interrupted(db.connect(), interruptions);
        return new Destination() {
            @Override
            public DataSink<Row> sink() {
                return JdbcSink.into(interrupted, table)
                        .commitTable(schema + "legio_commits")
                        .batchSize(2);
            }

            @Override
            public List<Row> rows() throws SQLException {
                List<Row> rows = new ArrayList<>();
                try (Statement s = keep.createStatement();
                        ResultSet r = s.executeQuery("SELECT id, city FROM " + table)) {
                    while (r.next()) {
                        rows.add(Row.of(List.of("id", "city"), r.getLong(1), r.getString(2)));
                    }
                }
                return rows;
            }
        };
    }

    @Nested
    @EnabledIfEnvironmentVariable(named = "LEGIO_TEST_POSTGRESQL", matches = ".+")
    class OnPostgresql extends DataSinkContract {

        private final JdbcConnector db = JdbcConnector.url(System.getenv("LEGIO_TEST_POSTGRESQL"));
        private final List<String> schemas = new ArrayList<>();
        private Connection keep;

        @Override
        protected Destination destination(Interruptions interruptions) throws Exception {
            if (keep == null) {
                keep = db.connect();
            }
            String schema = "contract_" + UUID.randomUUID().toString().replace('-', '_');
            try (Statement s = keep.createStatement()) {
                s.executeUpdate("CREATE SCHEMA " + schema);
            }
            schemas.add(schema);
            return in(db, keep, schema + ".", interruptions);
        }

        @AfterEach
        void dropSchemas() throws SQLException {
            try (Connection connection = keep;
                    Statement s = connection.createStatement()) {
                for (String schema : schemas) {
                    s.executeUpdate("DROP SCHEMA " + schema + " CASCADE");
                }
            }
        }
    }

    /**
     * {@code real}, cut by {@code interruptions}: each statement prepared and each commit counts as an effect,
     * so that a stop also falls inside a transaction, which the database then rolls back.
     */
    private static Connection interrupted(Connection real, Interruptions interruptions) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                    if (method.getName().equals("close")) {
                        if (!real.isClosed() && !real.getAutoCommit()) {
                            real.rollback();
                        }
                        real.close();
                        return null;
                    }
                    interruptions.access();
                    try {
                        Object result = method.invoke(real, args);
                        if (method.getName().equals("commit")
                                || method.getName().equals("createStatement")
                                || method.getName().equals("prepareStatement")) {
                            interruptions.effect(message -> new SQLException(message, "08007"));
                        }
                        return result;
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    @Test
    void theSameIdForAnotherTableIsRefused() throws Exception {
        JdbcConnector db = JdbcConnector.url("jdbc:h2:mem:tables-" + UUID.randomUUID());
        try (Connection keep = db.connect();
                Statement s = keep.createStatement()) {
            s.executeUpdate("CREATE TABLE one (id BIGINT)");
            s.executeUpdate("CREATE TABLE two (id BIGINT)");
            JdbcSink.into(db, "one").prepare("run-7", 2);
            JdbcSink.into(db, "ONE").prepare("run-7", 2);
            assertThrows(
                    IllegalStateException.class, () -> JdbcSink.into(db, "two").prepare("run-7", 2));
            JdbcSink.into(db, "two").commitTable("two_commits").prepare("run-7", 2);
            try (ResultSet r = s.executeQuery("SELECT COUNT(*), SUM(row_count) FROM legio_commits")) {
                r.next();
                assertEquals(1, r.getInt(1), "one line for the export");
                assertEquals(0, r.getInt(2), "not a count of rows");
            }
        }
    }

    @Test
    void anErrorWhileComputingTheRowsKeepsNothing() throws Exception {
        JdbcConnector db = JdbcConnector.url("jdbc:h2:mem:errors-" + UUID.randomUUID());
        try (Connection keep = db.connect();
                Statement s = keep.createStatement()) {
            s.executeUpdate("CREATE TABLE visits (id BIGINT)");
            // JDBC leaves to the driver what closing does with an open transaction: this one keeps it.
            JdbcSink sink = JdbcSink.into(() -> committingOnClose(db.connect()), "visits")
                    .batchSize(1);
            sink.prepare("run-7", 1);
            List<Row> rows = List.of(Row.of(List.of("id"), 1L), Row.of(List.of("id"), 2L));
            Iterator<Row> failing = rows.stream()
                    .peek(row -> {
                        if (row.get("id").equals(2L)) {
                            throw new NoClassDefFoundError("app/Missing");
                        }
                    })
                    .iterator();
            assertThrows(NoClassDefFoundError.class, () -> sink.write("run-7", 0, failing, task()));
            assertEquals(0, visits(s), "after the error");
            sink.write("run-7", 0, rows.iterator(), task());
            assertEquals(2, visits(s), "after the next attempt");
        }
    }

    private static int visits(Statement s) throws SQLException {
        try (ResultSet r = s.executeQuery("SELECT COUNT(*) FROM visits")) {
            r.next();
            return r.getInt(1);
        }
    }

    private static Connection committingOnClose(Connection real) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                    if (method.getName().equals("close") && !real.isClosed() && !real.getAutoCommit()) {
                        real.commit();
                    }
                    try {
                        return method.invoke(real, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }
}
