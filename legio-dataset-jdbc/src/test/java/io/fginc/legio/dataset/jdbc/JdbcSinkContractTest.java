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
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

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
        try (Statement s = keep.createStatement()) {
            s.executeUpdate("CREATE TABLE visits (id BIGINT, city VARCHAR(20))");
        }
        JdbcConnector interrupted = () -> interrupted(db.connect(), interruptions);
        return new Destination() {
            @Override
            public DataSink<Row> sink() {
                return JdbcSink.into(interrupted, "visits").batchSize(2);
            }

            @Override
            public List<Row> rows() throws SQLException {
                List<Row> rows = new ArrayList<>();
                try (Statement s = keep.createStatement();
                        ResultSet r = s.executeQuery("SELECT id, city FROM visits")) {
                    while (r.next()) {
                        rows.add(Row.of(List.of("id", "city"), r.getLong(1), r.getString(2)));
                    }
                }
                return rows;
            }
        };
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
}
