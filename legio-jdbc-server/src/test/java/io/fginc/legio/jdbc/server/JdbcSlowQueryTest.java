package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.io.InvalidObjectException;
import java.io.Serializable;
import java.net.InetSocketAddress;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.calcite.avatica.Meta.ConnectionHandle;
import org.apache.calcite.avatica.Meta.Frame;
import org.apache.calcite.avatica.remote.AvaticaRuntimeException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Queries that compute for longer than an idle cursor lives, seen by a JDBC client. */
@Timeout(90)
class JdbcSlowQueryTest {
    private static final String QUERY = "SELECT COUNT(*) AS n, SUM(amount) AS total FROM slow_rows";
    private static final long IDLE_MILLIS = 2000;
    private static final ReadCursor.Limits LIMITS =
            new ReadCursor.Limits(TimeUnit.MILLISECONDS.toNanos(IDLE_MILLIS), TimeUnit.MILLISECONDS.toNanos(250));

    private static LegioNode node;
    private static JdbcServer server;
    private static volatile CountDownLatch gate;
    private static volatile boolean broken;

    /** A column value that a task reads only once the gate is open. */
    private static final class Slow implements Serializable {
        private static final long serialVersionUID = 1L;
        private final int value;

        private Slow(int value) {
            this.value = value;
        }

        private Object readResolve() throws InvalidObjectException {
            try {
                if (!gate.await(80, TimeUnit.SECONDS)) throw new InvalidObjectException("closed gate");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new InvalidObjectException("interrupted");
            }
            if (broken) throw new InvalidObjectException("broken");
            return value;
        }
    }

    @BeforeAll
    static void start() throws Exception {
        gate = new CountDownLatch(0);
        node = JdbcDemo.member("jdbc-slow-" + UUID.randomUUID(), TestPorts.free(1)[0]);
        SqlMaps.of(node).declare("slow_rows", SqlSchema.of(new SqlColumn("amount", SqlType.INTEGER)));
        var rows = node.<Integer, Row>memberMap("slow_rows");
        for (int i = 1; i <= 3; i++) rows.put(i, Row.of(List.of("amount"), new Slow(i)));
        server = JdbcServer.on(node)
                .bind(new InetSocketAddress("127.0.0.1", 0))
                .localTables("slow_rows")
                .limits(LIMITS)
                .start();
    }

    @AfterAll
    static void stop() {
        gate.countDown();
        server.close();
        node.close();
    }

    @BeforeEach
    void closeGate() {
        gate = new CountDownLatch(1);
        broken = false;
    }

    private static Connection connect() throws SQLException {
        return DriverManager.getConnection(
                "jdbc:legio://127.0.0.1:" + server.address().getPort());
    }

    private interface Action {
        void run() throws Exception;
    }

    private static void later(long millis, Action action) {
        Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(millis);
                action.run();
            } catch (Exception failure) {
                throw new IllegalStateException(failure);
            }
        });
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail("Condition not reached");
            Thread.sleep(20);
        }
    }

    private static boolean idle() {
        return Datasets.on(node).jobs().stream().noneMatch(job -> job.status() == DatasetJob.Status.RUNNING);
    }

    private static void checkTotal(Statement statement) throws SQLException {
        try (var rows = statement.executeQuery(QUERY)) {
            assertTrue(rows.next());
            assertEquals(3, rows.getLong("n"));
            assertEquals(6, rows.getLong("total"));
            assertFalse(rows.next());
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "jdbc:legio://127.0.0.1:%d",
                "jdbc:avatica:remote:url=http://127.0.0.1:%d/avatica;serialization=protobuf"
            })
    void aLongAggregateAnswersHoweverLongItComputes(String url) throws Exception {
        try (var connection = DriverManager.getConnection(
                        url.formatted(server.address().getPort()));
                var statement = connection.createStatement();
                var prepared = connection.prepareStatement(QUERY)) {
            var open = gate;
            later(2 * IDLE_MILLIS + 500, open::countDown);
            checkTotal(statement);
            closeGate();
            open = gate;
            later(2 * IDLE_MILLIS + 500, open::countDown);
            try (var rows = prepared.executeQuery()) {
                assertTrue(rows.next());
                assertEquals(6, rows.getLong("total"));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cancelEndsTheWaitAndTheJob(boolean early) throws Exception {
        try (var connection = connect();
                var statement = connection.createStatement()) {
            // Early: the server still holds the first request. Late: the driver asks again and again.
            later(early ? 0 : IDLE_MILLIS, () -> {
                await(() -> !idle());
                statement.cancel();
            });
            var failure = assertThrows(SQLException.class, () -> statement.executeQuery(QUERY));
            assertEquals("57014", failure.getSQLState());
            await(JdbcSlowQueryTest::idle);
            gate.countDown();
            try (var next = connection.createStatement()) {
                checkTotal(next);
            }
        }
    }

    @Test
    void theQueryTimeoutEndsTheWaitAndTheJob() throws Exception {
        try (var connection = connect();
                var statement = connection.prepareStatement(QUERY)) {
            statement.setQueryTimeout(1);
            long start = System.nanoTime();
            var failure = assertThrows(SQLException.class, statement::executeQuery);
            long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertInstanceOf(SQLTimeoutException.class, failure);
            assertEquals("HYT00", failure.getSQLState());
            assertTrue(elapsed >= 900, () -> elapsed + " ms");
            await(JdbcSlowQueryTest::idle);
        }
    }

    @Test
    void aTimeoutThatIsNotReachedChangesNothingAndAnIdleCancelIsIgnored() throws Exception {
        gate.countDown();
        try (var connection = connect();
                var statement = connection.createStatement()) {
            statement.setQueryTimeout(30);
            statement.cancel();
            checkTotal(statement);
            statement.cancel();
            checkTotal(statement);
        }
    }

    @Test
    void closingTheConnectionEndsTheWaitAndTheJob() throws Exception {
        try (var connection = connect();
                var statement = connection.createStatement()) {
            later(500, connection::close);
            assertThrows(SQLException.class, () -> statement.executeQuery(QUERY));
            await(JdbcSlowQueryTest::idle);
        }
    }

    @Test
    void aFailedJobEndsTheWaitWithItsError() throws Exception {
        try (var connection = connect();
                var statement = connection.createStatement()) {
            broken = true;
            var open = gate;
            later(IDLE_MILLIS + 500, open::countDown);
            var failure = assertThrows(SQLException.class, () -> statement.executeQuery(QUERY));
            assertEquals("HY000", failure.getSQLState());
        }
    }

    @Test
    void anAbandonedQueryReleasesItsJobAndItsPlace() throws Exception {
        var schema = SqlMaps.of(node).definition("slow_rows").orElseThrow().schema();
        try (var meta = new ReadMeta(node, () -> Map.of("slow_rows", schema), 10, Set.of(), Set.of(), LIMITS)) {
            var session = new ConnectionHandle("gone");
            meta.openConnection(session, Map.of());
            // As many cursors as one reader can hold, left after their first answer.
            for (int i = 0; i < 16; i++) assertFalse(firstAnswer(meta, session).done);
            var refused = assertThrows(AvaticaRuntimeException.class, () -> firstAnswer(meta, session));
            assertEquals("53000", refused.getSqlState());
            assertFalse(idle());
            meta.purge(System.nanoTime() + LIMITS.idle());
            await(JdbcSlowQueryTest::idle);
            assertFalse(firstAnswer(meta, session).done);
        }
    }

    private static Frame firstAnswer(ReadMeta meta, ConnectionHandle session) {
        return meta.execute(meta.prepare(session, QUERY, -1), List.of(), 1)
                .resultSets
                .getFirst()
                .firstFrame;
    }
}
