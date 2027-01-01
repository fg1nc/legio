package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.Authenticator;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpPrincipal;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.net.InetSocketAddress;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The sign-in and the audit of an application that embeds the service. */
@Timeout(60)
class JdbcAuditTest {
    private static LegioNode node;

    private final List<JdbcOperation> operations = new CopyOnWriteArrayList<>();

    @BeforeAll
    static void start() throws Exception {
        node = JdbcDemo.member("jdbc-audit-" + UUID.randomUUID(), TestPorts.free(1)[0]);
        node.<Integer, Row>memberMap("orders").put(42, Row.of(List.of("id"), 42));
        SqlMaps.of(node).declare("orders", SqlSchema.of(new SqlColumn("id", SqlType.INTEGER)));
    }

    @AfterAll
    static void stop() {
        node.close();
    }

    private static JdbcServer.Builder builder() {
        return JdbcServer.on(node).bind(new InetSocketAddress("127.0.0.1", 0));
    }

    private static String url(JdbcServer server) {
        return "jdbc:legio://127.0.0.1:" + server.address().getPort();
    }

    /** Lets everyone in who sends something, under one name. */
    private static final class Anyone extends Authenticator {
        @Override
        public Result authenticate(HttpExchange exchange) {
            return exchange.getRequestHeaders().containsKey("Authorization")
                    ? new Success(new HttpPrincipal("guest", "test"))
                    : new Failure(401);
        }
    }

    private record ReadOnly() implements JdbcRights {
        @Override
        public boolean read(String map) {
            return true;
        }

        @Override
        public boolean write(String map) {
            return false;
        }
    }

    @Test
    void namesTheCallerTheTablesAndTheOutcome() throws Exception {
        try (var server = builder().localTables("orders").audit(operations::add).start();
                var c = DriverManager.getConnection(url(server));
                var s = c.createStatement()) {
            try (var rows = s.executeQuery("SELECT id FROM orders")) {
                assertTrue(rows.next());
            }
            var read = operations.getLast();
            assertEquals(Optional.of(""), read.caller());
            assertEquals(JdbcOperation.Kind.READ, read.kind());
            assertEquals(List.of("orders"), read.tables());
            assertEquals(JdbcOperation.Outcome.ACCEPTED, read.outcome());
            assertTrue(read.source().isLoopbackAddress());
            assertThrows(SQLException.class, () -> s.executeUpdate("DELETE FROM orders WHERE id = 42"));
            var refused = operations.getLast();
            assertEquals(JdbcOperation.Kind.WRITE, refused.kind());
            assertEquals(List.of("orders"), refused.tables());
            assertEquals(JdbcOperation.Outcome.REFUSED, refused.outcome());
            assertEquals(500, refused.status());
        }
    }

    @Test
    void aFailingListenerLeavesTheCallerWithoutAnswer() throws Exception {
        try (var server = builder()
                        .localTables("orders")
                        .writableTables("", "notes")
                        .audit(operation -> {
                            if (operation.kind() == JdbcOperation.Kind.CREATE) throw new IllegalStateException();
                        })
                        .start();
                var c = DriverManager.getConnection(url(server));
                var s = c.createStatement()) {
            var lost = assertThrows(
                    SQLException.class, () -> s.executeUpdate("CREATE TABLE notes (id BIGINT PRIMARY KEY)"));
            assertEquals("40003", lost.getSQLState());
        }
    }

    @Test
    void aSignedInCallerKeepsItsSessionsAndReplacesNoReader() throws Exception {
        var idle = TimeUnit.MILLISECONDS.toNanos(200);
        try (var server = builder()
                .reader("desk", "secret-test-only-123456"::equals, "orders")
                .signIn(new Anyone(), principal -> new ReadOnly())
                .limits(new ReadCursor.Limits(idle, idle))
                .audit(operations::add)
                .start()) {
            try (var c = DriverManager.getConnection(url(server), "someone", "anything");
                    var s = c.createStatement()) {
                // Several purges pass while the session is open.
                Thread.sleep(300);
                try (var rows = s.executeQuery("SELECT id FROM orders")) {
                    assertTrue(rows.next());
                }
                assertEquals(Optional.of("guest"), operations.getLast().caller());
            }
            DriverManager.getConnection(url(server), "desk", "secret-test-only-123456")
                    .close();
            assertEquals(Optional.of("desk"), operations.getLast().caller());
            assertThrows(
                    SQLException.class,
                    () -> DriverManager.getConnection(url(server)).close());
            for (int i = 0; i < 500 && operations.getLast().caller().isPresent(); i++) Thread.sleep(10);
            assertTrue(operations.getLast().caller().isEmpty());
            assertEquals(JdbcOperation.Kind.CONNECT, operations.getLast().kind());
            assertEquals(401, operations.getLast().status());
        }
        assertThrows(
                IllegalStateException.class,
                () -> builder()
                        .localTables("orders")
                        .signIn(new Anyone(), principal -> new ReadOnly())
                        .start());
        assertFalse(operations.isEmpty());
    }
}
