package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.sql.LegioSql;
import io.fginc.legio.sql.SqlMaps;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class JdbcServerTest {
    private LegioNode a;
    private LegioNode b;
    private JdbcServer server;

    @BeforeAll
    void setup() throws Exception {
        var ports = TestPorts.free(2);
        String cluster = "jdbc-" + UUID.randomUUID();
        a = JdbcDemo.member(cluster, ports[0]);
        b = JdbcDemo.member(cluster, ports[1], "127.0.0.1:" + ports[0]);
        JdbcDemo.populate(a, b);
        server = builder().localTables("orders", "samples").start();
    }

    private JdbcServer.Builder builder() {
        return JdbcServer.on(a).bind(new InetSocketAddress("127.0.0.1", 0));
    }

    private static String url(JdbcServer endpoint) {
        return "jdbc:legio://127.0.0.1:" + endpoint.address().getPort();
    }

    @AfterAll
    void shutdown() {
        if (server != null) server.close();
        if (b != null) b.close();
        if (a != null) a.close();
    }

    private static List<String> tables(Connection c) throws SQLException {
        var names = new ArrayList<String>();
        try (var rows = c.getMetaData().getTables(null, null, "%", new String[] {"TABLE"})) {
            while (rows.next()) names.add(rows.getString("TABLE_NAME"));
        }
        return names;
    }

    @Test
    void answersJdbcValidationQueriesWithoutPublishingData() throws Exception {
        try (var empty = builder().localTables("undeclared").start();
                var c = DriverManager.getConnection(url(empty));
                var st = c.createStatement()) {
            assertTrue(tables(c).isEmpty());
            try (var rows = st.executeQuery("SELECT 'keep alive'")) {
                assertTrue(rows.next());
                assertEquals("keep alive", rows.getString(1));
                assertFalse(rows.next());
            }
            try (var prepared = c.prepareStatement(" select  1; ");
                    var rows = prepared.executeQuery()) {
                assertTrue(rows.next());
                assertEquals(1, rows.getInt(1));
                assertFalse(rows.next());
            }
            for (String invalid : List.of(
                    "SELECT 1; DELETE FROM orders",
                    "SELECT 'keep alive' FROM orders",
                    "SELECT 1 FROM orders",
                    "SELECT 'keep alive'; SELECT 1")) {
                assertThrows(SQLException.class, () -> st.execute(invalid));
                assertThrows(SQLException.class, () -> c.prepareStatement(invalid));
            }
        }
    }

    @Test
    void exposesMetadataAndDistributedAggregates() throws SQLException {
        try (var c = DriverManager.getConnection(url(server));
                var st = c.createStatement()) {
            assertTrue(c.isReadOnly());
            assertTrue(c.getMetaData().isReadOnly());
            assertEquals(List.of("orders", "samples"), tables(c));
            var columns = new ArrayList<String>();
            try (var rows = c.getMetaData().getColumns(null, null, "orders", "%")) {
                while (rows.next()) columns.add(rows.getString("COLUMN_NAME") + " " + rows.getString("TYPE_NAME"));
            }
            assertEquals(List.of("id INTEGER", "city VARCHAR", "amount BIGINT"), columns);
            var totals = new HashMap<String, BigDecimal>();
            var javaSql = LegioSql.on(Datasets.on(a))
                    .withMap("orders", SqlMaps.of(a).schema("orders").orElseThrow(), "orders");
            String sql = "SELECT city, SUM(amount) AS total FROM orders GROUP BY city";
            var direct = new HashMap<String, BigDecimal>();
            for (var row : javaSql.query(sql).rows().collect()) {
                direct.put(
                        (String) row.values().get(0), (BigDecimal) row.values().get(1));
            }
            try (var rows = st.executeQuery(sql)) {
                while (rows.next()) totals.put(rows.getString(1), rows.getBigDecimal(2));
            }
            assertEquals(direct, totals);
            assertEquals(
                    Map.of(
                            "Lyon",
                            BigDecimal.valueOf(245),
                            "Paris",
                            BigDecimal.valueOf(200),
                            "Nantes",
                            BigDecimal.valueOf(65)),
                    totals);
            try (var rows = st.executeQuery(
                    "SELECT o.city, s.label FROM orders o JOIN samples s ON o.id = s.id WHERE o.id = 2")) {
                assertTrue(rows.next());
                assertEquals("Paris", rows.getString(1));
                assertEquals("test-2", rows.getString(2));
                assertFalse(rows.next());
            }
        }
    }

    @Test
    void pagesWithoutDuplicatesAndHonorsClientLimit() throws SQLException {
        try (var c = DriverManager.getConnection(url(server));
                var st = c.createStatement()) {
            st.setFetchSize(37);
            var ids = new HashSet<Integer>();
            try (var rows = st.executeQuery("SELECT id, label FROM samples")) {
                while (rows.next()) {
                    int id = rows.getInt(1);
                    assertTrue(ids.add(id));
                    rows.getString(2);
                    assertEquals(id == 1, rows.wasNull());
                }
            }
            assertEquals(300, ids.size());
            st.setMaxRows(4);
            try (var rows = st.executeQuery("SELECT * FROM samples")) {
                int count = 0;
                while (rows.next()) count++;
                assertEquals(4, count);
            }
        }
    }

    @Test
    void rebindsTypedParametersWithoutInterpretingTextAsSql() throws SQLException {
        try (var c = DriverManager.getConnection(url(server));
                var st = c.prepareStatement("SELECT id FROM orders WHERE city = ? AND amount > ?")) {
            assertEquals(Types.VARCHAR, st.getParameterMetaData().getParameterType(1));
            assertEquals(Types.BIGINT, st.getParameterMetaData().getParameterType(2));
            st.setString(1, "Lyon");
            st.setLong(2, 100);
            try (var rows = st.executeQuery()) {
                assertTrue(rows.next());
                assertEquals(1, rows.getInt(1));
                assertFalse(rows.next());
            }
            st.setString(1, "Lyon' OR city = 'Paris");
            try (var rows = st.executeQuery()) {
                assertFalse(rows.next());
            }
            st.setNull(1, Types.VARCHAR);
            try (var rows = st.executeQuery()) {
                assertFalse(rows.next());
            }
        }
    }

    @Test
    void serverEnforcesReadOnlyEvenWithStockAvatica() throws SQLException {
        var raw = "jdbc:avatica:remote:url=http://127.0.0.1:" + server.address().getPort()
                + "/avatica;serialization=protobuf";
        for (String jdbc : List.of(raw, url(server))) {
            try (var c = DriverManager.getConnection(jdbc);
                    var st = c.createStatement()) {
                for (String text : List.of(
                        "DELETE FROM orders",
                        "DROP TABLE orders",
                        "UPDATE orders SET amount = 0",
                        "CREATE TABLE t(id INTEGER)",
                        "INSERT INTO orders VALUES (7,'Paris',0)",
                        "SELECT * FROM orders; DELETE FROM orders")) {
                    var error = assertThrows(SQLException.class, () -> st.execute(text));
                    assertEquals("42000", error.getSQLState());
                    assertTrue(error.getMessage().contains("Only SELECT"), error::getMessage);
                }
                try (var rows = st.executeQuery("SELECT COUNT(*) AS n, SUM(amount) AS total FROM orders")) {
                    assertTrue(rows.next());
                    assertEquals(6, rows.getInt(1));
                    assertEquals(510, rows.getLong(2));
                }
            }
        }
    }

    @Test
    void requiresOptInAndRestrictsRemoteListeners() {
        assertThrows(IllegalStateException.class, () -> builder().start());
        assertThrows(
                IllegalStateException.class,
                () -> builder()
                        .localTables("orders")
                        .reader("a", s -> true, "orders")
                        .start());
        assertThrows(
                IllegalStateException.class,
                () -> builder()
                        .bind(new InetSocketAddress(0))
                        .localTables("orders")
                        .start());
        assertThrows(
                IllegalStateException.class,
                () -> builder()
                        .bind(new InetSocketAddress(0))
                        .reader("a", s -> true, "orders")
                        .start());
    }

    @Test
    void authenticatesAndIsolatesReadersIncludingMetadata() throws Exception {
        try (var secured = builder()
                .reader("finance", "sésame-test-only-123456"::equals, "orders")
                .reader("qa", "test-test-only-123456"::equals, "samples")
                .start()) {
            String jdbc = url(secured);
            assertThrows(SQLException.class, () -> DriverManager.getConnection(jdbc));
            assertEquals(
                    "28000",
                    assertThrows(SQLException.class, () -> DriverManager.getConnection(jdbc, "qa", "wrong"))
                            .getSQLState());
            try (var finance = DriverManager.getConnection(jdbc, "finance", "sésame-test-only-123456");
                    var qa = DriverManager.getConnection(jdbc, "qa", "test-test-only-123456");
                    var st = qa.createStatement()) {
                assertEquals(List.of("orders"), tables(finance));
                assertEquals(List.of("samples"), tables(qa));
                assertThrows(SQLException.class, () -> st.executeQuery("SELECT * FROM orders"));
                assertThrows(SQLException.class, () -> qa.prepareStatement("SELECT * FROM orders"));
            }
        }
        assertTrue(a.isReady());
    }

    @Test
    void reconnectsAfterGatewayRestartWithoutReplayingTheOldCursor() throws Exception {
        var first = builder().localTables("samples").start();
        var address = first.address();
        var connection = DriverManager.getConnection(url(first));
        try {
            var st = connection.createStatement();
            st.setFetchSize(1);
            var rows = st.executeQuery("SELECT id FROM samples");
            assertTrue(rows.next());
            first.close();
            try (var replacement =
                    builder().bind(address).localTables("samples").start()) {
                var failure = assertThrows(SQLException.class, () -> {
                    while (rows.next()) {
                        /* drain the page already received */
                    }
                });
                assertEquals("08003", failure.getSQLState());
                try (var fresh = DriverManager.getConnection(url(replacement));
                        var query = fresh.createStatement();
                        var count = query.executeQuery("SELECT COUNT(*) AS n FROM samples")) {
                    assertTrue(count.next());
                    assertEquals(300, count.getInt(1));
                }
            }
        } finally {
            first.close();
            try {
                connection.close();
            } catch (SQLException ignored) {
                // The original endpoint no longer exists.
            }
        }
    }

    @Test
    void aListenerWithOnlyNamedReadersAlsoLimitsFailures() throws Exception {
        try (var secured =
                builder().reader("finance", password -> false, "orders").start()) {
            String jdbc = url(secured);
            for (int i = 0; i < 10; i++) {
                assertEquals(
                        "28000",
                        assertThrows(
                                        SQLException.class,
                                        () -> DriverManager.getConnection(jdbc, "finance", "test-only-reader")
                                                .close())
                                .getSQLState());
            }
            assertEquals(
                    "08001",
                    assertThrows(
                                    SQLException.class,
                                    () -> DriverManager.getConnection(jdbc, "finance", "test-only-reader")
                                            .close())
                            .getSQLState());
        }
    }

    @Test
    void systemAuditNamesCannotBeReaders() {
        for (String name : List.of("operator", "anonymous", "unauthenticated", "audit")) {
            assertThrows(IllegalArgumentException.class, () -> builder().reader(name, value -> true, "orders"));
        }
    }

    @Test
    void shortPasswordsNeverReachTheReaderVerifier() throws Exception {
        var checked = new java.util.concurrent.atomic.AtomicInteger();
        try (var secured = builder()
                .reader(
                        "finance",
                        password -> {
                            checked.incrementAndGet();
                            return true;
                        },
                        "orders")
                .start()) {
            String jdbc = url(secured);
            assertEquals(
                    "28000",
                    assertThrows(
                                    SQLException.class,
                                    () -> DriverManager.getConnection(jdbc, "finance", "x".repeat(15))
                                            .close())
                            .getSQLState());
            assertEquals(0, checked.get());
            DriverManager.getConnection(jdbc, "finance", "x".repeat(16)).close();
            assertTrue(checked.get() > 0);
        }
    }
}
