package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.sql.Date;
import java.sql.DriverManager;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.calcite.avatica.Meta.ConnectionHandle;
import org.apache.calcite.avatica.Meta.Pat;
import org.apache.calcite.avatica.Meta.StatementHandle;
import org.apache.calcite.avatica.remote.AvaticaRuntimeException;
import org.junit.jupiter.api.Test;

class ReadMetaTest {
    private static final SqlSchema SCHEMA = SqlSchema.of(new SqlColumn("id", SqlType.INTEGER));
    private static final String QUERY = "SELECT id FROM test_rows";

    private static LegioNode node() {
        return JdbcDemo.member("jdbc-meta-" + UUID.randomUUID(), TestPorts.free(1)[0]);
    }

    @Test
    void decodesDatesAndExactDecimalsOverProtobuf() throws Exception {
        try (var node = node()) {
            var date = LocalDate.of(2026, 1, 21);
            var amount = new BigDecimal("1000.20");
            var schema =
                    SqlSchema.of(new SqlColumn("dt", SqlType.DATE), new SqlColumn("amount", SqlType.decimal(12, 2)));
            SqlMaps.of(node).declare("samples", schema);
            node.<Integer, Row>memberMap("samples").put(1, Row.of(List.of("dt", "amount"), date, amount));
            try (var server = JdbcServer.on(node)
                            .bind(new InetSocketAddress("127.0.0.1", 0))
                            .localTables("samples")
                            .start();
                    var connection = DriverManager.getConnection(
                            "jdbc:legio://127.0.0.1:" + server.address().getPort());
                    var statement = connection.createStatement();
                    var rows = statement.executeQuery("SELECT dt, amount FROM samples")) {
                assertTrue(rows.next());
                assertEquals(Date.valueOf(date), rows.getObject(1));
                assertEquals(date, rows.getDate("dt").toLocalDate());
                assertEquals(amount, rows.getBigDecimal("amount"));
                assertFalse(rows.next());
            }
        }
    }

    @Test
    void checksCursorOwnershipAndCurrentPermissionsIncludingBufferedRows() {
        var tables = new HashMap<>(Map.of("test_rows", SCHEMA));
        try (var node = node();
                var meta = new ReadMeta(node, () -> tables, 1000)) {
            var data = node.<Integer, Row>memberMap("test_rows");
            for (int i = 0; i < 300; i++) data.put(i, Row.of(List.of("id"), i));
            var a = new ConnectionHandle("a");
            var b = new ConnectionHandle("b");
            meta.openConnection(a, Map.of());
            meta.openConnection(b, Map.of());
            assertThrows(AvaticaRuntimeException.class, () -> meta.openConnection(a, Map.of()));
            var statement = meta.prepare(a, QUERY, -1);
            var first = meta.execute(statement, List.of(), 1).resultSets.getFirst().firstFrame;
            assertFalse(first.done);
            var forged = new StatementHandle(b.id, statement.id, statement.signature);
            assertThrows(AvaticaRuntimeException.class, () -> meta.fetch(forged, 1, 1));
            assertThrows(AvaticaRuntimeException.class, () -> meta.execute(forged, List.of(), 1));
            meta.closeStatement(forged);
            var page = meta.fetch(statement, 1, Integer.MAX_VALUE);
            assertEquals(1, page.offset);
            assertEquals(128, ((List<?>) page.rows).size());
            assertFalse(page.done);
            tables.clear();
            assertEquals(
                    "42000",
                    assertThrows(AvaticaRuntimeException.class, () -> meta.fetch(statement, 129, 1))
                            .getSqlState());
            assertThrows(AvaticaRuntimeException.class, () -> meta.execute(statement, List.of(), 1));
            tables.put("test_rows", SCHEMA);
            assertThrows(AvaticaRuntimeException.class, () -> meta.fetch(statement, 129, 1));
            meta.closeConnection(a);
            meta.openConnection(a, Map.of());
            assertThrows(AvaticaRuntimeException.class, () -> meta.execute(statement, List.of(), 1));
        }
    }

    @Test
    void distinguishesClientMaximumFromServerOverflowAndEscapesMetadataPatterns() {
        try (var node = node();
                var meta = new ReadMeta(node, () -> Map.of("test_rows", SCHEMA), 2)) {
            var data = node.<Integer, Row>memberMap("test_rows");
            for (int i = 0; i < 3; i++) data.put(i, Row.of(List.of("id"), i));
            var ch = new ConnectionHandle("a");
            meta.openConnection(ch, Map.of());
            assertTrue(meta.getTables(ch, null, null, Pat.of("TEST\\_%"), null)
                    .firstFrame
                    .rows
                    .iterator()
                    .hasNext());
            assertFalse(meta.getColumns(ch, null, null, Pat.of("TEST\\%%"), null)
                    .firstFrame
                    .rows
                    .iterator()
                    .hasNext());
            assertTrue(meta.getTypeInfo(ch).firstFrame.rows.iterator().hasNext());
            var statement = meta.createStatement(ch);
            assertEquals(
                    "54000",
                    assertThrows(
                                    AvaticaRuntimeException.class,
                                    () -> meta.prepareAndExecute(statement, QUERY, -1, 8, null))
                            .getSqlState());
            var frame = meta.prepareAndExecute(statement, QUERY, 2, 8, null)
                    .resultSets
                    .getFirst()
                    .firstFrame;
            assertTrue(frame.done);
            assertEquals(2, ((List<?>) frame.rows).size());
        }
    }

    @Test
    void expiresIdleCursorsBeforeExpiringTheSession() {
        try (var node = node();
                var meta = new ReadMeta(node, () -> Map.of("test_rows", SCHEMA), 100)) {
            var data = node.<Integer, Row>memberMap("test_rows");
            for (int i = 0; i < 3; i++) data.put(i, Row.of(List.of("id"), i));
            var ch = new ConnectionHandle("idle");
            meta.openConnection(ch, Map.of());
            var statement = meta.prepare(ch, QUERY, -1);
            assertFalse(meta.execute(statement, List.of(), 1).resultSets.getFirst().firstFrame.done);
            meta.purge(System.nanoTime() + TimeUnit.MINUTES.toNanos(2));
            assertThrows(AvaticaRuntimeException.class, () -> meta.fetch(statement, 1, 1));
            assertFalse(meta.execute(statement, List.of(), 1).resultSets.getFirst().firstFrame.done);
            meta.purge(System.nanoTime() + TimeUnit.MINUTES.toNanos(16));
            assertEquals(
                    "08003",
                    assertThrows(AvaticaRuntimeException.class, () -> meta.createStatement(ch))
                            .getSqlState());
            meta.openConnection(ch, Map.of());
            assertThrows(AvaticaRuntimeException.class, () -> meta.fetch(statement, 1, 1));
        }
    }
}
