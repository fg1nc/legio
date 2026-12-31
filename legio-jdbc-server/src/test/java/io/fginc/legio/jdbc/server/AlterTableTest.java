package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlMaps;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(120)
class AlterTableTest {
    private static JdbcServer start(LegioNode node) throws Exception {
        return JdbcServer.on(node)
                .bind(new InetSocketAddress("127.0.0.1", 0))
                .localTables("clients", "orders", "other")
                .writableTables("", "clients", "orders")
                .start();
    }

    private static String url(JdbcServer server) {
        return "jdbc:legio://127.0.0.1:" + server.address().getPort();
    }

    @Test
    void addingColumnsIsAtomicAndDoesNotRewriteExistingRows() throws Exception {
        var ports = TestPorts.free(2);
        String cluster = "alter-" + UUID.randomUUID();
        try (var a = JdbcDemo.member(cluster, ports[0]);
                var b = JdbcDemo.member(cluster, ports[1], "127.0.0.1:" + ports[0])) {
            JdbcDemo.populate(a, b);
            var maps = SqlMaps.of(b);
            var data = b.<Integer, Row>memberMap("clients");
            try (var first = start(a);
                    var second = start(b);
                    var c = DriverManager.getConnection(url(first));
                    var statement = c.createStatement();
                    var observer = DriverManager.getConnection(url(second));
                    var read = observer.createStatement()) {
                assertEquals(
                        0, statement.executeUpdate("CREATE TABLE clients (id INTEGER PRIMARY KEY, label VARCHAR(8))"));
                assertEquals(1, statement.executeUpdate("INSERT INTO clients VALUES(1,'first')"));
                assertEquals(1, statement.executeUpdate("INSERT INTO clients VALUES(2,'second')"));
                var old = data.get(1);
                var before = maps.managed("clients").orElseThrow();
                try (var staleRead = observer.prepareStatement("SELECT id FROM clients");
                        var staleWrite = observer.prepareStatement("UPDATE clients SET label=? WHERE id=1");
                        var staleDdl = observer.prepareStatement("ALTER TABLE clients ADD other INTEGER")) {
                    assertEquals(0, statement.executeUpdate("ALTER TABLE clients ADD COLUMN city VARCHAR(5) NULL;"));
                    var evolved = maps.managed("clients").orElseThrow();
                    assertNotEquals(before.id(), evolved.id());
                    assertEquals(before.required(), evolved.required());
                    assertEquals(before.key(), evolved.key());
                    assertEquals(5, evolved.lengths().get("city"));
                    assertEquals(8, evolved.lengths().get("label"));
                    assertThrows(SQLException.class, staleRead::executeQuery);
                    staleWrite.setString(1, "bad");
                    assertThrows(SQLException.class, staleWrite::executeUpdate);
                    assertThrows(SQLException.class, staleDdl::executeUpdate);
                    assertEquals(evolved, maps.managed("clients").orElseThrow());
                }
                try (var cols = observer.getMetaData().getColumns(null, null, "clients", "city")) {
                    assertTrue(cols.next());
                    assertEquals(3, cols.getInt("ORDINAL_POSITION"));
                    assertEquals(5, cols.getInt("COLUMN_SIZE"));
                    assertEquals("YES", cols.getString("IS_NULLABLE"));
                }
                assertEquals(0, read.executeUpdate("ALTER TABLE clients ADD amount DECIMAL(6,2)"));
                try (var rs = read.executeQuery("SELECT label, city, amount FROM clients WHERE id = 1")) {
                    assertTrue(rs.next());
                    assertEquals("first", rs.getString(1));
                    assertNull(rs.getObject(2));
                    assertNull(rs.getObject(3));
                    assertFalse(rs.next());
                }
                assertEquals(old, data.get(1));
                assertThrows(
                        SQLException.class,
                        () -> statement.executeUpdate("UPDATE clients SET city='Nantes' WHERE id=1"));
                assertEquals(old, data.get(1));
                assertEquals(1, statement.executeUpdate("UPDATE clients SET city='Lyon' WHERE id=1"));
                assertEquals(Row.of(List.of("id", "label", "city", "amount"), 1, "first", "Lyon", null), data.get(1));
                assertEquals(1, read.executeUpdate("DELETE FROM clients WHERE id=2"));
                assertEquals(1, read.executeUpdate("INSERT INTO clients(id,label) VALUES(3,'third')"));
                assertNull(data.get(3).get("city"));
                assertEquals(1, read.executeUpdate("INSERT INTO clients VALUES(4,'fourth','Paris',12.34)"));
                assertEquals(new BigDecimal("12.34"), data.get(4).get("amount"));

                // A missing original column still signals an incompatible application write.
                data.put(5, Row.of(List.of("id"), 5));
                assertThrows(
                        SQLException.class,
                        () -> statement.executeUpdate("UPDATE clients SET city='Tours' WHERE id=5"));
                assertThrows(SQLException.class, () -> statement.executeUpdate("DELETE FROM clients WHERE id=5"));
            }
        }
    }

    @Test
    void rejectsUnsupportedDefinitionsAndNeverPromotesAJavaDeclaration() throws Exception {
        try (var a = JdbcDemo.member("invalid-alter-" + UUID.randomUUID(), TestPorts.free(1)[0]);
                var server = start(a);
                var connection = DriverManager.getConnection(url(server));
                var statement = connection.createStatement()) {
            var maps = SqlMaps.of(a);
            assertEquals(0, statement.executeUpdate("CREATE TABLE clients (id BIGINT PRIMARY KEY)"));
            var initial = maps.managed("clients").orElseThrow();
            maps.declare("orders", initial.schema());
            for (String sql : List.of(
                    "ALTER TABLE orders ADD label VARCHAR",
                    "ALTER TABLE other ADD label VARCHAR",
                    "ALTER TABLE clients ADD ID INTEGER",
                    "ALTER TABLE clients ADD region VARCHAR(0)",
                    "ALTER TABLE clients ADD country VARCHAR NOT NULL",
                    "ALTER TABLE clients ADD ty DECIMAL(4,5)",
                    "ALTER TABLE clients ADD nextId INTEGER PRIMARY KEY",
                    "ALTER TABLE clients ADD region VARCHAR DEFAULT 'France'",
                    "ALTER TABLE clients ADD region VARCHAR, postal INTEGER",
                    "ALTER TABLE clients ADD region VARCHAR; DELETE FROM clients WHERE id=1",
                    "ALTER TABLE clients DROP COLUMN id")) {
                assertThrows(SQLException.class, () -> statement.executeUpdate(sql), sql);
            }
            assertEquals(initial, maps.managed("clients").orElseThrow());
            assertEquals(initial.schema(), maps.schema("orders").orElseThrow());
            assertTrue(maps.managed("orders").isEmpty());
        }
    }
}
