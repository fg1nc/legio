package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.net.InetSocketAddress;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(120)
class ManagedTableTest {
    @Test
    void writesAreSingleKeyAndVisibleAcrossMembers() throws Exception {
        var ports = TestPorts.free(2);
        String cluster = "tables-" + UUID.randomUUID();
        try (var a = JdbcDemo.member(cluster, ports[0]);
                var b = JdbcDemo.member(cluster, ports[1], "127.0.0.1:" + ports[0])) {
            JdbcDemo.populate(a, b);
            var maps = SqlMaps.of(b);
            b.memberMap("occupied").put(1, "private");
            try (var server = JdbcServer.on(a)
                    .bind(new InetSocketAddress("127.0.0.1", 0))
                    .reader("writer", "pw-test-only-123456"::equals, "orders")
                    .writableTables("writer", "customers", "orders", "occupied")
                    .reader("view", "pw-test-only-123456"::equals, "customers")
                    .start()) {
                String url = "jdbc:legio://127.0.0.1:" + server.address().getPort();
                try (var c = DriverManager.getConnection(url, "writer", "pw-test-only-123456");
                        var s = c.createStatement();
                        var viewer = DriverManager.getConnection(url, "view", "pw-test-only-123456");
                        var read = viewer.createStatement()) {
                    assertFalse(c.isReadOnly());
                    assertTrue(viewer.isReadOnly());
                    String create =
                            "CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR(100) NOT NULL, city VARCHAR(12))";
                    assertThrows(
                            SQLException.class, () -> s.executeUpdate(create + "; DELETE FROM customers WHERE id=2"));
                    assertTrue(maps.schema("customers").isEmpty());
                    assertThrows(
                            SQLException.class, () -> s.executeUpdate("CREATE TABLE occupied (id INT PRIMARY KEY)"));
                    assertThrows(SQLException.class, () -> s.executeUpdate("INSERT INTO orders VALUES (9,'X',10)"));
                    assertEquals(0, s.executeUpdate(create));
                    assertThrows(SQLException.class, () -> s.executeUpdate(create));
                    assertTrue(maps.managed("customers").isPresent());
                    assertFalse(maps.remove("customers"));
                    try (var cols = viewer.getMetaData().getColumns(null, null, "customers", "name")) {
                        assertTrue(cols.next());
                        assertEquals("NO", cols.getString("IS_NULLABLE"));
                        assertEquals(100, cols.getInt("COLUMN_SIZE"));
                    }
                    assertThrows(
                            IllegalStateException.class,
                            () -> maps.declare("customers", SqlSchema.of(new SqlColumn("id", SqlType.INTEGER))));
                    var data = b.<Long, Row>memberMap("customers");
                    String insert = "INSERT INTO customers (id,name,city) VALUES (42,'Camille','Lyon')";
                    c.setReadOnly(true);
                    assertTrue(c.isReadOnly());
                    assertThrows(SQLException.class, () -> s.executeUpdate(insert));
                    c.setReadOnly(false);
                    assertFalse(c.isReadOnly());
                    assertEquals(1, s.executeUpdate(insert));
                    assertEquals(
                            "23505",
                            assertThrows(SQLException.class, () -> s.executeUpdate(insert))
                                    .getSQLState());
                    assertEquals("Lyon", data.get(42L).get("city"));
                    assertThrows(SQLException.class, () -> read.executeUpdate("DELETE FROM customers WHERE id=42"));
                    for (String invalid : List.of(
                            "UPDATE customers SET id=2 WHERE id=42",
                            "DELETE FROM customers",
                            "DELETE FROM customers WHERE name='Camille'",
                            "UPDATE customers SET name=null WHERE id=42",
                            "UPDATE customers SET city='abcdefghijklmn' WHERE id=42",
                            "DELETE FROM customers WHERE id=42; SELECT 1",
                            "INSERT INTO customers VALUES(43,'A','B'),(44,'C','D')",
                            "INSERT INTO customers VALUES(42.5,'A','B')",
                            "INSERT INTO hidden VALUES(1)"))
                        assertThrows(SQLException.class, () -> s.executeUpdate(invalid), invalid);
                    assertEquals(1, data.size());
                    try (var p = c.prepareStatement("UPDATE customers SET city=? WHERE id=?")) {
                        p.setString(1, "Paris");
                        p.setLong(2, 42);
                        assertEquals(1, p.executeUpdate());
                        p.setLong(2, 99);
                        assertEquals(0, p.executeUpdate());
                    }
                    assertEquals("Paris", data.get(42L).get("city"));
                    try (var rs = read.executeQuery("SELECT city FROM customers WHERE id=42")) {
                        assertTrue(rs.next());
                        assertEquals("Paris", rs.getString(1));
                    }
                    // The primary key alone is read: another entry, which no query can read, does not matter.
                    b.<Long, Object>memberMap("customers").put(7L, "not a row");
                    try (var p = c.prepareStatement("SELECT city FROM customers WHERE id=?")) {
                        p.setLong(1, 42);
                        try (var rs = p.executeQuery()) {
                            assertTrue(rs.next());
                            assertEquals("Paris", rs.getString(1));
                            assertFalse(rs.next());
                        }
                    }
                    assertThrows(SQLException.class, () -> {
                        try (var rs = read.executeQuery("SELECT id FROM customers WHERE city='Paris'")) {
                            while (rs.next()) {}
                        }
                    });
                    data.remove(7L);
                    try (var p = c.prepareStatement("INSERT INTO customers (id,name) VALUES (?,?)")) {
                        p.setLong(1, 43);
                        p.setString(2, "A'; DELETE FROM customers");
                        assertEquals(1, p.executeUpdate());
                    }
                    assertNull(data.get(43L).get("city"));
                    assertEquals(1, s.executeUpdate("DELETE FROM customers WHERE id=42;"));
                    assertEquals(0, s.executeUpdate("DELETE FROM customers WHERE id=42"));
                    assertEquals("A'; DELETE FROM customers", data.get(43L).get("name"));
                }
            }
        }
    }

    @Test
    void discoveryRespectsVisibilityAndNeverClaimsAMap() throws Exception {
        try (var a = JdbcDemo.member("discover-" + UUID.randomUUID(), TestPorts.free(1)[0])) {
            a.memberMap("cities").put(1, Row.of(List.of("id", "city"), 1, "Lyon"));
            a.memberMap("hidden").put(1, Row.of(List.of("id"), 1));
            a.memberMap("raw").put(1, "secret");
            a.memberMap("mixed").put(1, Row.of(List.of("id"), 1));
            a.memberMap("mixed").put(2, Row.of(List.of("id"), "other"));
            for (boolean restricted : List.of(true, false)) {
                var builder = JdbcServer.on(a)
                        .bind(new InetSocketAddress("127.0.0.1", 0))
                        .discoverMaps(true);
                if (restricted) builder.localTables("cities", "mixed", "raw");
                else builder.localTables();
                try (var server = builder.start();
                        var c = DriverManager.getConnection(
                                "jdbc:legio://127.0.0.1:" + server.address().getPort());
                        var s = c.createStatement()) {
                    var names = new ArrayList<String>();
                    try (var rs = c.getMetaData().getTables(null, null, "%", null)) {
                        while (rs.next()) names.add(rs.getString("TABLE_NAME"));
                    }
                    assertEquals(restricted ? List.of("cities", "raw") : List.of("cities", "hidden", "raw"), names);
                    try (var rs = s.executeQuery("SELECT map_value FROM raw WHERE map_key = 1")) {
                        assertTrue(rs.next());
                        assertEquals("secret", rs.getString(1));
                    }
                    try (var rs = s.executeQuery("SELECT city FROM cities")) {
                        assertTrue(rs.next());
                        assertEquals("Lyon", rs.getString(1));
                    }
                    assertThrows(SQLException.class, () -> s.executeUpdate("DELETE FROM cities WHERE id=1"));
                    assertTrue(SqlMaps.of(a).schema("cities").isEmpty());
                }
            }
        }
    }
}
