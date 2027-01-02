package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlMaps;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.sql.BatchUpdateException;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Types;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(120)
class JdbcBatchTest {
    @Test
    void bothBatchRpcsReturnCountsAndStopAfterTheFirstFailedMutation() throws Exception {
        var ports = TestPorts.free(2);
        String cluster = "batch-" + UUID.randomUUID();
        try (var a = JdbcDemo.member(cluster, ports[0]);
                var b = JdbcDemo.member(cluster, ports[1], "127.0.0.1:" + ports[0])) {
            JdbcDemo.populate(a, b);
            var data = b.<Long, Row>memberMap("cities");
            try (var server = JdbcServer.on(a)
                            .bind(new InetSocketAddress("127.0.0.1", 0))
                            .localTables("cities")
                            .writableTables("", "cities", "orders", "other")
                            .start();
                    var c = DriverManager.getConnection(
                            "jdbc:legio://127.0.0.1:" + server.address().getPort());
                    var s = c.createStatement()) {
                assertEquals(
                        0,
                        s.executeUpdate(
                                "CREATE TABLE cities (id BIGINT PRIMARY KEY, label VARCHAR(100) NOT NULL, cost DECIMAL(8,2))"));
                assertEquals(1, s.executeUpdate("UPSERT INTO cities VALUES (1,'Lyon',4.00)"));
                assertEquals(new BigDecimal("4.00"), data.get(1L).get("cost"));
                assertEquals(1, s.executeUpdate("UPSERT INTO cities(id,label) VALUES (1,'Paris')"));
                assertNull(data.get(1L).get("cost"));
                assertThrows(SQLException.class, () -> s.executeUpdate("UPSERT INTO cities(id) VALUES(2)"));
                assertThrows(SQLException.class, () -> s.executeUpdate("UPSERT INTO orders VALUES(2,'Invalid',2)"));
                s.addBatch("INSERT INTO cities VALUES (2,'Nantes',0)");
                s.addBatch("UPSERT INTO cities VALUES (1,'Nice',5.50)");
                s.addBatch("UPDATE cities SET label='Marseille' WHERE id=2");
                s.addBatch("DELETE FROM cities WHERE id=8");
                assertArrayEquals(new int[] {1, 1, 1, 0}, s.executeBatch());
                assertEquals("Marseille", data.get(2L).get("label"));
                assertArrayEquals(new int[0], s.executeBatch());
                s.addBatch("DELETE FROM cities WHERE id=9");
                s.addBatch("DELETE FROM cities WHERE id=2");
                s.addBatch("INSERT INTO cities VALUES (1,'dup',0)");
                s.addBatch("DELETE FROM cities WHERE id=1");
                var failure = assertThrows(BatchUpdateException.class, s::executeBatch);
                assertEquals("23505", failure.getSQLState(), failure.toString());
                assertArrayEquals(new int[] {0, 1}, failure.getUpdateCounts(), failure.toString());
                assertFalse(data.containsKey(2L));
                assertTrue(data.containsKey(1L));
                assertArrayEquals(new int[0], s.executeBatch());
                try (var upsert = c.prepareStatement("UPSERT INTO cities VALUES(?,?,?)")) {
                    upsert.setLong(1, 1);
                    upsert.setString(2, "A'; DELETE FROM cities");
                    upsert.setBigDecimal(3, new BigDecimal("9.00"));
                    upsert.addBatch();
                    upsert.setLong(1, 3);
                    upsert.setString(2, "Lyon");
                    upsert.setNull(3, Types.DECIMAL);
                    upsert.addBatch();
                    assertArrayEquals(new long[] {1, 1}, upsert.executeLargeBatch());
                    assertEquals("A'; DELETE FROM cities", data.get(1L).get("label"));
                    assertEquals(new BigDecimal("9.00"), data.get(1L).get("cost"));
                    assertNull(data.get(3L).get("cost"));
                    upsert.setString(2, "Madrid");
                    assertEquals(1, upsert.executeUpdate());
                    assertEquals("Madrid", data.get(3L).get("label"));
                }
                try (var insert = c.prepareStatement("INSERT INTO cities(id,label) VALUES (?,'test')")) {
                    for (int id : new int[] {4, 1, 5}) {
                        insert.setLong(1, id);
                        insert.addBatch();
                    }
                    var duplicate = assertThrows(BatchUpdateException.class, insert::executeLargeBatch);
                    assertEquals("23505", duplicate.getSQLState(), duplicate.toString());
                    assertArrayEquals(new long[] {1}, duplicate.getLargeUpdateCounts(), duplicate.toString());
                    assertTrue(data.containsKey(4L));
                    assertFalse(data.containsKey(5L));
                    assertArrayEquals(new int[0], insert.executeBatch());
                }
            }
        }
    }

    @Test
    void rejectsDdlOutOfScopeAndOversizedBatchesWithoutChangingAnything() throws Exception {
        try (var node = JdbcDemo.member("batch-" + UUID.randomUUID(), TestPorts.free(1)[0]);
                var server = JdbcServer.on(node)
                        .bind(new InetSocketAddress("127.0.0.1", 0))
                        .reader("writer", "pw-test-only-123456"::equals, "items")
                        .writableTables("writer", "items", "other")
                        .reader("view", "pw-test-only-123456"::equals, "items")
                        .start()) {
            String url = "jdbc:legio://127.0.0.1:" + server.address().getPort();
            try (var c = DriverManager.getConnection(url, "writer", "pw-test-only-123456");
                    var s = c.createStatement();
                    var viewer = DriverManager.getConnection(url, "view", "pw-test-only-123456");
                    var read = viewer.createStatement()) {
                assertEquals(
                        "0A000",
                        assertThrows(SQLFeatureNotSupportedException.class, () -> c.setAutoCommit(false))
                                .getSQLState());
                assertTrue(c.getAutoCommit());
                String create = "CREATE TABLE other(id INT PRIMARY KEY)";
                String insert = "INSERT INTO items VALUES(2)";
                s.executeUpdate("CREATE TABLE items(id INT PRIMARY KEY)");
                for (String forbidden : new String[] {
                    create,
                    "ALTER TABLE items ADD cost INTEGER",
                    "SELECT 1",
                    "UPDATE hidden SET name='x' WHERE id=1",
                    "DELETE FROM items WHERE id=2; DELETE FROM items WHERE id=3"
                }) {
                    s.addBatch(insert);
                    s.addBatch(forbidden);
                    assertArrayEquals(
                            new int[0],
                            assertThrows(BatchUpdateException.class, s::executeBatch)
                                    .getUpdateCounts());
                }
                assertTrue(SqlMaps.of(node).schema("other").isEmpty());
                try (var ddl = c.prepareStatement(create)) {
                    ddl.addBatch();
                    assertThrows(BatchUpdateException.class, ddl::executeBatch);
                }
                for (int i = 0; i < 257; i++) s.addBatch(insert);
                assertEquals(
                        "54000",
                        assertThrows(BatchUpdateException.class, s::executeBatch)
                                .getSQLState());
                read.addBatch(insert);
                assertThrows(BatchUpdateException.class, read::executeBatch);
                try (var prepared = c.prepareStatement(insert)) {
                    prepared.addBatch();
                    c.setReadOnly(true);
                    s.addBatch(insert);
                    assertThrows(BatchUpdateException.class, s::executeBatch);
                    assertThrows(BatchUpdateException.class, prepared::executeLargeBatch);
                    c.setReadOnly(false);
                }
                try (var p = c.prepareStatement("INSERT INTO items VALUES(?)")) {
                    p.setString(1, "secret");
                    p.addBatch();
                    var wrong = assertThrows(BatchUpdateException.class, p::executeBatch);
                    assertEquals("22005", wrong.getSQLState());
                    assertFalse(wrong.getMessage().contains("secret"));
                }
                assertTrue(node.memberMap("items").isEmpty());
            }
        }
    }
}
