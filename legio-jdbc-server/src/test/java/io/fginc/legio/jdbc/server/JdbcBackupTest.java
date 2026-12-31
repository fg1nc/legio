package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.PersistenceInfo;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(120)
class JdbcBackupTest {
    @TempDir
    Path temp;

    private LegioNode member(String... persistent) throws Exception {
        String id = "jdbc-backup-" + UUID.randomUUID();
        var node = LegioNode.start(LegioConfig.builder()
                .clusterName(id)
                .service(Datasets.SERVICE)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(TestPorts.free(1)[0])
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .partitionCount(7)
                .persistIdentity(false)
                .persistenceDir(temp.resolve(id))
                .persistentMaps(persistent)
                .build());
        for (int i = 0; i < 1000; i++) {
            if (node.isReady() && node.persistence().phase() == PersistenceInfo.Phase.SERVING) return node;
            Thread.sleep(25);
        }
        node.close();
        throw new IllegalStateException("Test member did not finish starting");
    }

    private JdbcServer start(LegioNode node) throws Exception {
        return JdbcServer.on(node)
                .bind(new InetSocketAddress("127.0.0.1", 0))
                .localTables("clients")
                .writableTables("", "orders", "empty_orders")
                .start();
    }

    private Connection connect(JdbcServer server) throws SQLException {
        return DriverManager.getConnection(
                "jdbc:legio://127.0.0.1:" + server.address().getPort());
    }

    @Test
    void restoringIntoAFreshClusterRestoresManagedAndDeclaredMapsButNoOtherInternalMap() throws Exception {
        Path dir = temp.resolve("archive");
        var clients = SqlSchema.of(new SqlColumn("name", SqlType.VARCHAR));
        SqlMaps.Managed saved;
        String other = LegioConfig.RESERVED_MAP_PREFIX + ".private";
        try (var node = member("*", SqlMaps.DECLARED);
                var gateway = start(node);
                var c = connect(gateway);
                var s = c.createStatement()) {
            s.executeUpdate("CREATE TABLE orders (id BIGINT PRIMARY KEY, city VARCHAR(5) NOT NULL)");
            s.executeUpdate("INSERT INTO orders VALUES (42, 'Lyon')");
            s.executeUpdate("ALTER TABLE orders ADD label VARCHAR(32)");
            s.executeUpdate("CREATE TABLE empty_orders (id INTEGER PRIMARY KEY)");
            SqlMaps.of(node).declare("clients", clients);
            node.memberMap("clients").put(42, Row.of(List.of("name"), "Camille"));
            node.memberMap(other).put("key", "confidential");
            saved = SqlMaps.of(node).managed("orders").orElseThrow();
            var info = node.backupMaps(dir);
            assertEquals(List.of(SqlMaps.DECLARED, "clients", "orders"), info.maps());
            assertTrue(
                    Files.readString(dir.resolve("legio-backup.properties")).contains("catalog.0=" + SqlMaps.DECLARED));
        }

        // Even a table with no entries must have durable storage on the destination.
        try (var target = member("orders", "clients", SqlMaps.DECLARED)) {
            assertThrows(IllegalStateException.class, () -> target.restoreMaps(dir));
            assertTrue(SqlMaps.of(target).all().isEmpty());
            assertTrue(target.memberMap("orders").isEmpty());
        }
        try (var target = member("*", SqlMaps.DECLARED)) {
            target.restoreMaps(dir);
            var maps = SqlMaps.of(target);
            assertEquals(saved, maps.managed("orders").orElseThrow());
            assertEquals(clients, maps.schema("clients").orElseThrow());
            assertTrue(maps.managed("clients").isEmpty());
            assertEquals(
                    "Camille", target.<Integer, Row>memberMap("clients").get(42).get("name"));
            assertTrue(target.memberMap(other).isEmpty());
            try (var gateway = start(target);
                    var c = connect(gateway);
                    var s = c.createStatement()) {
                try (var rs = s.executeQuery("SELECT city, label FROM orders WHERE id=42")) {
                    assertTrue(rs.next());
                    assertEquals("Lyon", rs.getString(1));
                    assertNull(rs.getString(2));
                }
                assertThrows(
                        SQLException.class, () -> s.executeUpdate("INSERT INTO orders (id,city) VALUES (42, 'Paris')"));
                assertThrows(
                        SQLException.class, () -> s.executeUpdate("INSERT INTO orders (id,city) VALUES (43, NULL)"));
                assertThrows(
                        SQLException.class,
                        () -> s.executeUpdate("INSERT INTO orders (id,city) VALUES (43, 'London')"));
                assertEquals(1, s.executeUpdate("INSERT INTO empty_orders VALUES (1)"));
                try (var keys = c.getMetaData().getPrimaryKeys(null, null, "orders")) {
                    assertTrue(keys.next());
                    assertEquals("id", keys.getString("COLUMN_NAME"));
                }
                assertEquals(1, s.executeUpdate("UPDATE orders SET city='Paris', label='new' WHERE id=42"));
                target.restoreMaps(dir);
                assertEquals(
                        "Paris", target.<Long, Row>memberMap("orders").get(42L).get("city"));
            }
        }
    }

    @Test
    void aPersistentCatalogueCannotHideVolatileManagedData() throws Exception {
        Path dir = temp.resolve("incomplete");
        try (var node = member(SqlMaps.DECLARED);
                var gateway = start(node);
                var c = connect(gateway);
                var s = c.createStatement()) {
            s.executeUpdate("CREATE TABLE orders (id INTEGER PRIMARY KEY)");
            s.executeUpdate("INSERT INTO orders VALUES (1)");
            assertThrows(IllegalStateException.class, () -> node.backupMaps(dir));
            assertFalse(Files.exists(dir.resolve("legio-backup.properties")));
            assertEquals(1, s.executeUpdate("INSERT INTO orders VALUES (2)"));
        }
    }

    @Test
    void invalidCatalogueValuesAreRejectedBeforePublication() throws Exception {
        Path dir = temp.resolve("invalid");
        try (var node = member(SqlMaps.DECLARED, "orders")) {
            node.memberMap(SqlMaps.DECLARED).put("orders", "not a table");
            assertThrows(LegioException.class, () -> node.backupMaps(dir));
            assertFalse(Files.exists(dir.resolve("legio-backup.properties")));
        }
    }
}
