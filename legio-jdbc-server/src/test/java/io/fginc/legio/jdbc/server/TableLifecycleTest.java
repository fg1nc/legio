package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.spi.MapStore;
import io.fginc.legio.sql.SqlMaps;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(120)
class TableLifecycleTest {
    private static final String CREATE = "CREATE TABLE clients (id INTEGER PRIMARY KEY, label VARCHAR(8) NOT NULL)";
    private static final String DROP = "DROP TABLE clients";
    private static final String TRUNCATE = "TRUNCATE TABLE clients";
    private static final String INSERT = "INSERT INTO clients VALUES(1,'first')";

    private static JdbcServer start(LegioNode node) throws Exception {
        return JdbcServer.on(node)
                .bind(new InetSocketAddress("127.0.0.1", 0))
                .reader("admin", "pass-test-only-123456"::equals, "clients", "orders", "samples")
                .writableTables("admin", "clients", "orders", "samples")
                .destructiveTables("admin", "clients", "orders", "samples")
                .reader("writer", "pass-test-only-123456"::equals, "clients")
                .writableTables("writer", "clients")
                .start();
    }

    private static String url(JdbcServer server) {
        return "jdbc:legio://127.0.0.1:" + server.address().getPort();
    }

    @Test
    void truncationRetainsColumnsAndDropInvalidatesPlansEvenAfterAnIdenticalRecreation() throws Exception {
        var ports = TestPorts.free(2);
        String cluster = "lifecycle-" + UUID.randomUUID();
        try (var a = JdbcDemo.member(cluster, ports[0]);
                var b = JdbcDemo.member(cluster, ports[1], "127.0.0.1:" + ports[0])) {
            JdbcDemo.populate(a, b);
            var maps = SqlMaps.of(b);
            var data = b.<Integer, Row>memberMap("clients");
            try (var first = start(a);
                    var second = start(b);
                    var c = DriverManager.getConnection(url(first), "admin", "pass-test-only-123456");
                    var command = c.createStatement();
                    var create = c.prepareStatement(CREATE);
                    var observer = DriverManager.getConnection(url(second), "admin", "pass-test-only-123456");
                    var other = observer.createStatement()) {
                assertEquals(0, create.executeUpdate());
                assertEquals(1, command.executeUpdate(INSERT));
                assertEquals(0, command.executeUpdate("ALTER TABLE clients ADD city VARCHAR(15)"));
                assertEquals(1, command.executeUpdate("INSERT INTO clients VALUES (2,'second','Lyon')"));
                var before = maps.managed("clients").orElseThrow();
                assertFalse(maps.finishClear(data, before, true), "A nonempty map keeps its definition");
                try (var stale = observer.prepareStatement(DROP);
                        var truncate = c.prepareStatement("TrUnCaTe TaBlE clients;")) {
                    assertEquals(0, truncate.executeUpdate());
                    assertTrue(data.isEmpty());
                    var after = maps.managed("clients").orElseThrow();
                    assertEquals(before.schema(), after.schema());
                    assertEquals(before.lengths(), after.lengths());
                    assertEquals(before.key(), after.key());
                    assertEquals(before.required(), after.required());
                    assertNotEquals(before.id(), after.id());
                    assertThrows(SQLException.class, stale::executeUpdate);
                }
                assertEquals(0, other.executeUpdate(DROP));
                assertTrue(maps.schema("clients").isEmpty());
                assertEquals(0, create.executeUpdate());
                assertEquals(1, command.executeUpdate(INSERT));
                var original = maps.managed("clients").orElseThrow();
                try (var read = observer.prepareStatement("SELECT id FROM clients");
                        var modify = observer.prepareStatement("UPDATE clients SET label='bad' WHERE id=1");
                        var clear = observer.prepareStatement(TRUNCATE);
                        var drop = observer.prepareStatement(DROP)) {
                    assertEquals(0, command.executeUpdate(DROP));
                    assertTrue(data.isEmpty());
                    assertTrue(maps.schema("clients").isEmpty());
                    try (var rs = observer.getMetaData().getTables(null, null, "clients", null)) {
                        assertFalse(rs.next());
                    }
                    assertThrows(SQLException.class, () -> command.executeUpdate(DROP));
                    assertEquals(0, create.executeUpdate());
                    assertFalse(
                            maps.finishClear(data, original, true), "A stale definition cannot drop a recreated table");
                    assertEquals(1, command.executeUpdate(INSERT));
                    assertThrows(SQLException.class, read::executeQuery);
                    assertThrows(SQLException.class, modify::executeUpdate);
                    assertThrows(SQLException.class, clear::executeUpdate);
                    assertThrows(SQLException.class, drop::executeUpdate);
                    assertEquals("first", data.get(1).get("label"));
                }
            }
        }
    }

    @Test
    void destructiveCommandsRequireBothGrantsAndUnambiguousManagedStorage() throws Exception {
        try (var node = JdbcDemo.member("protected-" + UUID.randomUUID(), TestPorts.free(1)[0]);
                var server = start(node);
                var c = DriverManager.getConnection(url(server), "admin", "pass-test-only-123456");
                var command = c.createStatement();
                var writer = DriverManager.getConnection(url(server), "writer", "pass-test-only-123456");
                var write = writer.createStatement()) {
            var maps = SqlMaps.of(node);
            var data = node.<Object, Object>memberMap("clients");
            assertEquals(0, command.executeUpdate(CREATE));
            assertEquals(1, write.executeUpdate(INSERT));
            var original = maps.managed("clients").orElseThrow();
            var declared = node.memberMap("orders");
            var undeclared = node.memberMap("samples");
            var row = Row.of(List.of("id", "label"), 1, "first");
            maps.declare("orders", original.schema());
            declared.put(1, row);
            undeclared.put(1, row);
            for (String sql : List.of(TRUNCATE, DROP)) {
                assertEquals(
                        "42501",
                        assertThrows(SQLException.class, () -> write.executeUpdate(sql))
                                .getSQLState());
                assertThrows(SQLException.class, () -> writer.prepareStatement(sql));
                assertThrows(SQLException.class, () -> command.executeUpdate(sql.replace("clients", "orders")));
                assertThrows(SQLException.class, () -> command.executeUpdate(sql.replace("clients", "samples")));
                try (var p = c.prepareStatement(sql)) {
                    c.setReadOnly(true);
                    assertTrue(c.isReadOnly());
                    assertThrows(SQLException.class, p::executeUpdate);
                    c.setReadOnly(false);
                    assertFalse(c.isReadOnly());
                }
            }
            assertEquals(row, declared.get(1));
            assertEquals(row, undeclared.get(1));
            assertEquals(original.schema(), maps.schema("orders").orElseThrow());
            for (String sql : List.of(
                    "DROP clients",
                    "TRUNCATE clients",
                    DROP + " CASCADE",
                    DROP + "; " + TRUNCATE,
                    TRUNCATE + " WHERE id=1",
                    "DROP TABLE clients,orders")) {
                assertThrows(SQLException.class, () -> command.executeUpdate(sql), sql);
            }
            // Even incompatible rows on later pages stop the entire operation before its first removal.
            for (int i = 2; i <= 120; i++) data.put(i, Row.of(List.of("id", "label"), i, "row"));
            for (Object incompatible : List.of(
                    "raw",
                    Row.of(List.of("id"), 121),
                    Row.of(List.of("id", "label"), 121, 0),
                    Row.of(List.of("id", "label"), 121, "very-long"),
                    Row.of(List.of("id", "label"), 121, null),
                    Row.of(List.of("id", "label"), 122, "other"),
                    Row.of(List.of("id", "label", "extra"), 121, "valid", 42))) {
                data.put(121, incompatible);
                assertThrows(SQLException.class, () -> command.executeUpdate(TRUNCATE));
                assertThrows(SQLException.class, () -> command.executeUpdate(DROP));
                assertEquals(121, data.size());
                assertEquals(incompatible, data.get(121));
                assertEquals(original, maps.managed("clients").orElseThrow());
            }
            data.remove(121);
            assertEquals(0, command.executeUpdate(TRUNCATE));
            assertTrue(data.isEmpty());
            assertEquals(0, command.executeUpdate(DROP));
            assertTrue(maps.managed("clients").isEmpty());
        }
    }

    @Test
    void interruptedDropKeepsTheDefinitionAndReportsPartialRemoval() throws Exception {
        var attempts = new AtomicInteger();
        var store = new MapStore<Integer, Row>() {
            @Override
            public Row load(Integer key) {
                return null;
            }

            @Override
            public void store(Integer key, Row value) {}

            @Override
            public void delete(Integer key) throws IOException {
                if (attempts.incrementAndGet() == 2) throw new IOException("second removal rejected");
            }
        };
        var config = LegioConfig.builder()
                .clusterName("partial-drop-" + UUID.randomUUID())
                .service(Datasets.SERVICE)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(TestPorts.free(1)[0])
                .portAutoIncrement(false)
                .persistIdentity(false)
                .banner(false)
                .multicast(false)
                .map(
                        "clients",
                        MapConfig.builder()
                                .store(MapStoreConfig.builder(store).build())
                                .build())
                .build();
        try (var node = LegioNode.start(config);
                var server = start(node);
                var c = DriverManager.getConnection(url(server), "admin", "pass-test-only-123456");
                var command = c.createStatement()) {
            var maps = SqlMaps.of(node);
            assertEquals(0, command.executeUpdate(CREATE));
            var original = maps.managed("clients");
            assertEquals(1, command.executeUpdate(INSERT));
            assertEquals(1, command.executeUpdate("INSERT INTO clients VALUES(2,'second')"));
            var failure = assertThrows(SQLException.class, () -> command.executeUpdate(DROP));
            assertEquals("40003", failure.getSQLState(), failure::getMessage);
            assertEquals(2, attempts.get());
            assertEquals(1, node.memberMap("clients").size());
            assertEquals(original, maps.managed("clients"));
            assertEquals(0, command.executeUpdate(DROP));
            assertTrue(maps.managed("clients").isEmpty());
        }
    }
}
