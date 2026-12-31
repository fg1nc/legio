package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(120)
class JdbcProcessTest {
    @TempDir
    Path dir;

    private Process process;
    private final int[] ports = TestPorts.free(4);
    private final String cluster = "jdbc-server-" + ports[0];
    private final String seed = "127.0.0.1:" + ports[0];

    @AfterEach
    void stop() throws Exception {
        if (process == null) return;
        process.destroy();
        if (!process.waitFor(15, TimeUnit.SECONDS)) process.destroyForcibly().waitFor();
    }

    private void start(String... options) throws Exception {
        var builder = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        System.getProperty("legio.server.test.runtime"),
                        LegioServer.class.getName(),
                        "--cluster-name=" + cluster,
                        "--multicast=false",
                        "--bind-address=127.0.0.1",
                        "--public-address=127.0.0.1",
                        "--seeds=" + seed,
                        "--port=" + ports[0],
                        "--http-port=" + ports[1])
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(dir.resolve("log").toFile());
        builder.command().addAll(List.of(options));
        builder.environment().keySet().removeIf(k -> k.startsWith("LEGIO_") || k.startsWith("JAVA_"));
        builder.environment().put("LEGIO_JDBC_PORT", Integer.toString(ports[2]));
        process = builder.start();
    }

    private String log() throws Exception {
        return Files.readString(dir.resolve("log"));
    }

    private void ready() throws Exception {
        for (int i = 0; i < 600 && process.isAlive(); i++) {
            if (log().contains(" ready,")) return;
            Thread.sleep(50);
        }
        fail(log());
    }

    @Test
    void disabledByDefaultAndNoFallbackPort() throws Exception {
        try (var socket = new ServerSocket()) {
            socket.bind(new InetSocketAddress("127.0.0.1", ports[2]));
            start();
            ready();
            assertFalse(log().contains("JDBC listening"));
            stop();
            start("--jdbc");
            assertTrue(process.waitFor(40, TimeUnit.SECONDS), log());
            assertNotEquals(0, process.exitValue());
            assertTrue(log().contains("JDBC not started"), log());
            assertFalse(log().contains(" ready,"));
        }
    }

    @Test
    void theDistributionServesOnlySelectedMapsFromAnotherMember() throws Exception {
        String password = "jdbc-reader-123456";
        Path file = Files.writeString(dir.resolve("readers"), "desk:" + password + ":orders\n");
        start("--jdbc", "--jdbc-readers-file=" + file);
        ready();
        String url = "jdbc:legio://127.0.0.1:" + ports[2];
        assertThrows(
                SQLException.class,
                () -> DriverManager.getConnection(url, "desk", "wrong").close());
        try (var node = LegioNode.start(LegioConfig.builder()
                        .clusterName(cluster)
                        .multicast(false)
                        .persistIdentity(false)
                        .service(Datasets.SERVICE)
                        .publicAddress("127.0.0.1")
                        .bindAddress("127.0.0.1")
                        .port(ports[3])
                        .seeds(seed)
                        .build());
                var connection = DriverManager.getConnection(url, "desk", password);
                var statement = connection.createStatement()) {
            for (int i = 0; i < 600 && (!node.isReady() || node.members().size() != 2); i++) Thread.sleep(50);
            assertEquals(2, node.members().size(), log());
            var schema = SqlSchema.of(new SqlColumn("id", SqlType.INTEGER));
            node.<Integer, Row>memberMap("orders").put(42, new Row(List.of("id"), List.of(42)));
            SqlMaps.of(node).declare("orders", schema);
            SqlMaps.of(node).declare("hidden", schema);
            try (var rs = statement.executeQuery("SELECT id FROM orders")) {
                assertTrue(rs.next());
                assertEquals(42, rs.getInt(1));
                assertFalse(rs.next());
            }
            assertThrows(SQLException.class, () -> statement.executeQuery("SELECT id FROM hidden"));
            assertThrows(SQLException.class, () -> statement.executeUpdate("DELETE FROM orders WHERE id=42"));
        }
        stop();
        assertFalse(log().contains(password));
        try (var socket = new ServerSocket()) {
            socket.bind(new InetSocketAddress("127.0.0.1", ports[2]));
        }
    }

    @Test
    void destructiveGrantsAreExplicitAndScopedToWritableTables() {
        var named = JdbcSettings.fromEnvironment(
                Map.of(
                        "LEGIO_JDBC",
                        "true",
                        "LEGIO_JDBC_READERS",
                        "writer:abcdefghijklmnop:t:write=t\nadmin:abcdefghijklmnop:t:write=t:destroy=t"),
                HttpSecurity.NONE);
        assertEquals(List.of("t"), named.readers().get("admin").destructive());
        assertTrue(named.readers().get("writer").destructive().isEmpty());
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcSettings.fromEnvironment(
                        Map.of(
                                "LEGIO_JDBC",
                                "true",
                                "LEGIO_JDBC_READERS",
                                "user:abcdefghijklmnop:t:write=t:destroy=other"),
                        HttpSecurity.NONE));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcSettings.fromEnvironment(
                        Map.of("LEGIO_JDBC", "true", "LEGIO_JDBC_DESTRUCTIVE_TABLES", "t"), HttpSecurity.NONE));
    }

    @Test
    void settingsFailClosed() {
        var local = JdbcSettings.fromEnvironment(Map.of("LEGIO_JDBC", "true"), HttpSecurity.NONE);
        assertEquals(8765, local.address().getPort());
        assertTrue(local.address().getAddress().isLoopbackAddress());
        assertTrue(local.tables().isEmpty());
        for (var env : List.of(
                Map.of("LEGIO_JDBC", "maybe"),
                Map.of("LEGIO_JDBC", "true", "LEGIO_JDBC_PORT", "65536"),
                Map.of("LEGIO_JDBC", "true", "LEGIO_JDBC_MAX_ROWS", "0"),
                Map.of("LEGIO_JDBC", "true", "LEGIO_JDBC_BIND_ADDRESS", "0.0.0.0"),
                Map.of("LEGIO_JDBC", "true", "LEGIO_JDBC_READERS", ""),
                Map.of("LEGIO_JDBC", "true", "LEGIO_JDBC_TABLES", "a,A"),
                Map.of("LEGIO_JDBC", "true", "LEGIO_JDBC_READERS", "user:supersecret:orders"),
                Map.of(
                        "LEGIO_JDBC",
                        "true",
                        "LEGIO_JDBC_TABLES",
                        "orders",
                        "LEGIO_JDBC_READERS",
                        "user:supersecret123456:orders"))) {
            var failure = assertThrows(
                    IllegalArgumentException.class, () -> JdbcSettings.fromEnvironment(env, HttpSecurity.NONE));
            assertFalse(failure.getMessage().contains("supersecret"));
        }
    }

    @Test
    void catalogAndDataSurviveACompleteRestart() throws Exception {
        String url = "jdbc:legio://127.0.0.1:" + ports[2];
        String[] flags = {
            "--jdbc",
            "--jdbc-writable-tables=customers",
            "--jdbc-persistent-catalog",
            "--persistent-maps=customers",
            "--data-dir=" + dir.resolve("disk")
        };
        start(flags);
        ready();
        try (var c = DriverManager.getConnection(url);
                var s = c.createStatement()) {
            assertEquals(0, s.executeUpdate("CREATE TABLE customers (id BIGINT PRIMARY KEY, city VARCHAR(64))"));
            assertEquals(1, s.executeUpdate("INSERT INTO customers VALUES(42,'Lyon')"));
        }
        stop();
        start(flags);
        ready();
        try (var c = DriverManager.getConnection(url);
                var s = c.createStatement()) {
            try (var rs = s.executeQuery("SELECT city FROM customers WHERE id=42")) {
                assertTrue(rs.next(), log());
                assertEquals("Lyon", rs.getString(1));
            }
            assertEquals(1, s.executeUpdate("UPDATE customers SET city='Paris' WHERE id=42"));
        }
    }
}
