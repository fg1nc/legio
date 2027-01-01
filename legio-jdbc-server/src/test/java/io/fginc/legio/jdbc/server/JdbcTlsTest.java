package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JdbcTlsTest {
    private static final String PASSWORD = "test-only";
    private static final Path BIN = Path.of(System.getProperty("java.home"), "bin");

    @Test
    void authenticatesAndReadsOverTls(@TempDir Path dir) throws Exception {
        Path store = dir.resolve("server.p12");
        run(
                dir,
                BIN.resolve("keytool").toString(),
                "-genkeypair",
                "-alias",
                "server",
                "-keyalg",
                "EC",
                "-groupname",
                "secp256r1",
                "-dname",
                "CN=localhost",
                "-ext",
                "san=ip:127.0.0.1",
                "-validity",
                "2",
                "-storetype",
                "PKCS12",
                "-keystore",
                store.toString(),
                "-storepass",
                PASSWORD);
        var keys = KeyStore.getInstance(store.toFile(), PASSWORD.toCharArray());
        var managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        managers.init(keys, PASSWORD.toCharArray());
        var tls = SSLContext.getInstance("TLS");
        tls.init(managers.getKeyManagers(), null, null);

        Path trust = dir.resolve("client.p12");
        var certificates = KeyStore.getInstance("PKCS12");
        certificates.load(null, null);
        certificates.setCertificateEntry("server", keys.getCertificate("server"));
        try (var out = Files.newOutputStream(trust)) {
            certificates.store(out, PASSWORD.toCharArray());
        }

        try (var node = JdbcDemo.member("jdbc-tls-" + UUID.randomUUID(), TestPorts.free(1)[0])) {
            node.<Integer, Row>memberMap("orders").put(42, Row.of(List.of("id"), 42));
            SqlMaps.of(node).declare("orders", SqlSchema.of(new SqlColumn("id", SqlType.INTEGER)));
            try (var server = JdbcServer.on(node)
                    .bind(new InetSocketAddress("127.0.0.1", 0))
                    .tls(tls)
                    .reader("reader", "sésame-test-only-123456"::equals, "orders")
                    .start()) {
                String url = "jdbc:legio:https://127.0.0.1:" + server.address().getPort();
                var trustManager = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                trustManager.init(certificates);
                var client = SSLContext.getInstance("TLS");
                client.init(null, trustManager.getTrustManagers(), null);
                try (var socket = (SSLSocket) client.getSocketFactory()
                        .createSocket("127.0.0.1", server.address().getPort())) {
                    socket.setSoTimeout(5000);
                    socket.setEnabledProtocols(new String[] {"TLSv1.2"});
                    assertThrows(SSLHandshakeException.class, socket::startHandshake);
                }
                // The driver runs with its own trust store in the child JVM.
                run(
                        dir,
                        BIN.resolve("java").toString(),
                        "-Djavax.net.ssl.trustStore=" + trust,
                        "-Djavax.net.ssl.trustStorePassword=" + PASSWORD,
                        "-cp",
                        System.getProperty("legio.jdbc.test.classpath", System.getProperty("java.class.path")),
                        JdbcTlsTest.class.getName(),
                        url);
            }
        }
    }

    public static void main(String[] args) throws SQLException {
        var denied = assertThrows(SQLException.class, () -> DriverManager.getConnection(args[0], "reader", "wrong"));
        assertEquals("28000", denied.getSQLState());
        try (var connection = DriverManager.getConnection(args[0], "reader", "sésame-test-only-123456");
                var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT id FROM orders")) {
            assertTrue(rows.next());
            assertEquals(42, rows.getInt(1));
            assertFalse(rows.next());
        }
    }

    private static void run(Path dir, String... command) throws Exception {
        Path output = dir.resolve("output.log");
        var process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(output.toFile())
                .start();
        try {
            assertTrue(process.waitFor(45, TimeUnit.SECONDS), "Timed out running " + command[0]);
            assertEquals(0, process.exitValue(), Files.readString(output));
        } finally {
            process.destroyForcibly();
        }
    }
}
