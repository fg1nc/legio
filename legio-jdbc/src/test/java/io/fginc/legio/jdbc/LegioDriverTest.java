package io.fginc.legio.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLInvalidAuthorizationSpecException;
import java.util.Base64;
import java.util.List;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.calcite.avatica.AvaticaSeverity;
import org.apache.calcite.avatica.ConnectionPropertiesImpl;
import org.apache.calcite.avatica.Meta;
import org.apache.calcite.avatica.MetaImpl;
import org.apache.calcite.avatica.remote.ProtobufTranslationImpl;
import org.apache.calcite.avatica.remote.Service;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(20)
class LegioDriverTest {
    @Test
    void jdbcDiscoversTheDriver() throws SQLException {
        assertTrue(
                ServiceLoader.load(Driver.class).stream().anyMatch(provider -> provider.type() == LegioDriver.class));
        var driver = DriverManager.getDriver("jdbc:legio://127.0.0.1:8765");
        assertInstanceOf(LegioDriver.class, driver);
        assertNull(driver.connect("jdbc:postgresql://db/orders", new Properties()));
        assertFalse(driver.jdbcCompliant());
    }

    @Test
    void pinsLocalhostAndRequiresExplicitTlsElsewhere() {
        assertEquals("http://127.0.0.1:8765/avatica", LegioDriver.endpoint("jdbc:legio://localhost:8765/"));
        assertEquals("http://[::1]:8765/avatica", LegioDriver.endpoint("jdbc:legio://[::1]:8765"));
        assertEquals(
                "https://db.example.org:443/avatica", LegioDriver.endpoint("jdbc:legio:https://db.example.org:443"));
        assertEquals(
                "https://[2001:db8::1]:8765/avatica", LegioDriver.endpoint("jdbc:legio:https://[2001:db8::1]:8765"));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "//localhost:0",
                "//localhost:65536",
                "//localhost",
                "//127.0.0.1:8/jdbc:mysql://db/private",
                "//localhost.example:8765",
                "//127.0.0.1@db.example.org:123",
                "//[::2]:8765",
                "//0.0.0.0:8765",
                "//localhost:8;factory=secret",
                "//localhost:8/%3Burl=secret",
                "//localhost:8?password=secret",
                "https://a:secret@db.example:443",
                "https://db.example:443#secret",
                "https://db.example:443/other",
                "https://db.example:443;factory=secret",
                "https://db.example:443//",
                "https://db.example:-1"
            })
    void rejectsUntrustedUrls(String suffix) {
        var driver = new LegioDriver();
        String url = "jdbc:legio:" + suffix;
        assertFalse(driver.acceptsURL(url));
        SQLException error = assertThrows(SQLException.class, () -> driver.connect(url, null));
        assertEquals("08001", error.getSQLState());
        assertFalse(error.getMessage().contains("secret"));
    }

    @Test
    void invalidCredentialsAreRejectedBeforeOpeningTheSocket() {
        var info = new Properties();
        info.setProperty("user", "u:ser");
        info.setProperty("password", "do-not-log");
        var driver = new LegioDriver();
        String url = "jdbc:legio://localhost:8765";
        var error = assertThrows(SQLInvalidAuthorizationSpecException.class, () -> driver.connect(url, info));
        assertEquals("28000", error.getSQLState());
        assertFalse(error.getMessage().contains("do-not-log"));
        assertNull(driver.getPropertyInfo(url, info)[1].value);
        info.remove("user");
        assertThrows(SQLInvalidAuthorizationSpecException.class, () -> driver.connect(url, info));
    }

    @Test
    void sendsOnlyBasicCredentialsInTheHeaderAndNoClientOptionsToTheServer() throws Exception {
        var requests = new CopyOnWriteArrayList<String>();
        var headers = new CopyOnWriteArrayList<String>();
        var opening = new AtomicReference<Service.OpenConnectionRequest>();
        var translator = new ProtobufTranslationImpl();
        var server = localServer();
        server.createContext("/", exchange -> {
            try (exchange) {
                requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
                headers.add(exchange.getRequestHeaders().getFirst("Authorization"));
                var request = translator.parseRequest(exchange.getRequestBody().readAllBytes());
                byte[] result;
                if (request instanceof Service.OpenConnectionRequest open) {
                    opening.set(open);
                    result = translator.serializeResponse(new Service.OpenConnectionResponse());
                } else if (request instanceof Service.CloseConnectionRequest) {
                    result = translator.serializeResponse(new Service.CloseConnectionResponse());
                } else {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                exchange.sendResponseHeaders(200, result.length);
                exchange.getResponseBody().write(result);
            }
        });
        server.start();
        try {
            var info = new Properties();
            info.setProperty("user", "élève");
            info.setProperty("password", "p;a:ss");
            info.setProperty("url", "http://127.0.0.1:1");
            info.setProperty("factory", "never.load.this");
            info.setProperty("httpclient_factory", "nor.this");
            info.setProperty("secret", "stay-local");
            try (var connection = DriverManager.getConnection(url(server), info)) {
                assertFalse(connection.isClosed());
                var meta = connection.getMetaData();
                assertEquals("Legio", meta.getDatabaseProductName());
                assertEquals("Legio JDBC Driver", meta.getDriverName());
                var registered = DriverManager.getDriver(url(server));
                assertEquals(registered.getMajorVersion(), meta.getDriverMajorVersion());
                assertEquals(registered.getMinorVersion(), meta.getDriverMinorVersion());
                assertTrue(meta.getDriverVersion()
                        .startsWith(meta.getDriverMajorVersion() + "." + meta.getDriverMinorVersion() + "."));
            }
            assertEquals(List.of("POST /avatica", "POST /avatica"), requests);
            String basic =
                    "Basic " + Base64.getEncoder().encodeToString("élève:p;a:ss".getBytes(StandardCharsets.UTF_8));
            assertEquals(List.of(basic, basic), headers);
            assertEquals("p;a:ss", info.getProperty("password"));
            var sent = opening.get().info;
            assertTrue(sent == null || sent.keySet().stream().allMatch("avatica.statement.retries"::equals));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void anOlderServerKeepsTheStandardEmptyPrimaryKeyResult() throws Exception {
        var server = localServer();
        var wire = new ProtobufTranslationImpl();
        var probes = new AtomicInteger();
        server.createContext("/avatica", exchange -> {
            try (exchange) {
                var request = wire.parseRequest(exchange.getRequestBody().readAllBytes());
                Service.Response response;
                if (request instanceof Service.OpenConnectionRequest) {
                    response = new Service.OpenConnectionResponse();
                } else if (request instanceof Service.TablesRequest tables) {
                    probes.incrementAndGet();
                    // A server without key metadata returns an empty set of ordinary tables
                    // for the unknown catalog/type pair.
                    var signature = Meta.Signature.create(
                            List.of(MetaImpl.columnMetaData("TABLE_NAME", 0, String.class, false)),
                            "",
                            List.of(),
                            Meta.CursorFactory.LIST,
                            Meta.StatementType.SELECT);
                    response = new Service.ResultSetResponse(
                            tables.connectionId, 1, true, signature, Meta.Frame.EMPTY, -1, null);
                } else if (request instanceof Service.ConnectionSyncRequest) {
                    response = new Service.ConnectionSyncResponse(
                            new ConnectionPropertiesImpl(true, true, 0, null, null), null);
                } else if (request instanceof Service.CreateStatementRequest create) {
                    response = new Service.CreateStatementResponse(create.connectionId, 2, null);
                } else if (request instanceof Service.CloseStatementRequest) {
                    response = new Service.CloseStatementResponse();
                } else if (request instanceof Service.CloseConnectionRequest) {
                    response = new Service.CloseConnectionResponse();
                } else {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                byte[] result = wire.serializeResponse(response);
                exchange.sendResponseHeaders(200, result.length);
                exchange.getResponseBody().write(result);
            }
        });
        server.start();
        try (var connection = DriverManager.getConnection(url(server));
                var keys = connection.getMetaData().getPrimaryKeys(null, null, "orders")) {
            assertEquals(1, probes.get());
            assertEquals(6, keys.getMetaData().getColumnCount());
            assertEquals("KEY_SEQ", keys.getMetaData().getColumnLabel(5));
            assertFalse(keys.next());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void preservesSqlStateFromAnAvaticaErrorResponse() throws IOException {
        var server = localServer();
        var response = new ProtobufTranslationImpl()
                .serializeResponse(new Service.ErrorResponse(
                        List.of(), "Session rejected", 0, "08004", AvaticaSeverity.ERROR, null));
        server.createContext("/avatica", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                exchange.sendResponseHeaders(500, response.length);
                exchange.getResponseBody().write(response);
            }
        });
        server.start();
        try {
            var error = assertThrows(SQLException.class, () -> DriverManager.getConnection(url(server)));
            assertEquals("08004", error.getSQLState());
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 307, 401, 403, 503})
    void doesNotFollowRedirectsOrReplayOnTransportFailure(int status) throws IOException {
        var calls = new AtomicInteger();
        var server = localServer();
        server.createContext("/", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                if (calls.incrementAndGet() > 1) {
                    exchange.sendResponseHeaders(400, -1);
                } else if (status > 0) {
                    exchange.getResponseHeaders().set("Location", "/elsewhere");
                    exchange.sendResponseHeaders(status, -1);
                }
            }
        });
        server.start();
        try {
            var error = assertThrows(SQLException.class, () -> DriverManager.getConnection(url(server)));
            assertEquals(1, calls.get());
            assertEquals(
                    switch (status) {
                        case 401 -> "28000";
                        case 403 -> "42501";
                        default -> "08001";
                    },
                    error.getSQLState());
        } finally {
            server.stop(0);
        }
    }

    private static HttpServer localServer() throws IOException {
        return HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    }

    private static String url(HttpServer server) {
        return "jdbc:legio://localhost:" + server.getAddress().getPort();
    }
}
