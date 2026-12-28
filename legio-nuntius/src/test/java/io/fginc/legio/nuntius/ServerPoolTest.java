package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(15)
class ServerPoolTest {
    static final class Node implements AutoCloseable {
        final HttpServer server;
        final URI uri;
        final List<String> calls = new CopyOnWriteArrayList<>();
        volatile int ready = 200;
        volatile String protocol = "nuntius/1";
        volatile int status = 200;
        volatile boolean probeHadCredentials;

        Node(String name) throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
            server.createContext("/health/ready", ex -> {
                try (ex) {
                    if (ex.getRequestHeaders().containsKey("Authorization")) probeHadCredentials = true;
                    if (protocol != null) ex.getResponseHeaders().set("X-Legio-Protocol", protocol);
                    ex.sendResponseHeaders(ready, -1);
                }
            });
            server.createContext("/", ex -> {
                try (ex) {
                    ex.getRequestBody().readAllBytes();
                    String path = ex.getRequestURI().getPath();
                    calls.add(path);
                    if (status == 0) return;
                    String result = path.endsWith("/cp/open")
                            ? ServiceWire.fields(java.util.UUID.randomUUID().toString())
                            : name;
                    byte[] data = result.getBytes(StandardCharsets.UTF_8);
                    ex.sendResponseHeaders(status, data.length);
                    ex.getResponseBody().write(data);
                }
            });
            server.start();
        }

        public void close() {
            server.stop(0);
        }
    }

    @Test
    void switchesBeforeSendingAndKeepsTheSessionWithItsOwner() throws Exception {
        try (var a = new Node("a");
                var b = new Node("b");
                var client = Nuntius.connect(List.of(a.uri, b.uri), "secret")) {
            var map = client.map("cities");
            assertEquals("a", map.get("FR"));
            try (var session = client.openSession(Duration.ofSeconds(30))) {
                a.ready = 503;
                assertEquals("b", map.get("FR"));
                a.ready = 200;
                assertEquals("b", map.get("FR"));
                session.renew();
            }
            assertEquals(
                    List.of(
                            "/v1/maps/cities/entries/FR",
                            "/portable/cp/open",
                            "/portable/cp/renew",
                            "/portable/cp/close"),
                    a.calls);
            b.ready = 503;
            assertEquals("a", map.get("FR"));
            assertFalse(a.probeHadCredentials || b.probeHadCredentials);
        }
    }

    @Test
    void skipsOnlyUnavailableOrIncompatibleOriginsAndRecovers() throws Exception {
        try (var a = new Node("a");
                var b = new Node("b");
                var client = Nuntius.connect(List.of(a.uri, b.uri), null)) {
            var map = client.map("cities");
            a.ready = 403;
            assertInstanceOf(
                    HttpStatusException.class,
                    assertThrows(LegioException.class, () -> map.get("FR")).getCause());
            a.ready = 200;
            a.protocol = null;
            b.protocol = "nuntius/2";
            var error = assertThrows(LegioException.class, () -> map.put("FR", "Paris"));
            assertTrue(error.getMessage().contains("Incompatible"));
            assertTrue(a.calls.isEmpty() && b.calls.isEmpty());
            b.protocol = "nuntius/1";
            assertEquals("b", map.get("FR"));
            b.ready = 503;
            a.ready = 503;
            assertThrows(LegioException.class, () -> map.get("FR"));
            b.ready = 200;
            assertEquals("b", map.get("FR"));
        }
    }

    @Test
    void aLostWriteOrBusinessFailureNeverGoesToTheBackup() throws Exception {
        try (var a = new Node("a");
                var b = new Node("b");
                var client = Nuntius.connect(List.of(a.uri, b.uri), null)) {
            var map = client.map("cities");
            a.status = 0;
            assertThrows(UnknownOutcomeException.class, () -> map.put("FR", "Paris"));
            a.status = 503;
            assertThrows(LegioException.class, () -> map.get("FR"));
            assertEquals(2, a.calls.size());
            assertTrue(b.calls.isEmpty());
        }
    }

    @Test
    void checksAllOriginsBeforeSendingAnything() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> Nuntius.connect(List.of(), null));
        try (var live = new Node("live")) {
            for (String invalid :
                    List.of("http://u:p@host", "http://host/maps", "https://host", "file:///tmp", "http://host?key")) {
                assertThrows(
                        IllegalArgumentException.class,
                        () -> Nuntius.connect(List.of(live.uri, URI.create(invalid)), null));
            }
            URI dead;
            try (var stopped = new Node("stopped")) {
                dead = stopped.uri;
            }
            try (var client = Nuntius.connect(List.of(dead, live.uri), null)) {
                assertEquals("live", client.map("cities").get("FR"));
            }
        }
    }
}
