package io.fginc.legio.test;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.api.Legio;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.nuntius.NuntiusConfig;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/** The same injected-client contract runs inside each framework. */
public final class ClientServer implements AutoCloseable {
    private final HttpServer server;
    private final HttpServer standby;
    private final AtomicInteger probes = new AtomicInteger();

    public ClientServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        standby = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        standby.createContext("/health/ready", ex -> {
            try (ex) {
                probes.incrementAndGet();
                ex.sendResponseHeaders(503, -1);
            }
        });
        server.createContext("/health/ready", ex -> {
            try (ex) {
                ex.getResponseHeaders().set("X-Legio-Protocol", "nuntius/1");
                ex.sendResponseHeaders(200, -1);
            }
        });
        server.createContext("/v1/maps/cities/entries/FR", ex -> {
            try (ex) {
                if (!"Bearer example".equals(ex.getRequestHeaders().getFirst("Authorization"))) {
                    ex.sendResponseHeaders(401, -1);
                    return;
                }
                var bytes = "Paris".getBytes(StandardCharsets.UTF_8);
                ex.sendResponseHeaders(200, bytes.length);
                ex.getResponseBody().write(bytes);
            }
        });
        server.start();
        standby.start();
    }

    public Map<String, Object> properties() {
        return Map.of(NuntiusConfig.SERVERS, origins(), NuntiusConfig.TOKEN, "example");
    }

    public String origins() {
        return "http://127.0.0.1:" + standby.getAddress().getPort() + ", http://127.0.0.1:"
                + server.getAddress().getPort();
    }

    public void verify(Legio client, Nuntius concrete) {
        assertSame(client, concrete);
        assertThrows(ClassNotFoundException.class, () -> Class.forName("io.fginc.legio.LegioNode"));
        assertEquals("Paris", client.map("cities").get("FR"));
        assertEquals(1, probes.get());
    }

    public static void verifyClosed(Legio client) {
        assertThrows(IllegalStateException.class, () -> client.map("cities").get("FR"));
    }

    @Override
    public void close() {
        standby.stop(0);
        server.stop(0);
    }
}
