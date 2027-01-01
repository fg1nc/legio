package io.fginc.legio.server;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;
import java.net.BindException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.Executors;

/**
 * The {@code /health} routes, open to every caller. The HTTP API always serves them. With {@code
 * LEGIO_HTTP_PROBE_PORT}, a second port serves them and nothing else, at the address of the API. That
 * port has connections of its own: an orchestrator that probes it gets its answer however many clients
 * the API has. It speaks plain HTTP even when the API has TLS, so that a probe depends on no
 * certificate: its answers tell a state, never data. Keep it for the orchestrator.
 */
final class HealthProbes implements AutoCloseable {
    static final String PORT = "LEGIO_HTTP_PROBE_PORT";

    private final HttpServer server;

    private HealthProbes(HttpServer server) {
        this.server = server;
    }

    /**
     * The port in {@value #PORT}, 0 for any free one, or null when it is unset or blank: no second port.
     *
     * @throws IllegalArgumentException when it is not a port; the message names the variable
     */
    static Integer port(Map<String, String> env) {
        String setting = env.get(PORT);
        return setting == null || setting.isBlank() ? null : LegioServer.port(PORT, setting);
    }

    /**
     * Serves the probes alone on {@code port}.
     *
     * @param address where to listen, or null for the same default as the API ({@link HttpAddress#choose})
     */
    static HealthProbes start(LegioNode legio, InetAddress address, int port, HttpSecurity security)
            throws IOException {
        InetAddress listen = HttpAddress.choose(address, security);
        HttpServer server;
        try {
            // macOS would share the port with a program that holds it on every interface.
            if (address == null && listen.isLoopbackAddress()) {
                HttpAddress.probe(new InetSocketAddress(HttpAddress.ALL, port));
            }
            server = HttpServer.create(new InetSocketAddress(listen, port), 0);
        } catch (BindException e) {
            throw new BindException("Port " + port + " already in use: free it or set " + PORT);
        }
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        serve(server, legio);
        server.start();
        return new HealthProbes(server);
    }

    /** Adds the routes to {@code server}. */
    static void serve(HttpServer server, LegioNode legio) {
        server.createContext("/health/safe/", new SafetyProbe(legio));
        server.createContext("/health/live", ex -> Http.send(ex, 200, "UP"));
        server.createContext("/health/ready", ex -> {
            var headers = ex.getResponseHeaders();
            headers.set("Cache-Control", "no-store");
            headers.set(ServiceWire.PROTOCOL_HEADER, ServiceWire.PROTOCOL);
            headers.set(ServiceWire.CAPABILITIES_HEADER, ServiceWire.capabilities(legio.capabilities()));
            if (legio.inMaintenance()) Http.send(ex, 503, "MAINTENANCE");
            else Http.send(ex, legio.isReady() ? 200 : 503, legio.isReady() ? "READY" : "JOINING");
        });
    }

    int port() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
