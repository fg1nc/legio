package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpContext;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.reports.WebTheme;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Executor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Everything the server serves is described in {@code clients/openapi.yaml}, or left out of it here on purpose.
 * The requests of the Java and Python clients are compared with it one by one by {@code clients/parity}.
 */
@Timeout(60)
class OpenApiContextsTest {
    /**
     * Served for the web console, the command line, a browser or a probe: no promise to the clients. {@code /v1/}
     * remains the recommended map API. The legacy PUT is documented to guide migration from {@code ttl}.
     */
    private static final Set<String> NOT_DESCRIBED = Set.of(
            "/",
            "/api/network",
            "/api/observatory",
            "/api/observatory/about",
            "/api/observatory/batches",
            "/api/observatory/compute",
            "/api/observatory/cp",
            "/api/observatory/diagnostic.zip",
            "/api/observatory/history",
            "/api/observatory/jvm",
            "/api/observatory/key",
            "/api/observatory/link",
            "/api/observatory/streams",
            "/api/observatory/traffic",
            "/api/observatory/views",
            "/api/observatory/workflows",
            "/applications",
            "/cluster/audit",
            "/cluster/logs",
            "/cluster/logs/recent",
            "/cluster/tls",
            "/health/live",
            "/health/safe/",
            "/members",
            "/stats/");

    @Test
    void everyContextIsDescribedOrLeftOutOnPurpose() throws Exception {
        var served = new TreeSet<String>();
        try (var node = LegioNode.start(LegioConfig.builder()
                        .bindAddress("127.0.0.1")
                        .port(TestPorts.one())
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var _ = HttpApi.start(
                        node,
                        new Recorder(HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0), served),
                        true,
                        HttpSecurity.NONE,
                        null,
                        HttpKeyLimit.fromEnvironment(Map.of()),
                        null,
                        WebTheme.DEFAULT,
                        HttpApi.NO_TELEMETRY,
                        null,
                        DurableBatchesApi.DEFAULT_OBJECTS)) {
            assertTrue(served.size() > NOT_DESCRIBED.size(), served.toString());
        }
        var paths = OpenApi.object("paths").keySet();
        served.removeIf(context -> {
            String below = context.endsWith("/") ? context : context + "/";
            return !context.equals("/")
                    && paths.stream().anyMatch(path -> path.equals(context) || path.startsWith(below));
        });
        assertEquals(new TreeSet<>(NOT_DESCRIBED), served, "describe it in clients/openapi.yaml, or leave it out here");
    }

    /** Notes the path of every context. */
    private static final class Recorder extends HttpServer {
        private final HttpServer real;
        private final Set<String> paths;

        Recorder(HttpServer real, Set<String> paths) {
            this.real = real;
            this.paths = paths;
        }

        @Override
        public HttpContext createContext(String path, HttpHandler handler) {
            paths.add(path);
            return real.createContext(path, handler);
        }

        @Override
        public HttpContext createContext(String path) {
            paths.add(path);
            return real.createContext(path);
        }

        @Override
        public void bind(InetSocketAddress address, int backlog) throws IOException {
            real.bind(address, backlog);
        }

        @Override
        public void start() {
            real.start();
        }

        @Override
        public void setExecutor(Executor executor) {
            real.setExecutor(executor);
        }

        @Override
        public Executor getExecutor() {
            return real.getExecutor();
        }

        @Override
        public void stop(int delay) {
            real.stop(delay);
        }

        @Override
        public void removeContext(String path) {
            real.removeContext(path);
        }

        @Override
        public void removeContext(HttpContext context) {
            real.removeContext(context);
        }

        @Override
        public InetSocketAddress getAddress() {
            return real.getAddress();
        }
    }
}
