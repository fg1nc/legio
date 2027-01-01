package io.fginc.legio.jdbc.server;

import com.sun.net.httpserver.BasicAuthenticator;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.sql.SqlMaps;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import javax.net.ssl.SSLContext;
import org.apache.calcite.avatica.AvaticaSeverity;
import org.apache.calcite.avatica.metrics.noop.NoopMetricsSystem;
import org.apache.calcite.avatica.remote.LocalService;
import org.apache.calcite.avatica.remote.ProtobufHandler;
import org.apache.calcite.avatica.remote.ProtobufTranslationImpl;
import org.apache.calcite.avatica.remote.Service;

/**
 * Avatica endpoint on an existing Legio member. Maps are read-only unless explicitly granted for writing. The server never owns or closes the member.
 *
 * <pre>{@code
 * try (var server = JdbcServer.on(node).localTables("orders").start()) {
 *     // connect to jdbc:legio://127.0.0.1:8765
 * }
 * }</pre>
 */
public final class JdbcServer implements AutoCloseable {
    /** Map to persist on all members for recovery of SQL definitions, independently of table data. */
    public static final String CATALOG_MAP = SqlMaps.DECLARED;

    private static final String PATH = "/avatica";
    private static final int REQUEST_LIMIT = 1024 * 1024;
    private static final String LOCAL = "";
    private final HttpServer http;
    private final Map<String, Endpoint> endpoints = new HashMap<>();
    private final Semaphore inFlight = new Semaphore(32);
    private final ScheduledExecutorService cleaner = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("legio-jdbc-purge").factory());
    private boolean closed;

    /** Configures a server. Binding and exposure are explicit. */
    public static Builder on(LegioNode node) {
        return new Builder(Objects.requireNonNull(node));
    }

    /** Address actually bound, including the allocated port when the builder requested port zero. */
    public InetSocketAddress address() {
        return http.getAddress();
    }

    private record Reader(Predicate<String> password, Set<String> tables) {
        Reader {
            Objects.requireNonNull(password);
            if (tables.stream().anyMatch(String::isBlank)) {
                throw new IllegalArgumentException("Blank SQL map name");
            }
        }
    }

    /** Builds a server on 127.0.0.1:8765 by default. */
    public static final class Builder {
        private final LegioNode node;
        private final Map<String, Reader> readers = new HashMap<>();
        private InetSocketAddress address = new InetSocketAddress("127.0.0.1", 8765);
        private int maxRows = 100_000;
        private SSLContext tls;
        private boolean discover;
        private ReadCursor.Limits limits = ReadCursor.Limits.SERVER;
        private final Map<String, Set<String>> grants = new HashMap<>();
        private final Map<String, Set<String>> destructive = new HashMap<>();

        /** In addition to write access, authorize DROP and TRUNCATE for these managed tables.
         * Use the empty name for anonymous local access. */
        public Builder destructiveTables(String identity, String... names) {
            destructive.put(identity, Set.of(names));
            return this;
        }

        /** Discover Row maps in each grant. An empty local list discovers all application maps. */
        public Builder discoverMaps(boolean enabled) {
            discover = enabled;
            return this;
        }

        /** Allow creation and single-key writes on named tables for an existing identity.
         * Use the empty name for anonymous local access. */
        public Builder writableTables(String identity, String... names) {
            var set = Set.of(names);
            if (set.stream().anyMatch(n -> n.isBlank() || n.startsWith(LegioConfig.RESERVED_MAP_PREFIX)))
                throw new IllegalArgumentException("Invalid writable table");
            grants.put(identity, set);
            return this;
        }

        private Builder(LegioNode node) {
            this.node = node;
        }

        /** A non-loopback listener requires TLS and named readers. */
        public Builder bind(InetSocketAddress bind) {
            if (bind.isUnresolved()) throw new IllegalArgumentException("Resolve the JDBC address before binding");
            address = bind;
            return this;
        }

        /** Use HTTPS with the supplied server context. */
        public Builder tls(SSLContext context) {
            tls = Objects.requireNonNull(context);
            return this;
        }

        /** Fail a query that exceeds this many rows, rather than silently truncating the result. */
        public Builder maxRows(int limit) {
            if (limit < 1) throw new IllegalArgumentException("maxRows must be positive");
            maxRows = limit;
            return this;
        }

        /** Allow unauthenticated access from the local machine only. An empty list publishes no maps. Mutually exclusive with named readers. */
        public Builder localTables(String... tables) {
            readers.put(LOCAL, new Reader(ignored -> false, Set.of(tables)));
            return this;
        }

        /**
         * Grant access to named maps for one HTTP Basic identity. The password verifier is invoked
         * for every request, including page fetches. It must be thread safe and must not log secrets.
         */
        public Builder reader(String name, Predicate<String> verify, String... tables) {
            if (tables.length == 0) throw new IllegalArgumentException("Select at least one named SQL map");
            if (name.isBlank() || name.contains(":") || name.chars().anyMatch(Character::isISOControl)) {
                throw new IllegalArgumentException("Invalid reader name");
            }
            if (readers.putIfAbsent(name, new Reader(verify, Set.of(tables))) != null) {
                throw new IllegalArgumentException("Duplicate JDBC reader");
            }
            return this;
        }

        /** Shorter cursor times, for tests only. */
        Builder limits(ReadCursor.Limits times) {
            limits = times;
            return this;
        }

        /** Start serving the configured tables. Close the returned server before closing its member. */
        public JdbcServer start() throws IOException {
            boolean anonymous = readers.containsKey(LOCAL);
            if (readers.isEmpty() || (anonymous && readers.size() != 1)) {
                throw new IllegalStateException("Select either local tables or named readers");
            }
            if (!address.getAddress().isLoopbackAddress() && (anonymous || tls == null)) {
                throw new IllegalStateException("Remote JDBC requires TLS and named readers");
            }
            if (!readers.keySet().containsAll(grants.keySet()))
                throw new IllegalStateException("Unknown JDBC identity");
            destructive.forEach((name, tables) -> {
                if (!readers.containsKey(name)
                        || !grants.getOrDefault(name, Set.of()).containsAll(tables)) {
                    throw new IllegalStateException(
                            "DROP and TRUNCATE require explicit write access to the same tables");
                }
            });
            return new JdbcServer(
                    node, address, tls, maxRows, Map.copyOf(readers), discover, grants, destructive, limits);
        }
    }

    private JdbcServer(
            LegioNode node,
            InetSocketAddress address,
            SSLContext tls,
            int maxRows,
            Map<String, Reader> readers,
            boolean discover,
            Map<String, Set<String>> grants,
            Map<String, Set<String>> destructive,
            ReadCursor.Limits limits)
            throws IOException {
        var maps = SqlMaps.of(node);
        readers.forEach((name, reader) -> {
            var writes = grants.getOrDefault(name, Set.of());
            var selected = new HashSet<>(reader.tables());
            selected.addAll(writes);
            endpoints.put(
                    name,
                    new Endpoint(
                            new MapCatalog(node, maps, Set.copyOf(selected), discover),
                            writes,
                            destructive.getOrDefault(name, Set.of()),
                            maxRows,
                            limits));
        });
        if (tls == null) {
            http = HttpServer.create(address, 32);
        } else {
            var https = HttpsServer.create(address, 32);
            https.setHttpsConfigurator(new HttpsConfigurator(tls));
            http = https;
        }
        var context = http.createContext(PATH, this::handle);
        if (!readers.containsKey(LOCAL)) {
            context.setAuthenticator(new BasicAuthenticator("Legio SQL", StandardCharsets.UTF_8) {
                @Override
                public boolean checkCredentials(String name, String password) {
                    var reader = readers.get(name);
                    return reader != null
                            && !password.isEmpty()
                            && reader.password().test(password);
                }
            });
        }
        http.setExecutor(task -> Thread.ofVirtual().name("legio-jdbc").start(task));
        http.start();
        cleaner.scheduleWithFixedDelay(
                () -> endpoints.values().forEach(e -> e.meta.purge(System.nanoTime())),
                limits.idle() / 4,
                limits.idle() / 4,
                TimeUnit.NANOSECONDS);
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!PATH.equals(exchange.getRequestURI().getRawPath())) {
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            if (!exchange.getRequestMethod().equals("POST")) {
                exchange.getResponseHeaders().set("Allow", "POST");
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            var headers = exchange.getRequestHeaders();
            String type = headers.getFirst("Content-Type");
            if (type == null
                    || !"application/octet-stream".equalsIgnoreCase(type.split(";", 2)[0].trim())
                    || headers.containsKey("Origin")) {
                exchange.sendResponseHeaders(415, -1);
                return;
            }
            if (!inFlight.tryAcquire()) {
                exchange.sendResponseHeaders(429, -1);
                return;
            }
            try {
                byte[] request = exchange.getRequestBody().readNBytes(REQUEST_LIMIT + 1);
                if (request.length > REQUEST_LIMIT) {
                    exchange.sendResponseHeaders(413, -1);
                    return;
                }
                String user = exchange.getPrincipal() == null
                        ? LOCAL
                        : exchange.getPrincipal().getUsername();
                endpoints.get(user).handle(exchange, request);
            } finally {
                inFlight.release();
            }
        }
    }

    // One session registry per identity. A copied connection or statement handle is useless to another reader.
    private static final class Endpoint {
        private final ReadMeta meta;
        private final ProtobufTranslationImpl wire = new ReadProtobuf();
        private final ProtobufHandler handler;

        Endpoint(MapCatalog catalog, Set<String> writes, Set<String> destructive, int limit, ReadCursor.Limits limits) {
            meta = new ReadMeta(catalog.node(), catalog, limit, writes, destructive, limits);
            handler = new ProtobufHandler(new LocalService(meta), wire, NoopMetricsSystem.getInstance());
        }

        void handle(HttpExchange exchange, byte[] request) throws IOException {
            var reply = handler.apply(request);
            byte[] data = reply.getResponse();
            if (reply.getStatusCode() != 200) {
                // Avatica normally ships a stack trace and nested causes back to the caller.
                var error = (Service.ErrorResponse) wire.parseResponse(data);
                boolean known = !Service.ErrorResponse.UNKNOWN_SQL_STATE.equals(error.sqlState);
                data = wire.serializeResponse(new Service.ErrorResponse(
                        List.of(),
                        known ? error.errorMessage : "Legio rejected the JDBC request",
                        error.errorCode,
                        known ? error.sqlState : "HY000",
                        AvaticaSeverity.ERROR,
                        null));
            }
            exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            exchange.sendResponseHeaders(reply.getStatusCode(), data.length);
            exchange.getResponseBody().write(data);
        }
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        cleaner.shutdownNow();
        http.stop(0);
        endpoints.values().forEach(e -> e.meta.close());
    }
}
