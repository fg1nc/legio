package io.fginc.legio.jdbc.server;

import com.sun.net.httpserver.Authenticator;
import com.sun.net.httpserver.BasicAuthenticator;
import com.sun.net.httpserver.Filter;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpPrincipal;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.jdbc.server.JdbcOperation.Kind;
import io.fginc.legio.jdbc.server.JdbcOperation.Outcome;
import io.fginc.legio.jdbc.server.internal.AccountNames;
import io.fginc.legio.jdbc.server.internal.SignInLimit;
import io.fginc.legio.sql.SqlMaps;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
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
    private static final String REALM = "Legio SQL";
    private final HttpServer http;
    private final Map<String, Endpoint> endpoints = new HashMap<>();
    // The callers that the sign-in recognizes, as long as they have a session.
    private final Map<String, Endpoint> guests = new ConcurrentHashMap<>();
    private final Function<String, Endpoint> welcome;
    private final SqlMaps maps;
    private final Consumer<JdbcOperation> audit;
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

    /** A caller that the sign-in recognizes, with its rights for this request. */
    private static final class Guest extends HttpPrincipal {
        final JdbcRights rights;

        Guest(String name, JdbcRights rights) {
            super(name, REALM);
            this.rights = rights;
        }
    }

    private record SignIn(Authenticator authenticator, Function<HttpPrincipal, JdbcRights> rights) {}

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
        private SignIn signIn;
        private Consumer<JdbcOperation> audit;

        /**
         * Also accept the callers that this authenticator recognizes, asked for each request after the named readers,
         * which then become optional. The maps they use are those of the cluster that their rights allow. Mutually
         * exclusive with local tables.
         *
         * @param authenticator recognizes the caller of a request. The server replaces its challenge
         * @param rights        what this principal may do, for one request
         */
        public Builder signIn(Authenticator authenticator, Function<HttpPrincipal, JdbcRights> rights) {
            signIn = new SignIn(Objects.requireNonNull(authenticator), Objects.requireNonNull(rights));
            return this;
        }

        /**
         * Report each operation once it is done and before its caller is answered, refusals included. Only a caller
         * that nobody recognizes is answered first. Called by several threads at once. The caller waits for it, and
         * gets no answer after an exception.
         */
        public Builder audit(Consumer<JdbcOperation> listener) {
            audit = Objects.requireNonNull(listener);
            return this;
        }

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

        /** Use HTTPS with TLS 1.3 and the supplied server context. */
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
         * Grant access to named maps for one HTTP Basic identity. Passwords must have at least 16 characters.
         * The verifier checks each eligible password on every request, including page fetches.
         * It must be thread safe and must not log secrets.
         */
        public Builder reader(String name, Predicate<String> verify, String... tables) {
            if (tables.length == 0) throw new IllegalArgumentException("Select at least one named SQL map");
            if (name.isBlank()
                    || AccountNames.reserved(name)
                    || name.contains(":")
                    || name.chars().anyMatch(Character::isISOControl)) {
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
            if (readers.isEmpty() && signIn == null || anonymous && (readers.size() != 1 || signIn != null)) {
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
                    node,
                    address,
                    tls,
                    maxRows,
                    Map.copyOf(readers),
                    discover,
                    grants,
                    destructive,
                    limits,
                    signIn,
                    audit);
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
            ReadCursor.Limits limits,
            SignIn signIn,
            Consumer<JdbcOperation> audit)
            throws IOException {
        this.audit = audit;
        maps = SqlMaps.of(node);
        welcome = name -> new Endpoint(
                new MapCatalog(node, maps, null, discover), new TableRights.SignedIn(maps), maxRows, limits);
        readers.forEach((name, reader) -> {
            var writes = grants.getOrDefault(name, Set.of());
            var selected = new HashSet<>(reader.tables());
            selected.addAll(writes);
            endpoints.put(
                    name,
                    new Endpoint(
                            new MapCatalog(node, maps, Set.copyOf(selected), discover),
                            new TableRights.Granted(writes, destructive.getOrDefault(name, Set.of())),
                            maxRows,
                            limits));
        });
        if (tls == null) {
            http = HttpServer.create(address, 32);
        } else {
            var https = HttpsServer.create(address, 32);
            https.setHttpsConfigurator(new HttpsConfigurator(tls) {
                @Override
                public void configure(HttpsParameters parameters) {
                    var settings = getSSLContext().getDefaultSSLParameters();
                    settings.setProtocols(new String[] {"TLSv1.3"});
                    parameters.setSSLParameters(settings);
                }
            });
            http = https;
        }
        var context = http.createContext(PATH, this::handle);
        if (!readers.containsKey(LOCAL)) {
            var accounts = new BasicAuthenticator(REALM, StandardCharsets.UTF_8) {
                @Override
                public boolean checkCredentials(String name, String password) {
                    var reader = readers.get(name);
                    return reader != null
                            && password.length() >= 16
                            && !password.isBlank()
                            && reader.password().test(password);
                }
            };
            context.setAuthenticator(new SignInLimit(signIn == null ? accounts : new Entrance(accounts, signIn)));
            if (audit != null) context.getFilters().add(new Strangers());
        }
        http.setExecutor(task -> Thread.ofVirtual().name("legio-jdbc").start(task));
        http.start();
        cleaner.scheduleWithFixedDelay(this::purge, limits.idle() / 4, limits.idle() / 4, TimeUnit.NANOSECONDS);
    }

    private void purge() {
        long now = System.nanoTime();
        endpoints.values().forEach(e -> e.meta.purge(now));
        for (String name : guests.keySet()) {
            guests.computeIfPresent(name, (ignored, e) -> {
                e.meta.purge(now);
                return e.requests == 0 && e.meta.unused() ? null : e;
            });
        }
    }

    /** The accounts of this server first, then the sign-in, which decides how to refuse. */
    private static final class Entrance extends Authenticator {
        private final Authenticator accounts;
        private final SignIn signIn;

        Entrance(Authenticator accounts, SignIn signIn) {
            this.accounts = accounts;
            this.signIn = signIn;
        }

        @Override
        public Result authenticate(HttpExchange exchange) {
            try {
                if (accounts.authenticate(exchange) instanceof Success known) return known;
            } catch (RuntimeException malformed) {
                // Not the credentials of an account. Never log them.
            }
            var headers = exchange.getResponseHeaders();
            var result = signIn.authenticator().authenticate(exchange);
            if (result instanceof Success known) {
                headers.remove("WWW-Authenticate");
                var principal = known.getPrincipal();
                return new Success(
                        new Guest(principal.getUsername(), signIn.rights().apply(principal)));
            }
            headers.set("WWW-Authenticate", "Basic realm=\"" + REALM + "\", charset=\"UTF-8\"");
            return result;
        }
    }

    /** The authenticator answers a caller that nobody recognizes by itself: the handler never sees it. */
    private final class Strangers extends Filter {
        @Override
        public String description() {
            return "Report the callers that nobody recognizes";
        }

        @Override
        public void doFilter(HttpExchange exchange, Chain chain) throws IOException {
            var start = Instant.now();
            try {
                chain.doFilter(exchange);
            } finally {
                if (exchange.getPrincipal() == null) {
                    int status = exchange.getResponseCode();
                    report(
                            exchange,
                            start,
                            Kind.CONNECT,
                            List.of(),
                            status < 0 ? Outcome.ERROR : Outcome.REFUSED,
                            status);
                }
            }
        }
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            var start = Instant.now();
            var guest = exchange.getPrincipal() instanceof Guest signedIn ? signedIn : null;
            if (!PATH.equals(exchange.getRequestURI().getRawPath())) {
                refuse(exchange, start, 404);
                return;
            }
            if (!exchange.getRequestMethod().equals("POST")) {
                exchange.getResponseHeaders().set("Allow", "POST");
                refuse(exchange, start, 405);
                return;
            }
            var headers = exchange.getRequestHeaders();
            String type = headers.getFirst("Content-Type");
            if (type == null
                    || !"application/octet-stream".equalsIgnoreCase(type.split(";", 2)[0].trim())
                    || headers.containsKey("Origin")) {
                refuse(exchange, start, 415);
                return;
            }
            if (guest != null && !guest.rights.connect()) {
                refuse(exchange, start, 403);
                return;
            }
            if (!inFlight.tryAcquire()) {
                refuse(exchange, start, 429);
                return;
            }
            try {
                byte[] request = exchange.getRequestBody().readNBytes(REQUEST_LIMIT + 1);
                if (request.length > REQUEST_LIMIT) {
                    refuse(exchange, start, 413);
                } else if (guest == null) {
                    String user = exchange.getPrincipal() == null
                            ? LOCAL
                            : exchange.getPrincipal().getUsername();
                    answer(endpoints.get(user), exchange, start, request, new JdbcCall(null));
                } else {
                    var endpoint = enter(guest.getUsername());
                    try {
                        answer(endpoint, exchange, start, request, new JdbcCall(guest.rights));
                    } finally {
                        leave(guest.getUsername());
                    }
                }
            } finally {
                inFlight.release();
            }
        }
    }

    private Endpoint enter(String guest) {
        return guests.compute(guest, (name, open) -> {
            var endpoint = open == null ? welcome.apply(name) : open;
            endpoint.requests++;
            return endpoint;
        });
    }

    private void leave(String guest) {
        guests.computeIfPresent(guest, (name, open) -> {
            open.requests--;
            return open;
        });
    }

    private void refuse(HttpExchange exchange, Instant start, int status) throws IOException {
        report(exchange, start, status == 403 ? Kind.CONNECT : Kind.UNKNOWN, List.of(), Outcome.REFUSED, status);
        exchange.sendResponseHeaders(status, -1);
    }

    private void answer(Endpoint endpoint, HttpExchange exchange, Instant start, byte[] request, JdbcCall call)
            throws IOException {
        var reply = ScopedValue.where(JdbcCall.CURRENT, call).call(() -> endpoint.handler.apply(request));
        byte[] data = reply.getResponse();
        int status = reply.getStatusCode();
        if (status != 200) {
            // Avatica normally ships a stack trace and nested causes back to the caller.
            var error = (Service.ErrorResponse) endpoint.wire.parseResponse(data);
            boolean known = !Service.ErrorResponse.UNKNOWN_SQL_STATE.equals(error.sqlState);
            data = endpoint.wire.serializeResponse(new Service.ErrorResponse(
                    List.of(),
                    known ? error.errorMessage : "Legio rejected the JDBC request",
                    error.errorCode,
                    known ? error.sqlState : "HY000",
                    AvaticaSeverity.ERROR,
                    null));
            if (audit != null && call.reported(false))
                report(exchange, start, call.kind(), cited(call), call.failure(error.sqlState), status);
        } else if (call.reported(true)) {
            report(exchange, start, call.kind(), call.tables(), Outcome.ACCEPTED, status);
        }
        exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, data.length);
        exchange.getResponseBody().write(data);
    }

    private List<String> cited(JdbcCall call) {
        try {
            return call.tables(() -> maps.all().keySet());
        } catch (RuntimeException unavailable) {
            return call.tables();
        }
    }

    private void report(
            HttpExchange exchange, Instant start, Kind kind, List<String> tables, Outcome outcome, int status) {
        if (audit == null) return;
        var principal = exchange.getPrincipal();
        Optional<String> caller = principal != null
                ? Optional.of(principal.getUsername())
                : exchange.getHttpContext().getAuthenticator() == null ? Optional.of(LOCAL) : Optional.empty();
        audit.accept(new JdbcOperation(
                start, exchange.getRemoteAddress().getAddress(), caller, kind, tables, outcome, status));
    }

    // One session registry per identity. A copied connection or statement handle is useless to another reader.
    private static final class Endpoint {
        private final ReadMeta meta;
        private final ProtobufTranslationImpl wire = new ReadProtobuf();
        private final ProtobufHandler handler;
        // For a caller that signed in, under the lock of its entry: an endpoint in use is not forgotten.
        private int requests;

        Endpoint(MapCatalog catalog, TableRights rights, int limit, ReadCursor.Limits limits) {
            meta = new ReadMeta(catalog.node(), catalog, limit, rights, limits);
            handler = new ProtobufHandler(new LocalService(meta), wire, NoopMetricsSystem.getInstance());
        }
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        cleaner.shutdownNow();
        http.stop(0);
        endpoints.values().forEach(e -> e.meta.close());
        guests.values().forEach(e -> e.meta.close());
    }
}
