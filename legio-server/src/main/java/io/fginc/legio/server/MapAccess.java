package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpPrincipal;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.jdbc.server.JdbcRights;
import io.fginc.legio.jdbc.server.internal.AccountNames;
import io.fginc.legio.server.spi.Access;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Authenticated HTTP identity: the operator token, a named client or a caller an extension signed in. */
final class MapAccess extends HttpPrincipal {
    private static final Logger log = LoggerFactory.getLogger(MapAccess.class);
    private static final Access OPERATOR = new Access() {
        @Override
        public String name() {
            return "operator";
        }

        @Override
        public boolean operator() {
            return true;
        }
    };

    private final Access rights;
    private final boolean operator;

    private MapAccess(String name, Access rights) {
        super(name, "legio");
        this.rights = rights;
        operator = rights.operator();
    }

    /** What {@code LEGIO_HTTP_CLIENTS} grants. No wildcard, prefix matching or implicit grant for a named client. */
    private record Grants(
            String name,
            Map<String, Boolean> writable,
            Map<String, Boolean> batches,
            boolean workflows,
            boolean metrics)
            implements Access {
        @Override
        public boolean map(String map, boolean write) {
            return granted(writable, map, write);
        }

        @Override
        public boolean batch(String id, boolean control) {
            return granted(batches, id, control);
        }

        @Override
        public boolean metricsOnly() {
            return metrics && writable.isEmpty() && batches.isEmpty() && !workflows;
        }

        private static boolean granted(Map<String, Boolean> grants, String name, boolean change) {
            Boolean grant = grants.get(name);
            return grant != null && (grant || !change);
        }
    }

    static MapAccess operator() {
        return new MapAccess(OPERATOR.name(), OPERATOR);
    }

    /** A caller that an extension recognized: no token client can have such a name, and neither can the operator. */
    static MapAccess of(String extension, Access access) {
        String name = access.name();
        if (name.isBlank() || name.length() > 200 || name.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Invalid caller name");
        }
        return new MapAccess(extension + ":" + name, access);
    }

    private boolean may(BooleanSupplier right) {
        try {
            return operator || right.getAsBoolean();
        } catch (RuntimeException | LinkageError e) {
            log.warn("Rights of {} refused: {}", getUsername(), e.getClass().getName());
            return false;
        }
    }

    private boolean map(String map, boolean write) {
        return operator || !map.startsWith(LegioConfig.RESERVED_MAP_PREFIX) && may(() -> rights.map(map, write));
    }

    /** The same rights over JDBC. Emptying or dropping a table takes the operator, like clearing a map over HTTP. */
    JdbcRights jdbc() {
        return new JdbcRights() {
            @Override
            public boolean connect() {
                return may(() -> !rights.metricsOnly());
            }

            @Override
            public boolean read(String map) {
                return map(map, false);
            }

            @Override
            public boolean write(String map) {
                return map(map, true);
            }

            @Override
            public boolean destroy(String map) {
                return operator;
            }
        };
    }

    static MapAccess client(String name, String policy) {
        if (!name.matches("[A-Za-z0-9._-]+") || name.equals("operator") || AccountNames.reserved(name)) throw invalid();
        Map<String, Boolean> grants = new HashMap<>();
        Map<String, Boolean> batches = new HashMap<>();
        boolean metrics = false;
        boolean workflows = false;
        for (String grant : policy.split(",", -1)) {
            if (grant.equals("metrics")) {
                if (metrics) throw invalid();
                metrics = true;
                continue;
            }
            if (grant.equals("workflow")) {
                if (workflows) throw invalid();
                workflows = true;
                continue;
            }
            if (grant.startsWith("batch-read=") || grant.startsWith("batch-control=")) {
                String id = grant.substring(grant.indexOf('=') + 1);
                if (id.isBlank() || !id.equals(id.strip()) || id.contains("*")) throw invalid();
                boolean control = grant.startsWith("batch-control=");
                if (batches.putIfAbsent(id, control) != null) throw invalid();
                continue;
            }
            boolean write = grant.startsWith("rw=");
            if (!write && !grant.startsWith("read=")) throw invalid();
            String map = grant.substring(grant.indexOf('=') + 1);
            if (map.isBlank()
                    || !map.equals(map.strip())
                    || map.startsWith(LegioConfig.RESERVED_MAP_PREFIX)
                    || map.contains("*")
                    || grants.putIfAbsent(map, write) != null) throw invalid();
        }
        return new MapAccess(name, new Grants(name, Map.copyOf(grants), Map.copyOf(batches), workflows, metrics));
    }

    static void batch(HttpExchange ex, String id, boolean control) {
        if (!(ex.getPrincipal() instanceof MapAccess client)) throw new SecurityException();
        if (!client.may(() -> client.rights.batch(id, control))) throw new SecurityException();
    }

    /** Whether the caller may use workflow files. Never without a token, not even on a server that has none. */
    static boolean workflows(HttpExchange ex) {
        return ex.getPrincipal() instanceof MapAccess client && client.may(client.rights::workflows);
    }

    static IllegalArgumentException invalid() {
        return new IllegalArgumentException(
                "Invalid LEGIO_HTTP_CLIENTS: expected unique name:token:read=map,rw=other,metrics per line");
    }

    static boolean operator(HttpExchange ex) {
        HttpPrincipal principal = ex.getPrincipal();
        // An unauthenticated context is the legacy, unconfigured server.
        return principal == null
                ? ex.getHttpContext().getAuthenticator() == null
                : principal instanceof MapAccess known && known.operator;
    }

    /** Whether the caller may read {@code /metrics}: the operator, or whoever was granted that right. */
    static boolean metrics(HttpExchange ex) {
        return operator(ex) || ex.getPrincipal() instanceof MapAccess client && client.may(client.rights::metrics);
    }

    /** Whether the caller is confined to {@code /metrics}. An extension that fails to answer confines it. */
    static boolean metricsOnly(HttpExchange ex) {
        return ex.getPrincipal() instanceof MapAccess client && !client.may(() -> !client.rights.metricsOnly());
    }

    /** Headers a reverse proxy adds: behind one, the loopback address is the proxy's, not the caller's. */
    private static final java.util.List<String> PROXY_HEADERS =
            java.util.List.of("Forwarded", "X-Forwarded-For", "X-Real-IP");

    /**
     * True for an administration write: the operator, or, on a server without token, a caller on
     * the loopback interface that no reverse proxy relays. Otherwise answers 403 and returns false.
     * A relay that adds no header, such as {@code kubectl port-forward} or an SSH tunnel, cannot be
     * told from a local caller: whoever may use it administers a server without token.
     */
    static boolean administrator(HttpExchange ex) throws IOException {
        boolean allowed = ex.getPrincipal() == null
                ? operator(ex)
                        && ex.getRemoteAddress().getAddress().isLoopbackAddress()
                        && PROXY_HEADERS.stream().noneMatch(ex.getRequestHeaders()::containsKey)
                : operator(ex);
        if (!allowed) {
            Http.sendError(ex, 403, "Administration from another machine needs the operator token (LEGIO_HTTP_TOKEN)");
        }
        return allowed;
    }

    static boolean readable(HttpExchange ex, String map) {
        return operator(ex) || ex.getPrincipal() instanceof MapAccess client && client.map(map, false);
    }

    static boolean allow(HttpExchange ex, String map, boolean writing) throws IOException {
        if (operator(ex) || ex.getPrincipal() instanceof MapAccess client && client.map(map, writing)) {
            return true;
        }
        Http.sendError(ex, 403, "Forbidden");
        return false;
    }
}
