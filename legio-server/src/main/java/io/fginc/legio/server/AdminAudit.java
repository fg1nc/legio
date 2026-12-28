package io.fginc.legio.server;

import com.sun.net.httpserver.Filter;
import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.reports.Json;
import io.fginc.legio.server.spi.AdminAction;
import io.fginc.legio.server.spi.AuditSink;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Locale;
import org.slf4j.LoggerFactory;

/** One bounded log per server. Never include a raw URL, header, argument or error message. */
final class AdminAudit extends Filter {
    static final int CAPACITY = 256;
    private final ArrayDeque<String> records = new ArrayDeque<>();
    private final String member;
    private final long generation;
    private final AuditSink sink;

    AdminAudit(LegioNode legio, AuditSink sink) {
        this.sink = sink;
        member = legio.localMember().uuid();
        generation = legio.info().members().stream()
                .filter(MemberInfo::local)
                .mapToLong(MemberInfo::generation)
                .findFirst()
                .orElseThrow();
    }

    @Override
    public String description() {
        return "Record cluster administration changes, including rejected requests";
    }

    @Override
    public void doFilter(HttpExchange ex, Chain chain) throws IOException {
        if (!ex.getRequestMethod().equals("PUT")
                && !ex.getRequestMethod().equals("POST")
                && !ex.getRequestMethod().equals("DELETE")) {
            chain.doFilter(ex);
            return;
        }
        String action = action(ex);
        if (action == null) {
            chain.doFilter(ex);
            return;
        }
        Instant start = Instant.now();
        String source = ex.getRemoteAddress().getAddress().getHostAddress();
        try {
            chain.doFilter(ex);
        } finally {
            int code = ex.getResponseCode();
            var principal = ex.getPrincipal();
            String actor = principal == null
                    ? (ex.getHttpContext().getAuthenticator() == null ? "anonymous" : "unauthenticated")
                    : principal.getUsername();
            String result = code >= 200 && code < 300 ? "accepted" : code >= 400 && code < 500 ? "refused" : "error";
            var change = new AdminAction(start, member, generation, source, actor, action, result, code);
            String entry = json(change);
            append(entry);
            LoggerFactory.getLogger(AdminAudit.class).info("{}", entry);
            sink.record(change);
        }
    }

    private static String json(AdminAction change) {
        return new Json()
                .object()
                .field("time", change.time().toString())
                .field("member", change.member())
                .field("generation", change.generation())
                .field("source", change.source())
                .field("actor", change.actor())
                .field("action", change.action())
                .field("result", change.result())
                .field("status", change.status())
                .end()
                .toString();
    }

    private static String action(HttpExchange ex) {
        String path = ex.getRequestURI().getRawPath();
        if (path.startsWith("/map-ops/")) {
            if (path.endsWith("/indexes")) return ex.getRequestMethod().equals("DELETE") ? "index.drop" : "index.add";
            if (path.endsWith("/load")) return "map.load";
            return null;
        }
        return switch (ex.getRequestURI().getPath()) {
            case "/cluster/maintenance" -> operation(ex, "maintenance", List.of("start", "resume", "stop", "restart"));
            case "/cluster/state" -> operation(ex, "state", List.of("active", "frozen", "passive"));
            case "/cluster/attribute" -> "attribute.set";
            case "/cluster/logs" -> "logs.change";
            case "/cluster/tls" -> "tls.reload";
            case "/cluster/persistence/backup" -> "persistence.backup";
            case "/cluster/persistence/restore" -> "persistence.restore";
            case "/cluster/persistence/accept-loss" -> "persistence.accept-loss";
            default -> null;
        };
    }

    private static String operation(HttpExchange ex, String family, List<String> allowed) {
        try {
            String value = Http.queryParameter(ex, "value");
            if (value != null) {
                String name = value.strip().toLowerCase(Locale.ROOT);
                if (allowed.contains(name)) return family + "." + name;
            }
        } catch (IllegalArgumentException ignored) {
            // Let the handler reject malformed input. Never log the parser's message.
        }
        return family + ".unknown";
    }

    synchronized void append(String json) {
        if (records.size() == CAPACITY) records.removeFirst();
        records.addLast(json);
    }

    synchronized String snapshot() {
        return "[" + String.join(",", records) + "]";
    }

    void read(HttpExchange ex) throws IOException {
        if (!"/cluster/audit".equals(ex.getRequestURI().getRawPath())) {
            Http.sendError(ex, 404, "Not found");
        } else if (ex.getPrincipal() == null || !MapAccess.operator(ex)) {
            Http.sendError(ex, 403, "Audit requires the operator token");
        } else if (!ex.getRequestMethod().equals("GET")) {
            Http.sendError(ex, 405, "Expected GET");
        } else {
            ex.getResponseHeaders().set("Cache-Control", "no-store");
            Http.send(ex, 200, snapshot(), "application/json");
        }
    }
}
