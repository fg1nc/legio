package io.fginc.legio.server;

import com.sun.net.httpserver.Filter;
import com.sun.net.httpserver.HttpContext;
import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.jdbc.server.JdbcOperation;
import io.fginc.legio.reports.Json;
import io.fginc.legio.server.spi.AdminAction;
import io.fginc.legio.server.spi.AuditSink;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.function.IntConsumer;
import org.slf4j.LoggerFactory;

/** One bounded log per server. Never include a raw URL, header, argument or error message. */
final class AdminAudit extends Filter {
    static final int CAPACITY = 256;
    /** Records the change this thread is about to answer. Empty once done, and for every other request. */
    private static final ThreadLocal<IntConsumer> PENDING = new ThreadLocal<>();

    private final ArrayDeque<String> records = new ArrayDeque<>();
    private final String member;
    private final long generation;
    private final AuditSink sink;

    private final Optional<AuditSink> operations;

    private final boolean logOperations;

    AdminAudit(LegioNode legio, HttpSecurity security) {
        operations = security.operations();
        logOperations = security.logOperations();
        sink = security.audit();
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

    void watch(HttpContext context) {
        if (observesOperations()) context.getFilters().addFirst(this);
    }

    @Override
    public void doFilter(HttpExchange ex, Chain chain) throws IOException {
        String admin = switch (ex.getRequestMethod()) {
            case "PUT", "POST", "DELETE" -> action(ex);
            default -> null;
        };
        String action = admin != null ? admin : observesOperations() ? OperationAudit.action(ex) : null;
        if (action == null) {
            chain.doFilter(ex);
            return;
        }
        Instant start = Instant.now();
        String source = ex.getRemoteAddress().getAddress().getHostAddress();
        PENDING.set(code -> record(ex, start, source, action, code, admin != null));
        try {
            chain.doFilter(ex);
        } finally {
            // Still pending when no handler answered: the authenticator refuses an unknown caller itself.
            answering(ex.getResponseCode());
        }
    }

    /** Call before sending this status: a change is recorded before its caller hears of it. */
    static void answering(int code) {
        IntConsumer change = PENDING.get();
        if (change == null) return;
        PENDING.remove();
        change.accept(code);
    }

    private void record(
            HttpExchange ex, Instant start, String source, String action, int code, boolean administration) {
        var principal = ex.getPrincipal();
        String actor = principal == null
                ? (ex.getHttpContext().getAuthenticator() == null ? "anonymous" : "unauthenticated")
                : principal.getUsername();
        String result = code >= 200 && code < 300 ? "accepted" : code >= 400 && code < 500 ? "refused" : "error";
        var change = new AdminAction(start, member, generation, source, actor, action, result, code);
        if (administration) administration(change, List.of());
        else operation(change, List.of());
    }

    private boolean observesOperations() {
        return logOperations || operations.isPresent();
    }

    private void operation(AdminAction change, List<String> targets) {
        if (logOperations) {
            var logger = LoggerFactory.getLogger(OperationAudit.class);
            // Only extensions that explicitly ask for targets receive the SQL table names.
            if (logger.isInfoEnabled()) logger.info("{}", json(change, List.of()));
        }
        operations.ifPresent(receiver -> receiver.recordWithTargets(change, targets));
    }

    private void administration(AdminAction change, List<String> targets) {
        String entry = json(change, targets);
        append(entry);
        LoggerFactory.getLogger(AdminAudit.class).info("{}", entry);
        sink.recordWithTargets(change, targets);
    }

    /**
     * Records what a JDBC caller did, before its answer: always as an operation, and as an administration change too
     * when the schema changes, like an index or a destroyed object over HTTP.
     */
    void jdbc(JdbcOperation done) {
        String change = switch (done.kind()) {
            case CREATE -> "table.create";
            case ALTER -> "table.alter";
            case DROP -> "table.drop";
            default -> null;
        };
        if (change != null) administration(action(done, change), done.tables());
        if (observesOperations()) operation(action(done, OperationAudit.action(done)), done.tables());
    }

    private AdminAction action(JdbcOperation done, String name) {
        String actor = done.caller()
                .map(caller -> caller.isEmpty() ? "anonymous" : caller)
                .orElse("unauthenticated");
        String source = done.source().getHostAddress();
        String result = done.outcome().name().toLowerCase(Locale.ROOT);
        return new AdminAction(done.start(), member, generation, source, actor, name, result, done.status());
    }

    private static String json(AdminAction change, List<String> targets) {
        var json = new Json()
                .object()
                .field("time", change.time().toString())
                .field("member", change.member())
                .field("generation", change.generation())
                .field("source", change.source())
                .field("actor", change.actor())
                .field("action", change.action())
                .field("result", change.result())
                .field("status", change.status());
        if (!targets.isEmpty()) json.field("target", String.join(",", targets));
        return json.end().toString();
    }

    private static String action(HttpExchange ex) {
        String path = ex.getRequestURI().getRawPath();
        if (path.startsWith("/map-ops/") && path.split("/", 5).length == 4) {
            if (path.endsWith("/indexes") && !ex.getRequestMethod().equals("POST"))
                return ex.getRequestMethod().equals("DELETE") ? "index.drop" : "index.add";
            if (path.endsWith("/load") && ex.getRequestMethod().equals("POST")) return "map.load";
            return null;
        }
        return switch (ex.getRequestURI().getPath()) {
            case "/cluster/maintenance" -> operation(ex, "maintenance", List.of("start", "resume", "stop", "restart"));
            case "/cluster/state" -> operation(ex, "state", List.of("active", "frozen", "passive"));
            case "/cluster/attribute" -> "attribute.set";
            case "/cluster/logs" -> "logs.change";
            case "/cluster/tls" -> "tls.reload";
            case "/portable/object/destroy" -> "object.destroy";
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
