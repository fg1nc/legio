package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.jdbc.server.JdbcOperation;
import java.util.List;
import java.util.Set;

/** Only fixed operation names cross the audit boundary. Never derive a label from a resource or an argument. */
final class OperationAudit {
    private static final Set<String> JOBS =
            Set.of("jobs", "cron", "services", "status", "deploy", "submit", "schedule", "service", "task", "cancel");
    private static final Set<String> BATCHES =
            Set.of("code", "freeze", "submit", "status", "open", "page", "pause", "resume", "cancel");
    private static final Set<String> WORKFLOWS = Set.of("check", "submit", "status");
    private static final Set<String> DATASETS = Set.of("jobs", "result", "outcome", "run");
    private static final Set<String> PORTABLE = Set.of(
            "query",
            "describe",
            "execute-on-key",
            "execute-on-keys",
            "execute-on-entries",
            "applications",
            "undeploy",
            "execute",
            "submit",
            "submit-detached",
            "schedule",
            "service",
            "jobs",
            "durable-progress",
            "batch",
            "batch-page",
            "batch-control",
            "job",
            "result",
            "cancel",
            "remove-job",
            "count",
            "start-dataset",
            "datasets",
            "dataset",
            "outcome",
            "cancel-dataset",
            "start-stream",
            "streams",
            "stream",
            "cancel-stream");
    private static final Set<String> SCHEDULE = Set.of("add", "runs");
    private static final Set<String> CP = Set.of(
            "open",
            "close",
            "renew",
            "try-lock",
            "unlock",
            "is-locked",
            "init-semaphore",
            "try-acquire",
            "release",
            "available-permits",
            "get",
            "set",
            "add-and-get",
            "get-and-add",
            "compare-and-set",
            "map-get",
            "map-put",
            "map-remove",
            "map-compare-and-set",
            "map-size",
            "map-keys",
            "transact");
    private static final Set<String> CP_SEMAPHORE = Set.of("drain", "increase", "reduce");
    private static final Set<String> CP_MAP = Set.of("put-if-absent", "set", "delete");
    private static final Set<String> REFERENCE = Set.of("get", "set", "get-and-set", "compare-and-set");
    private static final Set<String> LATCH = Set.of("try-set-count", "count-down", "get-count", "await");
    private static final Set<String> OBJECT = Set.of("list", "statistics", "destroy");
    private static final Set<String> MAP_OPS = Set.of(
            "stats",
            "route",
            "indexes",
            "query",
            "size",
            "keys",
            "list",
            "clear",
            "contains",
            "replaceIf",
            "putIfAbsent",
            "putIfAbsentTtl",
            "replace",
            "removeIf",
            "getAll",
            "putAll",
            "removeAll",
            "page",
            "setTtl",
            "putMaxIdle",
            "putIfAbsentMaxIdle",
            "removeAllWhere",
            "executeOnEntries",
            "evict",
            "evictAll",
            "putTransient",
            "flush",
            "loadKeys");

    /** The operations under one route of the portable API, and what their names start with in the audit. */
    private record Family(String route, String name, Set<String> operations) {}

    private static final List<Family> PORTABLE_FAMILIES = List.of(
            new Family("/portable/cp/", "data.cp.", CP),
            new Family("/portable/cp-semaphore/", "data.cp.semaphore.", CP_SEMAPHORE),
            new Family("/portable/cp-map/", "data.cp.map.", CP_MAP),
            new Family("/portable/reference/", "data.reference.", REFERENCE),
            new Family("/portable/latch/", "data.latch.", LATCH),
            new Family("/portable/object/", "data.object.", OBJECT),
            new Family(
                    "/portable/task/",
                    "compute.task.",
                    Set.of("submit", "status", "read", "take", "cancel", "release")),
            new Family("/portable/schedule/", "compute.schedule.", SCHEDULE));

    private OperationAudit() {}

    static String action(HttpExchange ex) {
        String path = ex.getRequestURI().getRawPath();
        String verb = switch (ex.getRequestMethod()) {
            case "GET", "HEAD" -> "read";
            case "PUT" -> "write";
            case "POST" -> "post";
            case "DELETE" -> "delete";
            default -> "other";
        };
        return switch (ex.getHttpContext().getPath()) {
            case "/maps/", "/v1/", "/api/maps" -> "data.map." + verb;
            case "/stats/" -> "data.map.stats";
            case "/map-ops/", "/replicated/" -> {
                String[] parts = path.split("/", 5);
                String family = ex.getHttpContext().getPath().equals("/replicated/") ? "data.replicated." : "data.map.";
                yield family + (parts.length >= 4 && MAP_OPS.contains(parts[3]) ? parts[3] : verb);
            }
            case "/file-ops/", "/api/files" -> "data.file." + verb;
            case StructuresApi.PATH -> "data.structure." + verb;
            case EventsApi.PATH -> "data.events.subscribe";
            case ApplicationsApi.PATH -> "compute.application." + verb;
            case "/batches/" -> named("compute.batch.", path, "/batches/", BATCHES);
            case WorkflowsApi.PATH -> named("compute.workflow.", path, WorkflowsApi.PATH, WORKFLOWS);
            case "/compute/" -> named("compute.", path, "/compute/", JOBS);
            case DatasetsApi.PATH -> named("compute.dataset.", path, DatasetsApi.PATH + "/", DATASETS);
            case PortableApi.PATH -> portable(path);
            default -> null;
        };
    }

    static String action(JdbcOperation done) {
        return switch (done.kind()) {
            case CONNECT -> "data.sql.connect";
            case METADATA -> "data.sql.metadata";
            case READ -> "data.sql.read";
            case WRITE -> "data.sql.write";
            case CREATE, ALTER, DROP, TRUNCATE -> "data.sql.ddl";
            case UNKNOWN -> "data.sql.unknown";
        };
    }

    private static String portable(String path) {
        for (Family family : PORTABLE_FAMILIES)
            if (path.startsWith(family.route())) return named(family.name(), path, family.route(), family.operations());
        return named("compute.portable.", path, "/portable/compute/", PORTABLE);
    }

    private static String named(String family, String path, String prefix, Set<String> allowed) {
        String op = path.startsWith(prefix) ? path.substring(prefix.length()) : "";
        return family + (allowed.contains(op) ? op : "unknown");
    }
}
