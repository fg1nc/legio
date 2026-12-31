package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import java.util.Set;

/** Only fixed operation names cross the audit boundary. Never derive a label from a resource or an argument. */
final class OperationAudit {
    private static final Set<String> JOBS =
            Set.of("jobs", "cron", "services", "status", "deploy", "submit", "schedule", "service", "task", "cancel");
    private static final Set<String> BATCHES =
            Set.of("code", "freeze", "submit", "status", "open", "page", "pause", "resume", "cancel");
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
            case "/compute/" -> named("compute.", path, "/compute/", JOBS);
            case DatasetsApi.PATH -> named("compute.dataset.", path, DatasetsApi.PATH + "/", DATASETS);
            case PortableApi.PATH ->
                path.startsWith("/portable/cp/")
                        ? named("data.cp.", path, "/portable/cp/", CP)
                        : path.startsWith("/portable/cp-semaphore/")
                                ? named("data.cp.semaphore.", path, "/portable/cp-semaphore/", CP_SEMAPHORE)
                                : path.startsWith("/portable/cp-map/")
                                        ? named("data.cp.map.", path, "/portable/cp-map/", CP_MAP)
                                        : path.startsWith("/portable/reference/")
                                                ? named("data.reference.", path, "/portable/reference/", REFERENCE)
                                                : path.startsWith("/portable/latch/")
                                                        ? named("data.latch.", path, "/portable/latch/", LATCH)
                                                        : path.startsWith("/portable/schedule/")
                                                                ? named(
                                                                        "compute.schedule.",
                                                                        path,
                                                                        "/portable/schedule/",
                                                                        SCHEDULE)
                                                                : named(
                                                                        "compute.portable.",
                                                                        path,
                                                                        "/portable/compute/",
                                                                        PORTABLE);
            default -> null;
        };
    }

    private static String named(String family, String path, String prefix, Set<String> allowed) {
        String op = path.startsWith(prefix) ? path.substring(prefix.length()) : "";
        return family + (allowed.contains(op) ? op : "unknown");
    }
}
