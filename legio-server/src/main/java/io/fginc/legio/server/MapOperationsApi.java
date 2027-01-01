package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Additional map operations. A conditional write has its own path, never a flag on a plain PUT. */
record MapOperationsApi(LegioNode node, boolean replicated, HttpKeyLimit keys) {
    private static final Logger log = LoggerFactory.getLogger(MapOperationsApi.class);

    private static final String TTL = "X-Legio-Ttl-Millis";
    private static final String MAX_IDLE = "X-Legio-Max-Idle-Millis";

    /** On the whole map: writing to it is not enough. */
    private static final java.util.Set<String> OPERATOR_ONLY = java.util.Set.of("clear", "evictAll", "flush");

    void handle(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        var parts = ex.getRequestURI().getRawPath().split("/", -1);
        String method = ex.getRequestMethod();
        if (parts.length < 4 || parts.length > 5 || !parts[1].equals(replicated ? "replicated" : "map-ops")) {
            Http.sendError(ex, 404, "unknown_resource");
            return;
        }
        String action = parts[3];
        boolean several = false;
        try {
            String name = Http.decode(parts[2]);
            boolean batch = !replicated && method.equals("POST") && parts.length == 4 && MapBatchApi.accepts(action);
            boolean matching =
                    !replicated && method.equals("POST") && parts.length == 4 && MatchingEntriesApi.accepts(action);
            boolean reading = method.equals("GET") || (batch && (action.equals("getAll") || action.equals("page")));
            several = !replicated && !reading && parts.length == 4;
            if (!MapAccess.allow(ex, name, !reading)) return;
            if (name.isBlank() || name.startsWith(LegioConfig.RESERVED_MAP_PREFIX))
                throw new IllegalArgumentException();
            if (OPERATOR_ONLY.contains(action) && !MapAccess.operator(ex)) {
                Http.sendError(ex, 403, "Forbidden");
                return;
            }
            if (matching) {
                new MatchingEntriesApi(node.map(name, Http.consistency(ex))).handle(ex, action);
                return;
            }
            if (ex.getRequestHeaders().containsKey("X-Legio-Consistency")
                    && (replicated
                            || (parts.length != 5 && (!batch || action.equals("page") || action.equals("loadKeys")))))
                throw new IllegalArgumentException();
            if (batch) {
                new MapBatchApi(node.map(name, Http.consistency(ex)), keys).handle(ex, action);
                return;
            }
            if (!replicated
                    && parts.length == 4
                    && !action.equals("keys")
                    && !action.equals("list")
                    && "fields".equals(Http.queryParameter(ex, "format"))) {
                String result;
                switch (method + " " + action) {
                    case "GET stats" ->
                        result = io.fginc.legio.api.protocol.ObservationWire.encode(
                                node.observe().stats(name));
                    case "GET route" -> {
                        String key = Http.queryParameter(ex, "key");
                        if (key == null) throw new IllegalArgumentException();
                        if (!keys.allows(ex, key)) return;
                        result = io.fginc.legio.api.protocol.ObservationWire.encode(
                                node.observe().route(name, key));
                    }
                    case "GET indexes" ->
                        result = node.observe().indexes(name).stream()
                                .map(io.fginc.legio.api.protocol.ObservationWire::encode)
                                .collect(java.util.stream.Collectors.joining("\n"));
                    case "PUT indexes", "DELETE indexes" -> {
                        if (!MapAccess.administrator(ex)) return;
                        String path = Http.queryParameter(ex, "path");
                        if (path == null) throw new IllegalArgumentException();
                        node.admin()
                                .changeIndex(
                                        name,
                                        path,
                                        method.equals("DELETE")
                                                ? null
                                                : io.fginc.legio.api.Administration.IndexType.valueOf(
                                                        Objects.requireNonNullElse(
                                                                Http.queryParameter(ex, "type"), "")));
                        result = "";
                    }
                    case "POST load" -> {
                        if (!MapAccess.administrator(ex)) return;
                        result = Long.toString(node.admin().loadAll(name));
                    }
                    default -> throw new IllegalArgumentException();
                }
                Http.send(ex, 200, result);
                return;
            }
            if (!replicated && parts.length == 4 && (action.equals("indexes") || action.equals("query"))) {
                if (!method.equals("GET") && !MapAccess.administrator(ex)) return;
                boolean json = !"text".equals(Http.queryParameter(ex, "format"));
                String result = switch (method + " " + action) {
                    case "GET query" -> {
                        // one page, never the whole result: the next one is named in a header
                        String cursor = Http.queryParameter(ex, "cursor");
                        var page = io.fginc.legio.reports.QueryReports.query(
                                node,
                                name,
                                Http.queryParameter(ex, "where"),
                                Http.queryParameter(ex, "select"),
                                Http.queryParameter(ex, "aggregate"),
                                Http.queryParameter(ex, "group"),
                                json,
                                cursor == null || cursor.isEmpty() ? null : cursor,
                                Http.intParameter(
                                        ex,
                                        "limit",
                                        io.fginc.legio.reports.QueryReports.DEFAULT_LIMIT,
                                        1,
                                        io.fginc.legio.reports.QueryReports.MAX_LIMIT));
                        if (page.next() != null) ex.getResponseHeaders().set(HttpApi.NEXT_CURSOR, page.next());
                        yield page.body();
                    }
                    case "GET indexes", "PUT indexes", "DELETE indexes" ->
                        io.fginc.legio.operations.ServiceLines.indexes(
                                node,
                                name,
                                method.equals("GET") ? "list" : method.equals("PUT") ? "add" : "drop",
                                Objects.requireNonNullElse(Http.queryParameter(ex, "path"), ""),
                                Objects.requireNonNullElse(Http.queryParameter(ex, "type"), "hash"),
                                json);
                    default -> throw new IllegalArgumentException();
                };
                Http.send(ex, 200, result, json ? "application/json" : "text/plain");
                return;
            }
            String key = parts.length == 5 ? Http.decode(parts[4]) : null;
            if (key != null) {
                if (key.isEmpty()) throw new IllegalArgumentException();
                if (!keys.allows(ex, key)) return;
            }
            io.fginc.legio.api.LegioMap<String, String> partitioned =
                    replicated ? null : node.map(name, Http.consistency(ex));
            io.fginc.legio.api.LegioEntries<String, String> map = replicated ? node.replicatedMap(name) : partitioned;
            if (key == null) {
                switch (method + " " + action) {
                    case "GET size" -> Http.send(ex, 200, String.valueOf(map.size()));
                    case "GET keys", "GET list" -> {
                        boolean json = !"text".equals(Http.queryParameter(ex, "format"));
                        int offset = Http.intParameter(ex, "offset", 0, 0, Integer.MAX_VALUE);
                        int limit = Http.intParameter(ex, "limit", 50, 1, MapsApi.MAX_LIMIT);
                        String q = Objects.requireNonNullElse(Http.queryParameter(ex, "q"), "");
                        var page = io.fginc.legio.MapInspection.page(
                                replicated ? node.memberReplicatedMap(name) : node.memberMap(name),
                                action.equals("keys")
                                        ? io.fginc.legio.api.Observation.Columns.KEYS
                                        : io.fginc.legio.api.Observation.Columns.ENTRIES,
                                q,
                                offset,
                                limit);
                        if ("fields".equals(Http.queryParameter(ex, "format")))
                            Http.send(ex, 200, io.fginc.legio.api.protocol.ObservationWire.encode(page));
                        else
                            Http.send(
                                    ex,
                                    200,
                                    io.fginc.legio.operations.MapLines.page(page, json),
                                    json ? "application/json" : "text/plain");
                    }
                    case "DELETE clear" -> {
                        map.clear();
                        Http.send(ex, 200, "");
                    }
                    case "DELETE evictAll", "POST flush" -> {
                        if (replicated) Http.sendError(ex, 405, "method_not_allowed");
                        else if (action.equals("flush")) flush(ex, partitioned);
                        else {
                            partitioned.evictAll();
                            Http.send(ex, 200, "");
                        }
                    }
                    default -> Http.sendError(ex, 405, "method_not_allowed");
                }
                return;
            }
            // Single-key writes take durations in headers, never in the query.
            if (!replicated && method.equals("PUT")) Http.onlyParameters(ex);
            if (action.equals("contains") && method.equals("GET")) {
                Http.send(ex, 200, String.valueOf(map.containsKey(key)));
            } else if (!replicated && method.equals("PUT") && action.equals("replaceIf")) {
                new MapBatchApi(partitioned, keys).compare(ex, key);
            } else if (!replicated && method.equals("PUT") && action.equals("putIfAbsentTtl")) {
                var ttl = duration(ex, TTL);
                String value = body(ex);
                if (value == null) return;
                Http.send(ex, 200, String.valueOf(partitioned.putIfAbsent(key, value, ttl)));
            } else if (!replicated && method.equals("PUT") && action.equals("setTtl")) {
                Http.send(ex, 200, String.valueOf(partitioned.setTtl(key, duration(ex, TTL))));
            } else if (!replicated && method.equals("PUT") && action.equals("putIfAbsentMaxIdle")) {
                var ttl = duration(ex, TTL);
                var maxIdle = duration(ex, MAX_IDLE);
                String value = body(ex);
                if (value == null) return;
                Http.send(ex, 200, String.valueOf(partitioned.putIfAbsent(key, value, ttl, maxIdle)));
            } else if (!replicated && method.equals("PUT") && action.equals("putMaxIdle")) {
                var ttl = duration(ex, TTL);
                var maxIdle = duration(ex, MAX_IDLE);
                String value = body(ex);
                if (value == null) return;
                answerPrevious(ex, partitioned.put(key, value, ttl, maxIdle));
            } else if (!replicated && method.equals("DELETE") && action.equals("evict")) {
                Http.send(ex, 200, String.valueOf(partitioned.evict(key)));
            } else if (!replicated && method.equals("PUT") && action.equals("putTransient")) {
                var ttl = ex.getRequestHeaders().containsKey(TTL) ? duration(ex, TTL) : null;
                String value = body(ex);
                if (value == null) return;
                if (ttl == null) partitioned.putTransient(key, value);
                else partitioned.putTransient(key, value, ttl);
                Http.send(ex, 200, "");
            } else if (!replicated
                    && method.equals("PUT")
                    && (action.equals("putIfAbsent") || action.equals("replace") || action.equals("removeIf"))) {
                String value = body(ex);
                if (value == null) return;
                boolean changed = switch (action) {
                    case "replace" -> partitioned.replace(key, value);
                    case "removeIf" -> partitioned.remove(key, value);
                    default -> partitioned.putIfAbsent(key, value);
                };
                Http.send(ex, 200, String.valueOf(changed));
            } else if (replicated && action.equals("entries")) {
                switch (method) {
                    case "PUT" -> {
                        String value = body(ex);
                        if (value == null) return;
                        answerPrevious(ex, map.put(key, value));
                    }
                    case "GET", "DELETE" -> {
                        String value = method.equals("GET") ? map.get(key) : map.remove(key);
                        Http.send(ex, value == null ? 404 : 200, Objects.requireNonNullElse(value, ""));
                    }
                    default -> Http.sendError(ex, 405, "method_not_allowed");
                }
            } else Http.sendError(ex, 405, "method_not_allowed");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            Http.sendError(ex, 503, several ? "unknown_outcome" : "unavailable");
        } catch (IllegalArgumentException | CharacterCodingException e) {
            Http.sendError(ex, 400, "invalid_request");
        } catch (LegioException e) {
            ClientApi.sendUnavailable(ex, e, several);
        } catch (ClassCastException e) {
            Http.sendError(ex, 409, "not_a_string");
        } catch (RuntimeException e) {
            log.warn("HTTP map operation failed", e);
            Http.sendError(ex, 500, "internal_error");
        }
    }

    /** The cause may quote the database: it goes to the log, not to the caller. */
    private static void flush(HttpExchange ex, io.fginc.legio.api.LegioMap<String, String> map) throws IOException {
        try {
            map.flush();
        } catch (LegioException e) {
            log.warn("Flush requested over HTTP not confirmed", e);
            Http.sendError(ex, 503, "unavailable"); // the writes still wait for the external store
            return;
        }
        Http.send(ex, 200, "");
    }

    /** The value a write replaced, or 201 without a body: no previous value is not an empty one. */
    private static void answerPrevious(HttpExchange ex, String previous) throws IOException {
        if (previous == null) {
            AdminAudit.answering(201);
            ex.sendResponseHeaders(201, -1);
            ex.close();
        } else {
            Http.send(ex, 200, previous);
        }
    }

    /** A mandatory duration in milliseconds, 0 included. */
    private static Duration duration(HttpExchange ex, String header) {
        var values = ex.getRequestHeaders().get(header);
        if (values == null || values.size() != 1) throw new IllegalArgumentException();
        var duration = Duration.ofMillis(Long.parseLong(values.getFirst()));
        if (duration.isNegative()) throw new IllegalArgumentException();
        return duration;
    }

    private static String body(HttpExchange ex) throws IOException {
        byte[] bytes = ex.getRequestBody().readNBytes(ClientApi.MAX_BYTES + 1);
        if (bytes.length > ClientApi.MAX_BYTES) {
            Http.sendError(ex, 413, "value_too_large");
            return null;
        }
        return StandardCharsets.UTF_8
                .newDecoder()
                .decode(ByteBuffer.wrap(bytes))
                .toString();
    }
}
