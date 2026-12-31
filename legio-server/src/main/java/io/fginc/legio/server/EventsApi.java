package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.LocalEvents;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.operations.ServiceLines;
import io.fginc.legio.reports.HttpLimits;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Authenticated Server-Sent Events. Open the source before committing the response headers. A stream
 * holds a connection for as long as its reader stays: at most {@value #MAX_STREAMS_PER_CALLER} at
 * once per identity (per address without a token), and half of the server's connections in all
 * ({@link HttpLimits}); the next ones get 429.
 */
final class EventsApi {
    static final String PATH = "/events/";

    private static final Set<String> KINDS =
            Set.of("maps", "entries", "topics", "replicated", "queues", "sets", "follow");

    /** Streams one identity may hold open at once. */
    static final int MAX_STREAMS_PER_CALLER = 8;

    private final LegioNode node;
    private final int maxStreams;
    private final Map<String, Integer> streams = new HashMap<>();
    private int open;

    EventsApi(LegioNode node) {
        this(node, Math.max(1, HttpLimits.maxConnections() / 2));
    }

    EventsApi(LegioNode node, int maxStreams) {
        this.node = node;
        this.maxStreams = maxStreams;
    }

    private static String caller(HttpExchange ex) {
        return ex.getPrincipal() != null
                ? "token " + ex.getPrincipal().getUsername()
                : "address " + ex.getRemoteAddress().getAddress().getHostAddress();
    }

    private synchronized boolean enter(String caller) {
        int mine = streams.getOrDefault(caller, 0);
        if (mine >= MAX_STREAMS_PER_CALLER || open >= maxStreams) return false;
        streams.put(caller, mine + 1);
        open++;
        return true;
    }

    private synchronized void leave(String caller) {
        streams.computeIfPresent(caller, (c, n) -> n == 1 ? null : n - 1);
        open--;
    }

    void handle(HttpExchange ex) throws IOException {
        if (!ex.getRequestMethod().equals("GET")) {
            Http.sendError(ex, 405, "Expected GET");
            return;
        }
        String[] parts = ex.getRequestURI().getRawPath().split("/", -1);
        if (parts.length != 4 || !parts[1].equals("events") || !KINDS.contains(parts[2])) {
            Http.sendError(ex, 404, "Unknown event stream");
            return;
        }
        String caller = caller(ex);
        if (!enter(caller)) {
            Http.sendError(ex, 429, "Too many event streams open: close one first");
            return;
        }
        try {
            if (parts[2].equals("follow")) {
                follow(ex, parts[3]);
            } else {
                stream(ex, parts);
            }
        } finally {
            leave(caller);
        }
    }

    private void stream(HttpExchange ex, String[] parts) throws IOException {
        LocalEvents source;
        long cursor;
        boolean fields, json;
        try {
            String name = ClientApi.segment(parts[3]);
            if (name.isBlank() || name.startsWith(LegioConfig.RESERVED_MAP_PREFIX))
                throw new IllegalArgumentException();
            if (!MapAccess.allow(ex, name, false)) return;
            String format = Http.queryParameter(ex, "format");
            fields = "fields".equals(format);
            json = !"text".equals(format) && !fields;
            if (json && format != null && !format.equals("json")) throw new IllegalArgumentException();
            String key = Http.queryParameter(ex, "key");
            String bound = Http.queryParameter(ex, "capacity");
            var ids = ex.getRequestHeaders().get("Last-Event-ID");
            if (ids != null && ids.size() != 1) throw new IllegalArgumentException();
            cursor = ids == null ? 0 : Long.parseLong(ids.getFirst());
            if (cursor < 0) throw new IllegalArgumentException();
            if (parts[2].equals("entries")) {
                // The listeners of the common contract. A route of its own: an older server refuses it,
                // where it would ignore a parameter it does not know and send every change.
                if (bound != null || "".equals(key)) throw new IllegalArgumentException();
                String where = Http.queryParameter(ex, "where");
                source = LocalEvents.watch(
                        node.memberMap(name),
                        key,
                        where == null ? null : new MapPredicate(where),
                        values(ex),
                        ids != null);
            } else if (parts[2].equals("maps")) {
                if (bound != null || "".equals(key)) throw new IllegalArgumentException();
                source = LocalEvents.watch(node.memberMap(name), key, ids != null);
            } else if (parts[2].equals("replicated")) {
                // What the copy of this server shows, as the reads of /replicated/.
                if (bound != null || "".equals(key)) throw new IllegalArgumentException();
                String where = Http.queryParameter(ex, "where");
                source = LocalEvents.watch(
                        node.<String, String>memberReplicatedMap(name),
                        key,
                        where == null ? null : new MapPredicate(where),
                        values(ex),
                        ids != null);
            } else if (parts[2].equals("queues") || parts[2].equals("sets")) {
                // No capacity: listening neither creates the queue nor compares with it.
                if (bound != null || key != null) throw new IllegalArgumentException();
                boolean queue = parts[2].equals("queues"), values = values(ex);
                source = LocalEvents.items(
                        listener -> queue
                                ? node.addQueueListener(name, listener, values)
                                : node.addSetListener(name, listener, values),
                        ids != null);
            } else {
                if (key != null) throw new IllegalArgumentException();
                // Reading creates nothing: the capacity only has to match the topic's, if it exists.
                int capacity = StructuresApi.number(ex, "capacity", 128, 1, Integer.MAX_VALUE);
                var topic = node.<String>memberTopic(name, capacity);
                if (ids == null) cursor = topic.read(0, 0).oldest();
                source = LocalEvents.subscribe(topic, cursor);
            }
        } catch (IllegalArgumentException | CharacterCodingException e) {
            Http.sendError(ex, 400, "Invalid name, cursor or stream options");
            return;
        } catch (LegioException e) {
            Http.sendError(ex, 503, "Unavailable");
            return;
        }
        try (ex;
                source) {
            OutputStream out = answer(ex);
            write(out, "id: " + cursor + "\n: ready");
            long last = System.nanoTime();
            while (!Thread.currentThread().isInterrupted()) {
                var frame = source.poll();
                if (frame == null && System.nanoTime() - last < TimeUnit.SECONDS.toNanos(2)) continue;
                write(
                        out,
                        frame == null
                                ? ": keep-alive"
                                : "id: " + frame.cursor() + "\ndata: "
                                        + (fields ? ServiceWire.event(frame) : ServiceLines.event(frame, json)));
                last = System.nanoTime();
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean values(HttpExchange ex) {
        return switch (Http.queryParameter(ex, "values")) {
            case null -> true;
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalArgumentException();
        };
    }

    /** The entries that match a predicate, then their changes: see {@link io.fginc.legio.api.LegioMap#follow}. */
    private void follow(HttpExchange ex, String map) throws IOException {
        FollowedMap source;
        try {
            String name = ClientApi.segment(map);
            if (name.isBlank() || name.startsWith(LegioConfig.RESERVED_MAP_PREFIX))
                throw new IllegalArgumentException();
            if (!MapAccess.allow(ex, name, false)) return;
            String where = Http.queryParameter(ex, "where");
            if (where == null || !"fields".equals(Http.queryParameter(ex, "format")))
                throw new IllegalArgumentException();
            source = FollowedMap.open(node, name, new MapPredicate(where));
        } catch (IllegalArgumentException | CharacterCodingException e) {
            Http.sendError(ex, 400, "Invalid name, predicate or format");
            return;
        } catch (LegioException e) {
            Http.sendError(ex, 503, "Unavailable");
            return;
        }
        try (ex;
                source) {
            OutputStream out = answer(ex);
            write(out, ": ready");
            while (!Thread.currentThread().isInterrupted() && !source.ended()) {
                String line = source.poll(2, TimeUnit.SECONDS);
                write(out, line == null ? ": keep-alive" : "data: " + line);
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
    }

    private static OutputStream answer(HttpExchange ex) throws IOException {
        var headers = ex.getResponseHeaders();
        headers.set("Content-Type", "text/event-stream; charset=utf-8");
        headers.set("Cache-Control", "no-store");
        headers.set("X-Accel-Buffering", "no");
        AdminAudit.answering(200);
        ex.sendResponseHeaders(200, 0);
        return ex.getResponseBody();
    }

    private static void write(OutputStream out, String frame) throws IOException {
        out.write((frame + "\n\n").getBytes(StandardCharsets.UTF_8));
        out.flush();
    }
}
