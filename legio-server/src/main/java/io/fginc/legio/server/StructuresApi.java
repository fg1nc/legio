package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.CounterSession;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.Services;
import io.fginc.legio.api.StaleReplicaException;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.api.protocol.MapWire;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.reports.Json;
import java.io.IOException;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Named structures use the same exact-name grants as maps. Poll consumes an item and requires rw.
 * A read ({@code GET}) never creates a queue or a topic: an absent one is empty, and its capacity is
 * fixed by its first write.
 */
record StructuresApi(LegioNode node, HttpKeyLimit keys) {
    static final String PATH = "/structures/";
    /** The only structure whose path ends with a key: {@code /structures/multimap/<name>/<operation>/<key>}. */
    private static final String MULTIMAP = "multimap";

    private static final Logger log = LoggerFactory.getLogger(StructuresApi.class);

    void handle(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        var path = ex.getRequestURI().getRawPath();
        String method = ex.getRequestMethod();
        boolean json = "json".equals(Http.queryParameter(ex, "format"));
        if (path.equals(PATH + "id")) {
            if (method.equals("GET")) string(ex, node.nextId(), json);
            else Http.sendError(ex, 405, "Expected GET");
            return;
        }
        String[] parts = path.split("/", -1);
        boolean multimap = parts.length == 6 && parts[2].equals(MULTIMAP);
        if (!path.startsWith(PATH) || parts.length != 5 && !multimap) {
            Http.sendError(ex, 404, "Unknown structure");
            return;
        }
        try {
            String name = ClientApi.segment(parts[3]);
            if (name.isBlank() || name.startsWith(LegioConfig.RESERVED_MAP_PREFIX))
                throw new IllegalArgumentException("Invalid name");
            String operation = method + " " + parts[2] + "/" + parts[4];
            // The element or the observation travels in the body: it may exceed the length of a URL.
            boolean read = method.equals("GET")
                    || operation.equals("POST set/contains")
                    || operation.equals("POST counter/sessionGet");
            if (!MapAccess.allow(ex, name, !read)) return;
            if (multimap) {
                multimap(ex, name, ClientApi.segment(parts[5]), method + " " + parts[4], json);
                return;
            }
            boolean queue = parts[2].equals("queue");
            int capacity = number(ex, "capacity", queue ? Integer.MAX_VALUE : 128, 1, Integer.MAX_VALUE);
            int wait = number(ex, "wait", 0, 0, 300) * 1000;
            if (Http.queryParameter(ex, "waitMillis") != null) {
                if (!operation.equals("POST queue/poll") || Http.queryParameter(ex, "wait") != null)
                    throw new IllegalArgumentException();
                wait = number(ex, "waitMillis", 0, 0, 300000);
            }
            if ((!queue && !parts[2].equals("topic") && Http.queryParameter(ex, "capacity") != null)
                    || (!operation.equals("POST queue/poll") && Http.queryParameter(ex, "wait") != null))
                throw new IllegalArgumentException("Unsupported option");
            String value = null;
            if (operation.equals("POST topic/publishAll")) {
                publishAll(ex, node.topic(name, capacity), json);
                return;
            }
            if (method.equals("POST") && !operation.equals("POST queue/poll")) {
                byte[] bytes = ex.getRequestBody().readNBytes(ClientApi.MAX_BYTES + 1);
                if (bytes.length > ClientApi.MAX_BYTES) {
                    Http.sendError(ex, 413, "Value too large");
                    return;
                }
                value = ClientApi.utf8(bytes);
            }
            switch (operation) {
                case "GET counter/get" -> scalar(ex, node.counter(name).get(), json);
                case "POST counter/add" -> scalar(ex, node.counter(name).addAndGet(Long.parseLong(value)), json);
                case "POST counter/sessionGet" -> reading(ex, node.counter(name).read(value));
                case "POST counter/sessionAdd" -> {
                    String delta = Http.queryParameter(ex, "delta");
                    if (delta == null) throw new IllegalArgumentException("Missing delta");
                    reading(ex, node.counter(name).add(Long.parseLong(delta), value));
                }
                case "GET set/list" -> list(ex, node.crdtSet(name).values(), json);
                case "POST set/add" -> scalar(ex, node.crdtSet(name).add(value), json);
                case "POST set/remove" -> scalar(ex, node.crdtSet(name).remove(value), json);
                case "POST set/contains" -> scalar(ex, node.crdtSet(name).contains(value), json);
                case "GET set/size" -> scalar(ex, node.crdtSet(name).size(), json);
                case "GET queue/size" -> scalar(ex, node.queue(name, capacity).size(), json);
                case "GET queue/peek" -> string(ex, node.queue(name, capacity).peek(), json);
                case "POST queue/poll" ->
                    string(ex, node.queue(name, capacity).poll(java.time.Duration.ofMillis(wait)), json);
                case "POST queue/offer" -> scalar(ex, node.queue(name, capacity).offer(value), json);
                case "POST queue/offerWait" -> {
                    var timeout = java.time.Duration.ofMillis(number(ex, "timeoutMillis", 0, 0, 300000));
                    scalar(ex, node.queue(name, capacity).offer(value, timeout), json);
                }
                case "POST topic/publish" ->
                    scalar(ex, node.topic(name, capacity).publish(value), json);
                default -> Http.sendError(ex, 405, "Unsupported structure operation");
            }
        } catch (CharacterCodingException | IllegalArgumentException e) {
            Http.sendError(ex, 400, e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            Http.sendError(ex, 503, "Interrupted");
        } catch (StaleReplicaException e) {
            Http.sendError(ex, 412, "stale_replica");
        } catch (LegioException e) {
            Http.sendError(ex, 503, "Unavailable");
        } catch (ClassCastException e) {
            Http.sendError(ex, 409, "Expected strings");
        } catch (RuntimeException e) {
            log.warn("Structure operation failed", e);
            Http.sendError(ex, 500, "Structure operation failed");
        }
    }

    /** Runs one operation on a key whose map access is already checked. A full key answers 409. */
    private void multimap(HttpExchange ex, String name, String key, String operation, boolean json) throws IOException {
        if (!keys.allows(ex, key)) return;
        String value = null;
        if (operation.equals("POST add") || operation.equals("POST remove")) {
            byte[] bytes = ex.getRequestBody().readNBytes(ClientApi.MAX_BYTES + 1);
            if (bytes.length > ClientApi.MAX_BYTES) {
                Http.sendError(ex, 413, "Value too large");
                return;
            }
            value = ClientApi.utf8(bytes);
        }
        var values = node.multiMap(name);
        switch (operation) {
            case "POST add" -> {
                boolean added;
                try {
                    added = values.add(key, value);
                } catch (IllegalStateException full) {
                    Http.sendError(ex, 409, full.getMessage());
                    return;
                }
                scalar(ex, added, json);
            }
            case "POST remove" -> scalar(ex, values.remove(key, value), json);
            case "POST removeAll" -> list(ex, values.removeAll(key), json);
            case "GET values" -> list(ex, values.values(key), json);
            case "GET count" -> scalar(ex, values.count(key), json);
            default -> Http.sendError(ex, 405, "Unsupported structure operation");
        }
    }

    /** The messages travel as one line of fields. All of them are checked before the first is published. */
    private static void publishAll(HttpExchange ex, Services.Topic topic, boolean json)
            throws IOException, InterruptedException {
        byte[] bytes = ex.getRequestBody().readNBytes(MapWire.MAX_REQUEST + 1);
        if (bytes.length > MapWire.MAX_REQUEST) {
            Http.sendError(ex, 413, "Request too large");
            return;
        }
        String body = ClientApi.utf8(bytes);
        var messages = ServiceWire.parse(body);
        if (messages.stream().anyMatch(Objects::isNull)
                || !ServiceWire.fields(messages.toArray()).equals(body))
            throw new IllegalArgumentException("Invalid messages");
        TextEntries.batchSize(messages.size());
        for (String message : messages) {
            if (message.getBytes(StandardCharsets.UTF_8).length > ClientApi.MAX_BYTES) {
                Http.sendError(ex, 413, "Value too large");
                return;
            }
        }
        scalar(ex, topic.publishAll(messages), json);
    }

    /**
     * The parameter within {@code [min, max]}, {@code fallback} when absent.
     *
     * @throws IllegalArgumentException when it is not a number or out of range
     */
    static int number(HttpExchange ex, String key, int fallback, int min, int max) {
        String text = Http.queryParameter(ex, key);
        if (text == null) return fallback;
        int n = Integer.parseInt(text);
        if (n < min || n > max) throw new IllegalArgumentException("Invalid " + key);
        return n;
    }

    private static void string(HttpExchange ex, String value, boolean json) throws IOException {
        if (value == null) {
            AdminAudit.answering(204);
            ex.sendResponseHeaders(204, -1);
            ex.close();
        } else send(ex, json ? Json.quote(value) : value, json);
    }

    private static void reading(HttpExchange ex, CounterSession.Reading reading) throws IOException {
        send(ex, io.fginc.legio.api.protocol.ServiceWire.fields(reading.total(), reading.observation()), false);
    }

    private static void list(HttpExchange ex, java.util.List<String> values, boolean json) throws IOException {
        send(
                ex,
                "fields".equals(Http.queryParameter(ex, "format"))
                        ? io.fginc.legio.api.protocol.ServiceWire.fields(values.toArray())
                        : io.fginc.legio.operations.ServiceLines.set(values, json),
                json);
    }

    private static void scalar(HttpExchange ex, Object value, boolean json) throws IOException {
        send(ex, value.toString(), json);
    }

    private static void send(HttpExchange ex, String value, boolean json) throws IOException {
        Http.send(ex, 200, value, json ? "application/json" : "text/plain");
    }
}
