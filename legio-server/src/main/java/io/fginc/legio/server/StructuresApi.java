package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.CounterSession;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioList;
import io.fginc.legio.api.LegioRingBuffer;
import io.fginc.legio.api.LegioRingBuffer.Overflow;
import io.fginc.legio.api.SequenceGoneException;
import io.fginc.legio.api.Services;
import io.fginc.legio.api.StaleReplicaException;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.api.protocol.ListWire;
import io.fginc.legio.api.protocol.MapWire;
import io.fginc.legio.api.protocol.RingBufferWire;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.reports.Json;
import java.io.IOException;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ConcurrentModificationException;
import java.util.List;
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
            if (parts[2].equals("ringbuffer")) {
                ringBuffer(ex, name, method + " " + parts[4], json);
                return;
            }
            if (parts[2].equals("list")) {
                sharedList(ex, name, method + " " + parts[4], json);
                return;
            }
            boolean queue = parts[2].equals("queue");
            int capacity = number(ex, "capacity", queue ? Integer.MAX_VALUE : 128, 1, Integer.MAX_VALUE);
            if (operation.equals("POST queue/offerWait"))
                Http.onlyParameters(ex, "capacity", "format", "timeoutMillis");
            if ((!queue && !parts[2].equals("topic") && Http.queryParameter(ex, "capacity") != null)
                    || (!operation.equals("POST queue/poll")
                            && (Http.queryParameter(ex, "wait") != null
                                    || Http.queryParameter(ex, "waitMillis") != null)))
                throw new IllegalArgumentException("Unsupported option");
            String value = null;
            if (operation.equals("POST topic/publishAll")) {
                publishAll(ex, node.topic(name, capacity), json);
                return;
            }
            if (method.equals("POST") && !operation.equals("POST queue/poll")) {
                value = body(ex);
                if (value == null) return;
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
                case "POST queue/poll" -> {
                    var timeout = pollTimeout(ex);
                    string(ex, node.queue(name, capacity).poll(timeout), json);
                }
                case "POST queue/offer" -> scalar(ex, node.queue(name, capacity).offer(value), json);
                case "POST queue/offerWait" -> {
                    var timeout = Duration.ofMillis(number(ex, "timeoutMillis", 0, 0, 300000));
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

    private static Duration pollTimeout(HttpExchange ex) {
        Http.onlyParameters(ex, "capacity", "format", "timeoutMillis", "waitMillis", "wait");
        String selected = null;
        for (String option : List.of("timeoutMillis", "waitMillis", "wait")) {
            if (Http.queryParameter(ex, option) == null) continue;
            if (selected != null) throw new IllegalArgumentException("Specify just one queue timeout");
            selected = option;
        }
        if (selected == null) return Duration.ZERO;
        if (selected.equals("wait")) return Duration.ofSeconds(number(ex, selected, 0, 0, 300));
        return Duration.ofMillis(number(ex, selected, 0, 0, 300000));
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
     * Runs one operation of a ring buffer whose map access is already checked. Another capacity than the
     * one stored answers 400, as a queue does, and a position that is gone 410. Every option has a name of its own, so that a server without ring buffers
     * answers 405 instead of refusing the option.
     */
    private void ringBuffer(HttpExchange ex, String name, String operation, boolean json)
            throws IOException, InterruptedException {
        if (operation.equals("GET read"))
            Http.onlyParameters(ex, "ringCapacity", "format", "from", "max", "timeoutMillis");
        int capacity = number(ex, "ringCapacity", 0, 0, LegioRingBuffer.MAX_CAPACITY);
        var buffer = node.ringBuffer(name, capacity);
        try {
            switch (operation) {
                case "POST add" -> {
                    String overflow = Http.queryParameter(ex, "overflow");
                    boolean refuse = "refuse".equals(overflow);
                    if (overflow != null && !refuse && !overflow.equals("overwrite"))
                        throw new IllegalArgumentException("Invalid overflow");
                    String element = body(ex);
                    if (element == null) return;
                    scalar(ex, buffer.add(element, refuse ? Overflow.REFUSE : Overflow.OVERWRITE_OLDEST), json);
                }
                case "GET read" -> {
                    String from = Http.queryParameter(ex, "from");
                    var timeout = Duration.ofMillis(number(ex, "timeoutMillis", 0, 0, 300000));
                    int max = number(ex, "max", 64, 1, LegioRingBuffer.MAX_CAPACITY);
                    var batch = buffer.read(from == null ? LegioRingBuffer.OLDEST : Long.parseLong(from), max, timeout);
                    if (fields(ex)) send(ex, RingBufferWire.encode(batch), false);
                    else {
                        var out = new Json().object().field("next", Long.toString(batch.next()));
                        out.name("elements").array();
                        for (var element : batch.elements())
                            out.object()
                                    .field("sequence", Long.toString(element.sequence()))
                                    .field("value", element.value())
                                    .end();
                        Http.sendJson(ex, 200, out.end().end());
                    }
                }
                case "GET bounds" -> {
                    var bounds = buffer.bounds();
                    if (fields(ex)) send(ex, RingBufferWire.encode(bounds), false);
                    else
                        Http.sendJson(
                                ex,
                                200,
                                new Json()
                                        .object()
                                        .field("head", Long.toString(bounds.head()))
                                        .field("tail", Long.toString(bounds.tail()))
                                        .field("size", bounds.size())
                                        .end());
                }
                default -> Http.sendError(ex, 405, "Unsupported structure operation");
            }
        } catch (SequenceGoneException gone) {
            if (fields(ex)) Http.send(ex, 410, RingBufferWire.encode(gone));
            else
                Http.sendJson(
                        ex,
                        410,
                        new Json()
                                .object()
                                .field("error", gone.getMessage())
                                .field("oldest", Long.toString(gone.oldest()))
                                .field("resumeAt", Long.toString(gone.resumeAt()))
                                .end());
        }
    }

    /**
     * Runs one operation of a list whose map access is already checked. An index that the list does not have
     * answers 416, a full list 409, and so does a page whose elements have moved since the previous one.
     */
    private void sharedList(HttpExchange ex, String name, String operation, boolean json) throws IOException {
        var list = node.list(name);
        try {
            switch (operation) {
                case "POST add" -> {
                    String element = body(ex);
                    if (element != null) scalar(ex, list.add(element), json);
                }
                case "POST insert" -> {
                    int index = index(ex);
                    String element = body(ex);
                    if (element == null) return;
                    list.add(index, element);
                    scalar(ex, index, json);
                }
                case "POST set" -> {
                    int index = index(ex);
                    String element = body(ex);
                    if (element != null) string(ex, list.set(index, element), json);
                }
                case "POST remove" -> string(ex, list.remove(index(ex)), json);
                case "GET get" -> string(ex, list.get(index(ex)), json);
                case "GET size" -> scalar(ex, list.size(), json);
                case "GET page" -> {
                    int limit = number(ex, "limit", 64, 1, LegioList.MAX_SIZE);
                    var page = list.page(Http.queryParameter(ex, "cursor"), limit);
                    if (fields(ex)) send(ex, ListWire.encode(page), false);
                    else {
                        var out = new Json().object().field("next", page.next());
                        out.name("elements").array();
                        page.elements().forEach(out::value);
                        Http.sendJson(ex, 200, out.end().end());
                    }
                }
                default -> Http.sendError(ex, 405, "Unsupported structure operation");
            }
        } catch (IndexOutOfBoundsException outside) {
            Http.sendError(ex, 416, outside.getMessage());
        } catch (IllegalStateException | ConcurrentModificationException conflict) {
            Http.sendError(ex, 409, conflict.getMessage());
        }
    }

    private static int index(HttpExchange ex) {
        String index = Http.queryParameter(ex, "index");
        if (index == null) throw new IllegalArgumentException("Missing index");
        return Integer.parseInt(index);
    }

    private static boolean fields(HttpExchange ex) {
        return "fields".equals(Http.queryParameter(ex, "format"));
    }

    /** The value in the request body, {@code null} once 413 is answered. */
    private static String body(HttpExchange ex) throws IOException {
        byte[] bytes = ex.getRequestBody().readNBytes(ClientApi.MAX_BYTES + 1);
        if (bytes.length > ClientApi.MAX_BYTES) {
            Http.sendError(ex, 413, "Value too large");
            return null;
        }
        return ClientApi.utf8(bytes);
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
