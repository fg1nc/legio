package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioMap;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.reports.Json;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.zip.GZIPOutputStream;

/** Request parsing and response writing shared by the handlers of {@link HttpApi}. */
final class Http {

    private Http() {}

    /** Only single-entry endpoints call this, after checking access to the map. */
    static <K, V> LegioMap<K, V> consistency(HttpExchange ex, LegioMap<K, V> map) {
        Consistency level = consistency(ex);
        return level == null ? map : map.withConsistency(level);
    }

    static Consistency consistency(HttpExchange ex) {
        String header = "X-Legio-Consistency";
        var fields = ex.getRequestHeaders().get(header);
        if (fields == null) return null;
        if (fields.size() != 1) throw new IllegalArgumentException("Expected one consistency level");
        Consistency level = Consistency.valueOf(fields.getFirst());
        ex.getResponseHeaders().set(header, level.name());
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        return level;
    }

    /** Reject unknown and repeated options before a misspelled duration can change an operation. */
    static void onlyParameters(HttpExchange ex, String... names) {
        String query = ex.getRequestURI().getRawQuery();
        if (query == null || query.isEmpty()) return;
        var allowed = new HashSet<>(Arrays.asList(names));
        for (String pair : query.split("&")) {
            int eq = pair.indexOf('=');
            if (!allowed.remove(decode(eq < 0 ? pair : pair.substring(0, eq))))
                throw new IllegalArgumentException("Unknown or repeated query parameter");
        }
    }

    /** The parameter's value; "" when present without a value, {@code null} when absent. */
    static String queryParameter(HttpExchange ex, String name) {
        String query = ex.getRequestURI().getRawQuery();
        if (query == null) {
            return null;
        }
        for (String pair : query.split("&")) {
            int eq = pair.indexOf('=');
            if (decode(eq < 0 ? pair : pair.substring(0, eq)).equals(name)) {
                return eq < 0 ? "" : decode(pair.substring(eq + 1));
            }
        }
        return null;
    }

    /**
     * The parameter as an int within {@code [min, max]}; {@code fallback} when absent.
     *
     * @throws IllegalArgumentException when it is not a number
     */
    static int intParameter(HttpExchange ex, String name, int fallback, int min, int max) {
        String value = queryParameter(ex, name);
        if (value == null || value.isEmpty()) {
            return fallback;
        }
        try {
            return Math.clamp(Long.parseLong(value.trim()), min, max);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a number: " + value);
        }
    }

    static String decode(String s) {
        return URLDecoder.decode(s, StandardCharsets.UTF_8);
    }

    /** True for GET and HEAD; otherwise answers 405 and returns false. */
    static boolean readOnly(HttpExchange ex) throws IOException {
        String method = ex.getRequestMethod();
        if (method.equals("GET") || method.equals("HEAD")) {
            return true;
        }
        ex.getResponseHeaders().set("Allow", "GET, HEAD");
        send(ex, 405, "");
        return false;
    }

    static void send(HttpExchange ex, int status, String body) throws IOException {
        send(ex, status, body, "text/plain");
    }

    /** {@code body}, followed by a new line unless empty, as UTF-8 text of {@code mediaType}. */
    static void send(HttpExchange ex, int status, String body, String mediaType) throws IOException {
        byte[] bytes = (body.isEmpty() ? body : body + "\n").getBytes(StandardCharsets.UTF_8);
        sendBytes(ex, status, bytes, mediaType + "; charset=utf-8");
    }

    /** A large JSON document that a page asks for over and over: gzip, when the client accepts it. */
    static void sendPolled(HttpExchange ex, String json) throws IOException {
        ex.getResponseHeaders().set("Vary", "Accept-Encoding");
        if (!acceptsGzip(ex)) {
            send(ex, 200, json, "application/json");
            return;
        }
        var bytes = new ByteArrayOutputStream();
        try (var gzip = new GZIPOutputStream(bytes)) {
            gzip.write(json.getBytes(StandardCharsets.UTF_8));
        }
        ex.getResponseHeaders().set("Content-Encoding", "gzip");
        sendBytes(ex, 200, bytes.toByteArray(), "application/json; charset=utf-8");
    }

    /** As browsers say it: a {@code gzip} with a weight, which may be zero, counts as a refusal. */
    private static boolean acceptsGzip(HttpExchange ex) {
        String accepted = ex.getRequestHeaders().getFirst("Accept-Encoding");
        return accepted != null
                && Arrays.stream(accepted.split(",")).map(String::trim).anyMatch("gzip"::equalsIgnoreCase);
    }

    static void sendJson(HttpExchange ex, int status, Json json) throws IOException {
        send(ex, status, json.toString(), "application/json");
    }

    /** {@code {"error":"..."}} with this status. */
    static void sendError(HttpExchange ex, int status, String message) throws IOException {
        discardRequestBody(ex, status);
        sendJson(
                ex,
                status,
                new Json().object().field("error", String.valueOf(message)).end());
    }

    private static final int MAX_DISCARDED_BODY = 64 * 1024;
    private static final int MAX_REJECTED_VALUE = 8 << 20;
    private static final int MAX_REJECTED_FILE = 16 << 20;

    /**
     * Reads what is left of the request body, up to a limit, before an error response. A body left
     * unread makes the JDK server close the connection, and a client that reuses it for its next
     * request, as {@code HttpClient} does, then fails with "header parser received no bytes".
     * Above the limit the connection is closed anyway, rather than reading a large upload.
     */
    private static void discardRequestBody(HttpExchange ex, int status) {
        int limit = drainLimit(status, ex.getRequestHeaders().getFirst("Content-Length"));
        try {
            var body = ex.getRequestBody();
            byte[] buffer = new byte[8192];
            while (limit > 0) {
                int read = body.read(buffer, 0, Math.min(buffer.length, limit));
                if (read < 0) return;
                limit -= read;
            }
        } catch (IOException ignored) {
            // The client went away: sending the error response fails the same way.
        }
    }

    // A reset while the client is still sending can hide the 413, 414 or 507 itself. Finish
    // bounded, fixed-size uploads only. Never drain an unbounded stream to report an error.
    static int drainLimit(int status, String length) {
        int max = switch (status) {
            case 413, 414 -> MAX_REJECTED_VALUE;
            case 507 -> MAX_REJECTED_FILE;
            default -> MAX_DISCARDED_BODY;
        };
        if (length != null && max > MAX_DISCARDED_BODY) {
            try {
                int bytes = Integer.parseInt(length);
                if (bytes > 0 && bytes <= max) return bytes;
            } catch (NumberFormatException ignored) {
                // Unknown or too large.
            }
        }
        return MAX_DISCARDED_BODY;
    }

    static void sendBytes(HttpExchange ex, int status, byte[] bytes, String contentType) throws IOException {
        AdminAudit.answering(status);
        ex.getResponseHeaders().set("Content-Type", contentType);
        boolean head = ex.getRequestMethod().equals("HEAD");
        ex.sendResponseHeaders(status, head || bytes.length == 0 ? -1 : bytes.length);
        if (!head && bytes.length > 0) {
            try (OutputStream out = ex.getResponseBody()) {
                out.write(bytes);
            }
        }
        ex.close();
    }
}
