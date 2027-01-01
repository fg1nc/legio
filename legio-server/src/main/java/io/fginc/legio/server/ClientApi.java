package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.ServiceMaps;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.reports.Observatory;
import java.io.IOException;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Public HTTP v1 wire contract for string maps. Success bodies have no framing newline. */
record ClientApi(LegioNode legio, HttpKeyLimit keys, Observatory observatory) {
    static final int MAX_BYTES = 1 << 20;
    private static final Logger log = LoggerFactory.getLogger(ClientApi.class);
    private static final String TEXT = "text/plain; charset=utf-8";

    void handle(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        var uri = ex.getRequestURI();
        String[] parts = uri.getRawPath().split("/", -1);
        if (parts.length != 6 || !parts[1].equals("v1") || !parts[2].equals("maps") || !parts[4].equals("entries")) {
            Http.sendError(ex, 404, "unknown_resource");
            return;
        }
        try {
            String name = segment(parts[3]);
            String key = segment(parts[5]);
            if (name.startsWith(LegioConfig.RESERVED_MAP_PREFIX) || uri.getRawQuery() != null) {
                Http.sendError(ex, 400, "invalid_request");
                return;
            }
            if (!MapAccess.allow(ex, name, !ex.getRequestMethod().equals("GET"))) return;
            if (!keys.allows(ex, key)) return;
            var ttlFields = ex.getRequestHeaders().get("X-Legio-Ttl-Millis");
            if (ttlFields != null
                    && (ttlFields.size() != 1 || !ex.getRequestMethod().equals("PUT")))
                throw new IllegalArgumentException();
            Duration ttl = ttlFields == null ? null : Duration.ofMillis(Long.parseLong(ttlFields.getFirst()));
            if (ttl != null && ttl.isNegative()) throw new IllegalArgumentException();
            var map = legio.map(name, Http.consistency(ex));
            switch (ex.getRequestMethod()) {
                case "GET" -> reply(ex, MapTiming.measure(observatory, false, () -> map.get(key)), false);
                case "PUT" -> {
                    byte[] data = ex.getRequestBody().readNBytes(MAX_BYTES + 1);
                    if (data.length > MAX_BYTES) {
                        Http.sendError(ex, 413, "value_too_large");
                        return;
                    }
                    String value = utf8(data);
                    String previous = MapTiming.measure(
                            observatory, true, () -> ttl == null ? map.put(key, value) : map.put(key, value, ttl));
                    reply(ex, previous, true);
                }
                case "DELETE" -> reply(ex, MapTiming.measure(observatory, true, () -> map.remove(key)), false);
                default -> {
                    ex.getResponseHeaders().set("Allow", "GET, PUT, DELETE");
                    Http.sendError(ex, 405, "method_not_allowed");
                }
            }
        } catch (ClassCastException e) {
            Http.sendError(ex, 409, "not_a_string");
        } catch (CharacterCodingException | IllegalArgumentException e) {
            Http.sendError(ex, 400, "invalid_request");
        } catch (LegioException e) {
            sendUnavailable(ex, e, false);
        } catch (RuntimeException e) {
            log.warn("HTTP map operation failed", e);
            Http.sendError(ex, 500, "internal_error");
        }
    }

    /**
     * The 503 of a map operation: {@code unknown_outcome} when a write may have been applied, even in part,
     * {@code unavailable} when nothing was written.
     *
     * @param several whether it writes several entries: some may be written when another one is refused
     */
    static void sendUnavailable(HttpExchange ex, LegioException failure, boolean several) throws IOException {
        boolean unknown = several
                || failure instanceof UnknownOutcomeException
                || ServiceMaps.classify(failure) == ServiceMaps.Failure.PARTIAL;
        Http.sendError(ex, 503, unknown ? "unknown_outcome" : "unavailable");
    }

    private static void reply(HttpExchange ex, String value, boolean put) throws IOException {
        if (value != null) {
            Http.sendBytes(ex, 200, value.getBytes(StandardCharsets.UTF_8), TEXT);
        } else if (put) {
            AdminAudit.answering(201);
            ex.sendResponseHeaders(201, -1);
            ex.close();
        } else {
            Http.sendError(ex, 404, "not_found");
        }
    }

    /** Split before decoding. A plus is literal, and invalid UTF-8 must not alias another key. */
    static String segment(String raw) throws CharacterCodingException {
        if (raw.isEmpty() || !StandardCharsets.US_ASCII.newEncoder().canEncode(raw))
            throw new IllegalArgumentException();
        String octets = URLDecoder.decode(raw.replace("+", "%2B"), StandardCharsets.ISO_8859_1);
        String value = utf8(octets.getBytes(StandardCharsets.ISO_8859_1));
        if (value.equals(".") || value.equals("..") || value.codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException();
        }
        return value;
    }

    static String utf8(byte[] bytes) throws CharacterCodingException {
        return StandardCharsets.UTF_8
                .newDecoder()
                .decode(ByteBuffer.wrap(bytes))
                .toString();
    }
}
