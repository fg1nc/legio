package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.api.LegioMap;
import io.fginc.legio.api.protocol.MapWire;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

/** Authenticated partitioned map requests. Validate the entire input before the first write. */
record MapBatchApi(LegioMap<String, String> map, HttpKeyLimit keys) {
    static boolean accepts(String action) {
        return switch (action) {
            case "getAll", "putAll", "removeAll", "page", "loadKeys" -> true;
            default -> false;
        };
    }

    void handle(HttpExchange ex, String action) throws IOException {
        String body = read(ex);
        if (body == null) return;
        if (action.equals("page")) {
            int limit = Integer.parseInt(Http.queryParameter(ex, "limit"));
            var page = map.page(body.isEmpty() ? null : body, limit);
            Http.send(ex, 200, MapWire.page(page));
            return;
        }
        boolean replace = action.equals("loadKeys") && replace(ex);
        var entries = MapWire.decode(body);
        for (var entry : entries.entrySet()) {
            if (!keys.allows(ex, entry.getKey()) || !allowed(ex, entry.getValue())) return;
            if (!action.equals("putAll") && !entry.getValue().isEmpty()) throw new IllegalArgumentException();
        }
        switch (action) {
            case "getAll" -> Http.send(ex, 200, MapWire.encode(map.getAll(entries.keySet())));
            case "removeAll" -> Http.send(ex, 200, MapWire.encode(map.removeAll(entries.keySet())));
            case "putAll" -> {
                map.putAll(entries);
                Http.send(ex, 200, "");
            }
            case "loadKeys" -> Http.send(ex, 200, Integer.toString(map.loadAll(entries.keySet(), replace)));
            default -> throw new IllegalArgumentException();
        }
    }

    /** Mandatory: whether the values in memory are read again is never a default. */
    private static boolean replace(HttpExchange ex) {
        String replace = Http.queryParameter(ex, "replace");
        if (!"true".equals(replace) && !"false".equals(replace)) throw new IllegalArgumentException();
        return replace.equals("true");
    }

    void compare(HttpExchange ex, String key) throws IOException {
        String body = read(ex);
        if (body == null) return;
        String[] pair = MapWire.comparison(body);
        if (allowed(ex, pair[0]) && allowed(ex, pair[1]))
            Http.send(ex, 200, Boolean.toString(map.replace(key, pair[0], pair[1])));
    }

    static boolean allowed(HttpExchange ex, String value) throws IOException {
        if (value.getBytes(StandardCharsets.UTF_8).length <= ClientApi.MAX_BYTES) return true;
        Http.sendError(ex, 413, "value_too_large");
        return false;
    }

    static String read(HttpExchange ex) throws IOException {
        byte[] bytes = ex.getRequestBody().readNBytes(MapWire.MAX_REQUEST + 1);
        if (bytes.length > MapWire.MAX_REQUEST) {
            Http.sendError(ex, 413, "request_too_large");
            return null;
        }
        return ClientApi.utf8(bytes);
    }
}
