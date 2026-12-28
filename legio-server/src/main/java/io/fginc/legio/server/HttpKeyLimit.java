package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/** Limit the decoded map key, independently of the size of the HTTP request line. */
record HttpKeyLimit(int bytes) {
    // Match the default JDK 25 budget for the entire request line and headers. An operator
    // can choose a smaller key limit without changing transport settings for other routes.
    static final int DEFAULT_BYTES = 380 * 1024;
    private static final String VARIABLE = "LEGIO_HTTP_MAX_KEY_BYTES";

    static HttpKeyLimit fromEnvironment(Map<String, String> env) {
        String value = env.get(VARIABLE);
        if (value == null || value.isBlank()) return new HttpKeyLimit(DEFAULT_BYTES);
        try {
            int bytes = Integer.parseInt(value.strip());
            if (bytes > 0) return new HttpKeyLimit(bytes);
        } catch (NumberFormatException ignored) {
            // reported below
        }
        throw new IllegalArgumentException(VARIABLE + " requires a positive integer");
    }

    /** Called after checking map access and decoding the key exactly once. */
    boolean allows(HttpExchange ex, String key) throws IOException {
        // At most three UTF-8 bytes per UTF-16 code unit. Avoid allocating for ordinary keys.
        if (key.length() <= bytes / 3
                || (key.length() <= bytes && key.getBytes(StandardCharsets.UTF_8).length <= bytes)) {
            return true;
        }
        Http.sendError(ex, 414, "key_too_large");
        return false;
    }
}
