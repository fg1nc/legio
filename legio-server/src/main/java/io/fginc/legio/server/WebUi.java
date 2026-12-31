package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.reports.WebAssets;
import io.fginc.legio.reports.WebTheme;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The web console: static HTML, CSS and JavaScript embedded in the jars, read once at start and
 * served from memory. {@code GET /} is the page, {@code GET /ui/<file>} its assets: its own
 * {@code index.html} and {@code app.js} under {@code io/fginc/legio/server/ui/}, the style sheet, theme and
 * {@code common.js} shared with {@code legio-console --ui} ({@link WebAssets}). The page reads
 * {@code /info}, {@code /api/maps} and {@code /api/files} and polls them; it needs no network
 * beyond the node (no CDN), so it works offline. Read-only: it never writes to the cluster.
 */
final class WebUi {

    private static final String RESOURCES = "/io/fginc/legio/server/ui/";

    /**
     * Only the node's own files, never framed by another page: the page has no inline script or
     * style attribute (styles set from scripts are allowed).
     */
    static final String CONTENT_SECURITY_POLICY = "default-src 'self'; img-src 'self' data:; object-src 'none'; "
            + "base-uri 'none'; form-action 'self'; frame-ancestors 'none'";

    private final Map<String, byte[]> content;

    private WebUi(Map<String, byte[]> content) {
        this.content = content;
    }

    /**
     * Reads the embedded files, with the look of {@code theme}.
     *
     * @throws UncheckedIOException when one is missing from the jar
     */
    static WebUi load(WebTheme theme) {
        Map<String, byte[]> content = new HashMap<>(WebAssets.shared(theme));
        content.putAll(WebAssets.read(
                List.of("index.html", "app.js", "stream-monitor.js"),
                name -> WebUi.class.getResourceAsStream(RESOURCES + name)));
        return new WebUi(Map.copyOf(content));
    }

    void handle(HttpExchange ex) throws IOException {
        if (!Http.readOnly(ex)) {
            return;
        }
        String path = ex.getRequestURI().getPath();
        String name;
        if (path.equals("/") || path.equals("/index.html")) {
            name = "index.html";
        } else if (path.startsWith("/ui/")) {
            name = path.substring("/ui/".length());
        } else {
            Http.send(ex, 404, "Not found: " + path);
            return;
        }
        byte[] bytes = content.get(name);
        if (bytes == null) {
            Http.send(ex, 404, "Not found: " + path);
            return;
        }
        ex.getResponseHeaders().set("Cache-Control", "no-cache");
        ex.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
        ex.getResponseHeaders().set("Referrer-Policy", "no-referrer");
        ex.getResponseHeaders().set("Content-Security-Policy", CONTENT_SECURITY_POLICY);
        Http.sendBytes(ex, 200, bytes, WebAssets.contentType(name));
    }
}
