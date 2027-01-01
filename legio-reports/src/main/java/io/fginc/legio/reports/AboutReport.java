package io.fginc.legio.reports;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.fginc.legio.LegioNode;
import io.fginc.legio.operations.LegioBanner;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

/// The build and the runtime of the process that serves the page, for its "À propos" view.
///
/// ```json
/// {"version":"0.11.0","built":"2027-01-01T09:20:41Z","nativeExecutable":false,"java":"25.0.1+8-LTS",
///  "vendor":"Eclipse Adoptium","system":"Linux aarch64","links":[["Documentation","https://docs.getlegio.dev/"]]}
/// ```
///
/// `built` is null when the classes do not come from a published jar.
public final class AboutReport implements HttpHandler {
    /// Operator endpoint on the server and authenticated console.
    public static final String PATH = Observatory.PATH + "/about";

    private static final String REPOSITORY = "https://github.com/fg1nc/legio";
    private final LegioNode node;
    private volatile byte[] body;

    /// @param node the member that serves the page
    public AboutReport(LegioNode node) {
        this.node = node;
    }

    static Json json(String version) {
        // Only a published version has a page of its own.
        boolean published = version.matches("\\d+\\.\\d+\\.\\d+(-RC\\d+)?");
        var json = new Json()
                .object()
                .field("version", version)
                .field("built", LegioBanner.buildTime().map(Instant::toString).orElse(null))
                .field("nativeExecutable", LegioBanner.nativeExecutable())
                .field("java", Runtime.version().toString())
                .field("vendor", System.getProperty("java.vendor", ""))
                .field("system", System.getProperty("os.name") + " " + System.getProperty("os.arch"))
                .name("links")
                .array();
        link(json, "Notes de version", REPOSITORY + "/releases" + (published ? "/tag/v" + version : ""));
        link(json, "Documentation", "https://docs.getlegio.dev/");
        link(json, "Licence", REPOSITORY + "/blob/main/LICENSE");
        return json.end().end();
    }

    private static void link(Json json, String label, String address) {
        json.array().value(label).value(address).end();
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        var uri = exchange.getRequestURI();
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        if (!PATH.equals(uri.getRawPath())) {
            send(exchange, 404, "{\"error\":\"Not found\"}".getBytes(StandardCharsets.UTF_8));
        } else if (!"GET".equals(exchange.getRequestMethod())) {
            exchange.getResponseHeaders().set("Allow", "GET");
            send(exchange, 405, "{\"error\":\"Expected GET\"}".getBytes(StandardCharsets.UTF_8));
        } else {
            // Nothing here changes while the process runs.
            if (body == null) body = json(node.info().version()).toString().getBytes(StandardCharsets.UTF_8);
            send(exchange, 200, body);
        }
    }

    private static void send(HttpExchange exchange, int status, byte[] response) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        try (exchange) {
            exchange.sendResponseHeaders(status, response.length);
            exchange.getResponseBody().write(response);
        }
    }
}
