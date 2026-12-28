package io.fginc.legio.examples;

import com.google.gson.Gson;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Private, loopback-only browser UI. The listener chooses a free port, also used to check Host and Origin. */
final class DemoWeb implements AutoCloseable {
    private final HttpServer server;
    private final String host;
    private final DemoRunner runner;
    private final Gson json = new Gson();
    private final Map<String, DemoCatalog.Entry> catalog = DemoCatalog.read();

    static void serve(DemoOutput out) throws IOException {
        DemoWeb gallery = new DemoWeb(Duration.ofMinutes(2));
        Runtime.getRuntime().addShutdownHook(new Thread(gallery::close));
        out.println("Galerie de démos Legio • " + gallery.url() + "/   (Ctrl+C pour quitter)");
    }

    DemoWeb(Duration limit) throws IOException {
        runner = new DemoRunner(limit);
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        host = "127.0.0.1:" + server.getAddress().getPort();
        server.createContext("/", this::handle);
        server.start();
    }

    String url() {
        return "http://" + host;
    }

    @Override
    public void close() {
        runner.close();
        server.stop(0);
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            var headers = exchange.getRequestHeaders();
            String path = exchange.getRequestURI().getRawPath();
            String method = exchange.getRequestMethod();
            boolean post = method.equals("POST");
            if (!List.of(host).equals(headers.get("Host"))
                    || ((post || headers.containsKey("Origin"))
                            && !List.of(url()).equals(headers.get("Origin")))
                    || (path.startsWith("/api/") && !"1".equals(headers.getFirst("X-Legio-Gallery")))) {
                exchange.sendResponseHeaders(403, -1);
            } else if (method.equals("GET")) {
                get(exchange, path);
            } else if (post) {
                post(exchange, path);
            } else {
                exchange.sendResponseHeaders(405, -1);
            }
        }
    }

    private void get(HttpExchange exchange, String path) throws IOException {
        switch (path) {
            case "/" -> send(exchange, "text/html", DemoCatalog.resource("index.html"));
            case "/mark.svg" -> send(exchange, "image/svg+xml", DemoCatalog.resource("mark.svg"));
            case "/gallery.css" -> send(exchange, "text/css", DemoCatalog.resource("gallery.css"));
            case "/gallery.js" -> send(exchange, "text/javascript", DemoCatalog.resource("gallery.js"));
            case "/api/catalog" -> send(exchange, "application/json", json.toJson(catalog.values()));
            case "/api/run" -> send(exchange, "application/json", json.toJson(runner.snapshot()));
            default -> {
                var entry =
                        path.startsWith("/api/source/") ? catalog.get(path.substring("/api/source/".length())) : null;
                if (entry != null) {
                    send(exchange, "text/plain", entry.source());
                } else {
                    exchange.sendResponseHeaders(404, -1);
                }
            }
        }
    }

    private void post(HttpExchange exchange, String path) throws IOException {
        boolean accepted;
        if (path.startsWith("/api/start/")) {
            var demo = Demos.find(path.substring("/api/start/".length()));
            if (demo.isEmpty()) {
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            try {
                accepted = runner.start(demo.get());
            } catch (IOException e) {
                exchange.sendResponseHeaders(500, -1);
                return;
            }
        } else if (path.matches("/api/stop/[0-9]{1,18}")) {
            accepted = runner.stop(Long.parseLong(path.substring("/api/stop/".length())));
        } else {
            exchange.sendResponseHeaders(404, -1);
            return;
        }
        exchange.sendResponseHeaders(accepted ? 204 : 409, -1);
    }

    private static void send(HttpExchange exchange, String type, String content) throws IOException {
        var headers = exchange.getResponseHeaders();
        headers.set("Content-Type", type + "; charset=utf-8");
        headers.set("Cache-Control", "no-store");
        headers.set(
                "Content-Security-Policy",
                "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'");
        headers.set("X-Content-Type-Options", "nosniff");
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, bytes.length);
        exchange.getResponseBody().write(bytes);
    }
}
