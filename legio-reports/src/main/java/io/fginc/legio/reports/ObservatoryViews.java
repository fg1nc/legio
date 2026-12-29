package io.fginc.legio.reports;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.jar.JarFile;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Explicitly installed, trusted local view modules. Both hosts authenticate callers before dispatch. */
public final class ObservatoryViews implements HttpHandler {
    public static final String PATH = "/api/observatory/views";
    private static final String SCRIPT = "view.js";
    private static final int MAX_SCRIPT = 512 * 1024;
    private static final System.Logger LOG = System.getLogger(ObservatoryViews.class.getName());

    private record View(byte[] script, HttpHandler handler) {}

    private final Map<String, View> views = new LinkedHashMap<>();
    private final byte[] index;

    public ObservatoryViews() {
        this(System.getenv().getOrDefault("LEGIO_OBSERVATORY_VIEWS", ""));
    }

    ObservatoryViews(String paths) {
        for (String file : paths.split(Pattern.quote(File.pathSeparator))) {
            if (file.isBlank()) continue;
            try {
                install(Path.of(file));
            } catch (IOException | ReflectiveOperationException | RuntimeException | LinkageError failure) {
                LOG.log(
                        System.Logger.Level.WARNING,
                        "Ignoring Observatory view {0} ({1})",
                        file,
                        failure.getClass().getSimpleName());
            }
        }
        index = views.keySet().stream()
                .map(id -> "\"" + id + "\"")
                .collect(Collectors.joining(",", "{\"version\":1,\"views\":[", "]}"))
                .getBytes(StandardCharsets.UTF_8);
    }

    private void install(Path path) throws IOException, ReflectiveOperationException {
        try (var jar = new JarFile(path.toFile())) {
            var attrs = jar.getManifest().getMainAttributes();
            var id = attrs.getValue("Observatory-View");
            var type = attrs.getValue("Observatory-Handler");
            var entry = jar.getJarEntry(SCRIPT);
            if (id == null
                    || !id.matches("[a-z][a-z0-9-]{0,47}")
                    || views.containsKey(id)
                    || type == null
                    || entry == null
                    || entry.getSize() < 1
                    || entry.getSize() > MAX_SCRIPT
                    || attrs.containsKey(java.util.jar.Attributes.Name.CLASS_PATH))
                throw new IOException("Invalid view manifest or script");
            byte[] script;
            try (var in = jar.getInputStream(entry)) {
                script = in.readNBytes(MAX_SCRIPT + 1);
            }
            if (script.length > MAX_SCRIPT) throw new IOException("Oversized script");
            // Keep the installed loader alive for lazy loading. No host classes on the parent path.
            var loader = new URLClassLoader(new URL[] {path.toUri().toURL()}, ClassLoader.getPlatformClassLoader());
            try {
                var handler = loader.loadClass(type)
                        .asSubclass(HttpHandler.class)
                        .getConstructor()
                        .newInstance();
                views.put(id, new View(script, handler));
            } catch (ReflectiveOperationException | RuntimeException | LinkageError failure) {
                loader.close();
                throw failure;
            }
        }
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        var headers = ex.getResponseHeaders();
        headers.set("Cache-Control", "no-store");
        headers.set("X-Content-Type-Options", "nosniff");
        String path = ex.getRequestURI().getRawPath();
        if (!"GET".equals(ex.getRequestMethod())) {
            headers.set("Allow", "GET");
            ex.sendResponseHeaders(405, -1);
            return;
        }
        if (PATH.equals(path)) {
            send(ex, "application/json", index);
            return;
        }
        if (!path.startsWith(PATH + "/")) {
            ex.sendResponseHeaders(404, -1);
            return;
        }
        String[] parts = path.substring(PATH.length() + 1).split("/", -1);
        var view = views.get(parts[0]);
        if (view == null || parts.length != 2 || !parts[1].matches("[a-z][a-z0-9-]{0,47}|view\\.js")) {
            ex.sendResponseHeaders(404, -1);
            return;
        }
        if (SCRIPT.equals(parts[1])) {
            send(ex, "text/javascript", view.script());
            return;
        }
        try {
            view.handler().handle(ex);
        } catch (IOException | RuntimeException | LinkageError failure) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "View {0} failed ({1})",
                    parts[0],
                    failure.getClass().getSimpleName());
            if (ex.getResponseCode() < 0) ex.sendResponseHeaders(503, -1);
            else ex.close();
        }
    }

    private static void send(HttpExchange ex, String type, byte[] body) throws IOException {
        ex.getResponseHeaders().set("Content-Type", type + "; charset=utf-8");
        ex.sendResponseHeaders(200, body.length);
        try (var out = ex.getResponseBody()) {
            out.write(body);
        }
    }
}
