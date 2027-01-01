package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.*;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.util.jar.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

class ObservatoryViewsTest {
    public static final class Sample implements HttpHandler {
        @Override
        public void handle(HttpExchange ex) throws IOException {
            if (ex.getRequestURI().getPath().endsWith("/broken")) throw new IllegalStateException();
            ex.sendResponseHeaders(204, -1);
        }
    }

    private static Path module(Path path, String id) throws Exception {
        var manifest = new Manifest();
        var attrs = manifest.getMainAttributes();
        attrs.putValue("Manifest-Version", "1.0");
        attrs.putValue("Observatory-View", id);
        attrs.putValue("Observatory-Handler", Sample.class.getName());
        String resource = Sample.class.getName().replace('.', '/') + ".class";
        try (var out = new JarOutputStream(Files.newOutputStream(path), manifest);
                var in = Sample.class.getResourceAsStream("/" + resource)) {
            out.putNextEntry(new JarEntry(resource));
            in.transferTo(out);
            out.closeEntry();
            out.putNextEntry(new JarEntry("view.js"));
            out.write("export function create(){}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            out.closeEntry();
        }
        return path;
    }

    @Test
    @DisabledOnOs(
            value = OS.WINDOWS,
            disabledReason = "Windows cannot delete the JAR of a view while its class loader keeps it open")
    void onlyExplicitModulesAreServedAndFailuresAreIsolated(@TempDir Path temp) throws Exception {
        var one = module(temp.resolve("one.jar"), "sample");
        var bad = module(temp.resolve("bad.jar"), "../other");
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", new ObservatoryViews(bad + File.pathSeparator + one + File.pathSeparator + one));
        server.start();
        try (var http = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.getAddress().getPort() + ObservatoryViews.PATH;
            assertEquals(
                    "{\"version\":1,\"views\":[\"sample\"]}", get(http, base).body());
            var js = get(http, base + "/sample/view.js");
            assertEquals(
                    "text/javascript; charset=utf-8",
                    js.headers().firstValue("Content-Type").orElseThrow());
            assertTrue(js.body().startsWith("export"));
            for (String suffix :
                    new String[] {"/missing/view.js", "/sample/extra/file", "/sample/%2e%2e", "/sample/other.js"}) {
                assertEquals(404, get(http, base + suffix).statusCode());
            }
            assertEquals(
                    405,
                    http.send(
                                    HttpRequest.newBuilder(URI.create(base + "/sample/data"))
                                            .DELETE()
                                            .build(),
                                    HttpResponse.BodyHandlers.discarding())
                            .statusCode());
            assertEquals(503, get(http, base + "/sample/broken").statusCode());
            assertEquals(204, get(http, base + "/sample/data").statusCode());
            server.removeContext("/");
            server.createContext("/", new ObservatoryViews(""));
            assertEquals("{\"version\":1,\"views\":[]}", get(http, base).body());
            assertEquals(404, get(http, base + "/sample/view.js").statusCode());
        } finally {
            server.stop(0);
        }
    }

    private static HttpResponse<String> get(HttpClient http, String url) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(url)).build(), HttpResponse.BodyHandlers.ofString());
    }
}
