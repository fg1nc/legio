package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.operations.OperatorReports.*;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Client behavior against different versions of the server. */
class NuntiusTest {

    @Test
    void publicMethodsBelongToDeclaredPortableContracts() throws Exception {
        for (var method : Nuntius.class.getDeclaredMethods()) {
            int modifiers = method.getModifiers();
            if (!java.lang.reflect.Modifier.isPublic(modifiers)
                    || java.lang.reflect.Modifier.isStatic(modifiers)
                    || method.isSynthetic()) continue;
            if (method.getName().equals("reports") && method.getParameterCount() == 0) {
                assertEquals(io.fginc.legio.operations.OperatorReports.class, method.getReturnType());
            } else if (method.getName().equals("workflows") && method.getParameterCount() == 0) {
                assertEquals(io.fginc.legio.operations.WorkflowFiles.class, method.getReturnType());
            } else {
                Class<?> contract = switch (method.getName()) {
                    case "files", "fileTrees" -> io.fginc.legio.operations.FileAccess.class;
                    default -> io.fginc.legio.api.Legio.class;
                };
                assertEquals(
                        contract.getMethod(method.getName(), method.getParameterTypes())
                                .getReturnType(),
                        method.getReturnType());
            }
        }
    }

    @Test
    void maintenancePreviewUsesGetWhileDrainStillRequiresPut() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/cluster/maintenance", ex -> {
            try (ex) {
                byte[] result =
                        (ex.getRequestMethod() + " " + ex.getRequestURI().getQuery()).getBytes(StandardCharsets.UTF_8);
                ex.sendResponseHeaders(200, result.length);
                ex.getResponseBody().write(result);
            }
        });
        server.start();
        URI uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        try (var client = Nuntius.connect(uri, null)) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> client.reports().maintenance("target", MaintenanceAction.RESTART, Format.JSON));
            assertEquals(
                    "GET format=json&key=target@123&value=preview",
                    client.reports().maintenance("target@123", MaintenanceAction.PREVIEW, Format.JSON));
            assertEquals(
                    "PUT format=text&key=target@123&value=start",
                    client.reports().maintenance("target@123", MaintenanceAction.START, Format.TEXT));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void connectsWithTheUrlAsText() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            try (ex) {
                byte[] result = String.valueOf(ex.getRequestHeaders().getFirst("Authorization"))
                        .getBytes(StandardCharsets.UTF_8);
                ex.sendResponseHeaders(200, result.length);
                ex.getResponseBody().write(result);
            }
        });
        server.start();
        String url = "http://127.0.0.1:" + server.getAddress().getPort();
        try (var anonymous = Nuntius.connect(url);
                var authenticated = Nuntius.connect(url, "secret")) {
            assertEquals("null", anonymous.map("cities").get("FR"));
            assertEquals("Bearer secret", authenticated.map("cities").get("FR"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void refusesTextThatIsNotTheUrlOfOneServer() {
        for (var text : List.of(
                "", "localhost", "localhost:8080", "ftp://localhost", "http://", "http://a:8080,http://b:8080")) {
            assertThrows(IllegalArgumentException.class, () -> Nuntius.connect(text), text);
            assertThrows(IllegalArgumentException.class, () -> Nuntius.connect(text, "secret"), text);
        }
    }

    @Test
    void readsOnlyPrintableNamesAndRetainsSpaces() throws Exception {
        assertEquals(
                List.of("cities", "été + 2026"),
                names(200, "text/plain; charset=utf-8", "cities\n\033[2J\n\nété + 2026\n"));
        assertEquals(List.of(), names(200, "text/plain", ""));
    }

    @Test
    void serversWithoutTheNamesFormatGiveNoCandidates() throws Exception {
        assertEquals(List.of(), names(200, "application/json", "{\"complete\":true,\"maps\":[]}\n"));
        assertEquals(List.of(), names(404, "text/plain", "Not found"));
    }

    @Test
    void reportsAccessErrorsToTheCaller() {
        var denied = assertThrows(HttpStatusException.class, () -> names(403, "text/plain", "Forbidden"));
        assertEquals(403, denied.statusCode());
        assertEquals("Forbidden", denied.body());
    }

    @Test
    void unverifiableChunkedDownloadIsRejectedBeforeWriting(@TempDir Path temp) throws Exception {
        var target = Files.writeString(temp.resolve("file"), "previous");
        var failure = assertThrows(
                IOException.class,
                () -> download(target, ex -> {
                    ex.sendResponseHeaders(200, 0); // chunked, as a server older than the client answers
                    ex.getResponseBody().write(1);
                }));
        assertEquals(
                "Cannot verify the download: the response has no Content-Length."
                        + " The server is probably older than this client: update it."
                        + " Otherwise a proxy between them removes the length: let it pass Content-Length through.",
                failure.getMessage());
        assertEquals("previous", Files.readString(target));
        assertEquals(List.of(target), entries(temp));
    }

    @Test
    void cutTransferNeverReplacesTheExistingFile(@TempDir Path temp) throws Exception {
        var target = Files.writeString(temp.resolve("file"), "previous");
        assertThrows(
                IOException.class,
                () -> download(target, ex -> {
                    ex.sendResponseHeaders(200, 10);
                    ex.getResponseBody().write(new byte[] {1, 2, 3, 4});
                    ex.getResponseBody().flush(); // the client has the first bytes, then the connection drops
                }));
        assertEquals("previous", Files.readString(target));
        assertEquals(List.of(target), entries(temp), "the temporary file is deleted");
    }

    @Test
    void completeTransferReplacesTheExistingFile(@TempDir Path temp) throws Exception {
        var target = Files.writeString(temp.resolve("file"), "previous");
        assertEquals(3, download(target, ex -> {
            ex.sendResponseHeaders(200, 3);
            ex.getResponseBody().write(new byte[] {1, 2, 3});
        }));
        assertArrayEquals(new byte[] {1, 2, 3}, Files.readAllBytes(target));
        assertEquals(List.of(target), entries(temp));
    }

    private static long download(Path target, com.sun.net.httpserver.HttpHandler handler)
            throws IOException, InterruptedException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/files/docs/download", ex -> {
            try (ex) {
                handler.handle(ex);
            }
        });
        server.start();
        URI uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        try (var client = Nuntius.connect(uri, null)) {
            return client.files("docs").download("file", target);
        } finally {
            server.stop(0);
        }
    }

    private static List<Path> entries(Path dir) throws IOException {
        try (var files = Files.list(dir)) {
            return files.toList();
        }
    }

    private static List<String> names(int status, String type, String body) throws IOException, InterruptedException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/maps", ex -> {
            try (ex) {
                if (!ex.getRequestMethod().equals("GET")
                        || !"format=names".equals(ex.getRequestURI().getQuery())
                        || !"Bearer test-token".equals(ex.getRequestHeaders().getFirst("Authorization"))) {
                    ex.sendResponseHeaders(400, -1);
                    return;
                }
                byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", type);
                ex.sendResponseHeaders(status, bytes.length);
                ex.getResponseBody().write(bytes);
            }
        });
        server.start();
        URI uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        try (var client = Nuntius.connect(uri, "test-token")) {
            return client.observe().mapNames();
        } finally {
            server.stop(0);
        }
    }
}
