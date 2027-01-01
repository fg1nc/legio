package io.fginc.legio.examples;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Set;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class DemoWebTest {
    private final HttpClient client = HttpClient.newHttpClient();
    private DemoWeb web;

    @AfterEach
    void close() {
        client.close();
        if (web != null) {
            web.close();
        }
    }

    @Test
    void entireRegistryHasFrenchTutorialsAndPackagedJava() throws Exception {
        web = new DemoWeb(Duration.ofMinutes(2));
        assertTrue(web.url().startsWith("http://127.0.0.1:"));
        assertTrue(get("/").contains("gallery.js"));
        assertTrue(get("/gallery.js").contains("X-Legio-Gallery"));
        assertTrue(get("/gallery.css").contains("@media"));
        var entries = JsonParser.parseString(get("/api/catalog")).getAsJsonArray();
        Set<String> expected = Demos.ALL.stream().map(Demo::name).collect(Collectors.toSet());
        assertEquals(expected.size(), entries.size());
        String script = get("/gallery.js");
        String titles = script.substring(script.indexOf("const titles = {"), script.indexOf("const states = {"));
        for (var element : entries) {
            var entry = element.getAsJsonObject();
            String id = entry.get("id").getAsString();
            assertTrue(expected.remove(id), id);
            assertTrue(
                    Pattern.compile("[\\s{,]'?" + id + "'?: '").matcher(titles).find(),
                    "no title in gallery.js: " + id);
            String summary = entry.get("summary").getAsString();
            assertTrue(!summary.isBlank() && !summary.contains("\\|"), summary);
            assertTrue(!entry.get("duration").getAsString().isBlank(), id);
            String source = get("/api/source/" + id);
            assertTrue(source.contains("Demos.main(\"" + id + "\")"), id);
        }
    }

    @Test
    void rejectsCrossOriginUnknownAndGetLaunches() throws Exception {
        web = new DemoWeb(Duration.ofMinutes(2));
        String start = "/api/start/map";
        assertEquals(
                403,
                execute(request(start).POST(HttpRequest.BodyPublishers.noBody()))
                        .statusCode());
        assertEquals(
                403,
                execute(request(start)
                                .header("Origin", "https://example.com")
                                .POST(HttpRequest.BodyPublishers.noBody()))
                        .statusCode());
        assertEquals(
                403,
                execute(HttpRequest.newBuilder(URI.create(web.url() + start))
                                .header("Origin", web.url())
                                .POST(HttpRequest.BodyPublishers.noBody()))
                        .statusCode());
        assertEquals(404, execute(request(start)).statusCode());
        assertEquals(404, execute(request("/api/source/..%2FDemos")).statusCode());
        assertEquals(404, post("/api/start/all"));
        assertEquals(404, post("/api/start/map%20--web"));
        assertEquals("idle", status().get("state").getAsString());
    }

    @Test
    void rejectsAnotherHostEvenOnLoopback() throws Exception {
        web = new DemoWeb(Duration.ofMinutes(2));
        URI uri = URI.create(web.url());
        try (var socket = new Socket(uri.getHost(), uri.getPort())) {
            socket.setSoTimeout(5000);
            String request = "GET / HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            String response = new String(socket.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
            assertTrue(response.startsWith("HTTP/1.1 403"), response);
        }
    }

    @Test
    void stopOnlyTheCurrentRunThenRelaunchAndReadItsResults() throws Exception {
        web = new DemoWeb(Duration.ofMinutes(2));
        assertEquals(204, post("/api/start/redundancy"));
        assertEquals(409, post("/api/start/map"));
        assertEquals(409, post("/api/stop/0"));
        assertEquals(204, post("/api/stop/1"));
        await("stopped");
        assertEquals(204, post("/api/start/redundancy"));
        assertEquals(409, post("/api/stop/1"));
        var result = await("passed");
        String output = result.getAsJsonArray("lines").asList().stream()
                .map(JsonElement::getAsString)
                .collect(Collectors.joining("\n"));
        // Apply the page's own pattern: the diagram needs one SAFE before the crash and one after,
        // and the demo's title, printed first, also names the three states.
        var declared =
                Pattern.compile("const safe = text\\.match\\(/(.+)/gm\\)").matcher(get("/gallery.js"));
        assertTrue(declared.find());
        var safe = Pattern.compile(declared.group(1), Pattern.MULTILINE)
                .matcher(output)
                .results()
                .map(MatchResult::start)
                .toList();
        int risk = output.indexOf("redundancy AT_RISK");
        assertEquals(2, safe.size(), output);
        assertTrue(safe.get(0) < risk && risk < safe.get(1), output);
        assertTrue(output.contains("node 2 reads 1,000 of the 1,000 entries"), output);
    }

    @Test
    void opensInteractiveRostraFromTheGalleryAndStopsIt() throws Exception {
        web = new DemoWeb(Duration.ofMinutes(2));
        assertEquals(204, post("/api/start/rostra"));
        var link = Pattern.compile("Rostra • (http://127\\.0\\.0\\.1:[0-9]{1,5}/)");
        while (true) {
            var run = status();
            assertEquals("running", run.get("state").getAsString(), run.toString());
            var address = run.getAsJsonArray("lines").asList().stream()
                    .map(JsonElement::getAsString)
                    .map(link::matcher)
                    .filter(m -> m.matches())
                    .findFirst();
            if (address.isPresent()) {
                URI origin = URI.create(address.get().group(1));
                var page = execute(HttpRequest.newBuilder(origin));
                assertEquals(200, page.statusCode());
                assertTrue(page.body().contains("Rostra"));
                for (String resource : Set.of("app.css", "app.js", "mark.svg", "portraits.jpg", "forum.jpg")) {
                    var response = client.send(
                            HttpRequest.newBuilder(origin.resolve(resource)).build(),
                            HttpResponse.BodyHandlers.discarding());
                    assertEquals(200, response.statusCode(), resource);
                }
                break;
            }
            Thread.sleep(100);
        }
        assertEquals(204, post("/api/stop/1"));
        await("stopped");
    }

    @Test
    void killsDemoAtItsDeadline() throws Exception {
        web = new DemoWeb(Duration.ofMillis(1));
        assertEquals(204, post("/api/start/map"));
        await("timeout");
    }

    private JsonObject await(String expected) throws Exception {
        while (true) {
            JsonObject snapshot = status();
            String state = snapshot.get("state").getAsString();
            if (!state.equals("running") && !state.equals("stopping")) {
                assertEquals(expected, state, snapshot.toString());
                return snapshot;
            }
            Thread.sleep(50);
        }
    }

    private JsonObject status() throws Exception {
        return JsonParser.parseString(get("/api/run")).getAsJsonObject();
    }

    private HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create(web.url() + path)).header("X-Legio-Gallery", "1");
    }

    private String get(String path) throws Exception {
        var response = execute(request(path));
        assertEquals(200, response.statusCode(), path);
        return response.body();
    }

    private int post(String path) throws Exception {
        return execute(request(path).header("Origin", web.url()).POST(HttpRequest.BodyPublishers.noBody()))
                .statusCode();
    }

    private HttpResponse<String> execute(HttpRequest.Builder request) throws IOException, InterruptedException {
        return client.send(request.timeout(Duration.ofSeconds(5)).build(), HttpResponse.BodyHandlers.ofString());
    }
}
