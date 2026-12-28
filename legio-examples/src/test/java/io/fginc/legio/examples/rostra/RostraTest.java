package io.fginc.legio.examples.rostra;

import static org.junit.jupiter.api.Assertions.*;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.fginc.legio.TestPorts;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(90)
class RostraTest {
    private static final Gson JSON = new Gson();
    private HttpClient client;
    private String origin;

    @Test
    void launchesLocallyByDefaultAndOnlyEnablesLanExplicitly() {
        assertEquals(new RostraOptions(false, true), RostraOptions.parse(List.of()));
        assertEquals(new RostraOptions(true, true), RostraOptions.parse(List.of("--lan")));
        assertEquals(new RostraOptions(false, false), RostraOptions.parse(List.of("--no-browser")));
        assertEquals(new RostraOptions(true, false), RostraOptions.parse(List.of("--no-browser", "--lan")));
        assertEquals(new RostraOptions(true, false), RostraOptions.parse(List.of("--lan", "--no-browser")));
        assertThrows(IllegalArgumentException.class, () -> RostraOptions.parse(List.of("--lan", "--lan")));
        assertThrows(IllegalArgumentException.class, () -> RostraOptions.parse(List.of("--unknown")));
        String url = "http://127.0.0.1:12345/";
        assertEquals(List.of("open", url), RostraOptions.browserCommand("Mac OS X", url));
        assertEquals(List.of("xdg-open", url), RostraOptions.browserCommand("Linux", url));
        assertEquals(
                List.of("rundll32", "url.dll,FileProtocolHandler", url),
                RostraOptions.browserCommand("Windows 11", url));
    }

    @Test
    void lanRequiresASecretAndDefaultsToMulticastWithoutReusingServerIdentity() {
        assertThrows(IllegalArgumentException.class, () -> RostraOptions.lanConfig(Map.of("LEGIO_INSECURE", "true")));
        var config = RostraOptions.lanConfig(Map.of(
                "LEGIO_CLUSTER_SECRET",
                UUID.randomUUID().toString(),
                "LEGIO_CLUSTER_NAME",
                "production",
                "LEGIO_NODE_ID",
                "server"));
        assertTrue(config.multicast());
        assertEquals("legio-rostra", config.clusterName());
        assertFalse(config.persistIdentity());
        assertNull(config.nodeId());
    }

    @Test
    void separateLanListenersShareConversationsButNeverControlEachOther() throws Exception {
        int[] ports = TestPorts.free(2);
        String secret = UUID.randomUUID().toString();
        var env = new java.util.HashMap<>(Map.of(
                "LEGIO_CLUSTER_SECRET",
                secret,
                "LEGIO_BIND_ADDRESS",
                "127.0.0.1",
                "LEGIO_PUBLIC_ADDRESS",
                "127.0.0.1",
                "LEGIO_SEEDS",
                "127.0.0.1:" + ports[0],
                "LEGIO_PORT",
                Integer.toString(ports[0])));
        var first = RostraOptions.lanConfig(env);
        assertFalse(first.multicast());
        env.put("LEGIO_PORT", Integer.toString(ports[1]));
        try (var a = new Rostra(0, true, first);
                var b = new Rostra(0, true, RostraOptions.lanConfig(env));
                var http = HttpClient.newHttpClient()) {
            client = http;
            origin = a.url();
            var alice = post("join", "", Map.of());
            String token = alice.get("token").getAsString();
            origin = b.url();
            var bob = post("join", "", Map.of());
            String second = bob.get("token").getAsString();
            assertNotEquals(alice.get("node"), bob.get("node"));
            assertNotEquals(
                    alice.getAsJsonObject("user").get("name"),
                    bob.getAsJsonObject("user").get("name"));
            var state = post("state", second, Map.of("room", "general"));
            assertTrue(state.get("lan").getAsBoolean());
            assertEquals(2, state.getAsJsonArray("nodes").size());
            assertEquals(0, state.getAsJsonArray("hosts").size());
            assertEquals(
                    401,
                    request("state", token, Map.of("room", "general"), origin).statusCode());
            String remote = alice.get("node").getAsString();
            assertEquals(
                    400,
                    request("power", second, Map.of("node", remote, "online", false), origin)
                            .statusCode());
            assertEquals(
                    400,
                    request("route", second, Map.of("node", remote), origin).statusCode());
            String toAlice = "dm:" + alice.getAsJsonObject("user").get("id").getAsString();
            String toBob = "dm:" + bob.getAsJsonObject("user").get("id").getAsString();
            post("post", second, Map.of("room", toAlice, "text", "Salve !"));
            origin = a.url();
            assertTrue(post("state", token, Map.of("room", "general"))
                    .getAsJsonObject("unread")
                    .has(toBob));
            var conversation = post("state", token, Map.of("room", toBob));
            assertFalse(conversation.getAsJsonObject("unread").has(toBob));
            assertEquals(
                    "Salve !",
                    conversation
                            .getAsJsonObject("state")
                            .getAsJsonArray("messages")
                            .get(0)
                            .getAsJsonObject()
                            .get("text")
                            .getAsString());
        }
    }

    @Test
    void threeGuestsOnSeparateMembersKeepTheirConversationAndFilesAcrossAHandOff() throws Exception {
        try (var app = new Rostra(0);
                var http = HttpClient.newHttpClient()) {
            client = http;
            origin = app.url();
            assertEquals(
                    403,
                    request("join", "", Map.of(), "http://elsewhere.invalid").statusCode());
            assertEquals(
                    401, request("state", "", Map.of("room", "general"), origin).statusCode());
            var a = post("join", "", Map.of());
            var b = post("join", "", Map.of());
            var c = post("join", "", Map.of());
            assertEquals(
                    List.of("A", "B", "C"),
                    List.of(a, b, c).stream()
                            .map(j -> j.get("node").getAsString())
                            .toList());
            String alice = a.get("token").getAsString();
            String bob = b.get("token").getAsString();
            String eve = c.get("token").getAsString();
            String toBob = "dm:" + b.getAsJsonObject("user").get("id").getAsString();
            String toAlice = "dm:" + a.getAsJsonObject("user").get("id").getAsString();
            String data = Base64.getEncoder().encodeToString("été 🌿".getBytes(StandardCharsets.UTF_8));
            post("attach", alice, Map.of("room", toBob, "data", data, "filename", "été.txt"));
            var inbox = post("state", bob, Map.of("room", "general"));
            assertTrue(inbox.getAsJsonObject("unread").has(toAlice));
            var attachment = post("state", bob, Map.of("room", toAlice))
                    .getAsJsonObject("state")
                    .getAsJsonArray("messages")
                    .get(0)
                    .getAsJsonObject();
            String id = attachment.get("attachment").getAsString();
            assertEquals("été.txt", attachment.get("filename").getAsString());
            var file = Map.of("id", id, "room", toAlice);
            assertEquals(400, request("download", eve, file, origin).statusCode());
            post("post", alice, Map.of("room", "general", "text", "Ave !"));
            post("power", alice, Map.of("node", "A", "online", false));
            var switched = post("state", alice, Map.of("room", "general"));
            assertNotEquals("A", switched.get("node").getAsString());
            assertEquals(
                    "Ave !",
                    switched.getAsJsonObject("state")
                            .getAsJsonArray("messages")
                            .get(0)
                            .getAsJsonObject()
                            .get("text")
                            .getAsString());
            assertEquals(
                    400,
                    request("power", bob, Map.of("node", "C", "online", false), origin)
                            .statusCode());
            assertArrayEquals(
                    Base64.getDecoder().decode(data),
                    request("download", bob, file, origin).body());
            post("power", bob, Map.of("node", "A", "online", true));
            post("route", alice, Map.of("node", "A"));
            assertEquals(
                    "A",
                    post("state", alice, Map.of("room", "general")).get("node").getAsString());
            post("leave", alice, Map.of());
            assertEquals(
                    401,
                    request("state", alice, Map.of("room", "general"), origin).statusCode());
        }
    }

    private JsonObject post(String path, String token, Map<String, ?> body) throws Exception {
        var response = request(path, token, body, origin);
        String content = new String(response.body(), StandardCharsets.UTF_8);
        assertEquals(200, response.statusCode(), content);
        return JsonParser.parseString(content).getAsJsonObject();
    }

    private HttpResponse<byte[]> request(String path, String token, Map<String, ?> body, String from) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(origin + "/api/" + path))
                .header("Origin", from)
                .header("X-Rostra", "1")
                .header("X-Session", token)
                .timeout(Duration.ofSeconds(30))
                .POST(HttpRequest.BodyPublishers.ofString(JSON.toJson(body)))
                .build();
        return client.send(request, HttpResponse.BodyHandlers.ofByteArray());
    }
}
