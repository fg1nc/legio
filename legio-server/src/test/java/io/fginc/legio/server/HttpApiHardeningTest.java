package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.Socket;
import java.net.SocketException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * What a read-only identity, another site's page and a careless request can no longer do: create a
 * queue, send a huge value, write through a browser, read through a foreign host name, administer
 * from another machine without a token, or learn an exception's message.
 */
class HttpApiHardeningTest {
    private static final String VIEWER = "viewer-token-0123456789";
    private static final String EDITOR = "editor-token-0123456789";

    private static LegioNode legio;
    private static HttpApi open;
    private static HttpApi rights;
    private static final HttpClient client = HttpClient.newHttpClient();

    @BeforeAll
    static void start() throws Exception {
        legio = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName("hardening-" + System.nanoTime())
                .bindAddress("127.0.0.1")
                .port(TestPorts.one())
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build());
        // Open to the network on purpose: what such an API still refuses is tested here.
        open = HttpApi.start(
                legio,
                HttpAddress.ALL,
                0,
                false,
                true,
                HttpSecurity.NONE,
                null,
                HttpKeyLimit.fromEnvironment(Map.of()),
                null,
                io.fginc.legio.reports.WebTheme.DEFAULT,
                HttpApi.NO_TELEMETRY,
                null,
                DurableBatchesApi.DEFAULT_OBJECTS);
        rights = HttpApi.start(
                legio,
                0,
                false,
                true,
                HttpSecurity.fromEnvironment(
                        Map.of("LEGIO_HTTP_CLIENTS", "viewer:" + VIEWER + ":read=jobs\neditor:" + EDITOR + ":rw=jobs")),
                null);
    }

    @AfterAll
    static void stop() {
        open.stop();
        rights.stop();
        legio.shutdown();
    }

    private static HttpResponse<String> send(HttpApi api, String method, String path, String token, String body)
            throws Exception {
        return send(api, method, path, token, body, "http://other-site.example");
    }

    private static HttpResponse<String> send(
            HttpApi api, String method, String path, String token, String body, String origin) throws Exception {
        var b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path))
                .method(
                        method,
                        body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        if (token != null) b.header("Authorization", "Bearer " + token);
        if (origin != null) b.header("Origin", origin);
        b.header("Content-Type", "text/plain");
        return client.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void repeatedAuthenticationFailuresThrottleAllProtectedRoutesOnThisServer() throws Exception {
        try (var api = HttpApi.local(legio, "viewer:" + VIEWER + ":read=jobs")) {
            for (int i = 0; i < 10; i++) {
                assertEquals(403, send(api, "GET", "/members", VIEWER, null).statusCode());
            }
            for (int i = 0; i < 10; i++) {
                assertEquals(401, send(api, "GET", "/members", "wrong", null).statusCode());
            }
            var limited = client.send(
                    HttpRequest.newBuilder(URI.create(api.url() + "metrics"))
                            .header("X-Forwarded-For", "192.0.2.1")
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(429, limited.statusCode());
            assertEquals("1", limited.headers().firstValue("Retry-After").orElseThrow());
            assertEquals(200, send(api, "GET", "/health/live", null, null).statusCode());
            assertEquals(401, send(rights, "GET", "/members", null, null).statusCode());
        }
    }

    @Test
    void aReadCreatesNoQueueAndFixesNoCapacity() throws Exception {
        var size = send(rights, "GET", "/structures/queue/jobs/size?capacity=1", VIEWER, null);
        assertEquals(200, size.statusCode(), size.body());
        assertEquals("0", size.body().strip());
        assertEquals(
                204,
                send(rights, "GET", "/structures/queue/jobs/peek?capacity=1", VIEWER, null)
                        .statusCode());
        var offer = send(rights, "POST", "/structures/queue/jobs/offer", EDITOR, "work");
        assertEquals(200, offer.statusCode(), offer.body());
        assertEquals("true", offer.body().strip());
        // Now that a write created it, a read with another capacity is refused, and changes nothing.
        assertEquals(
                400,
                send(rights, "GET", "/structures/queue/jobs/size?capacity=1", VIEWER, null)
                        .statusCode());
        assertEquals(
                "1",
                send(rights, "GET", "/structures/queue/jobs/size", VIEWER, null)
                        .body()
                        .strip());
        var stream = send(rights, "GET", "/events/topics/jobs?capacity=0", VIEWER, null);
        assertEquals(400, stream.statusCode(), stream.body());
    }

    @Test
    void lookingForAnElementOfASetNeedsOnlyTheReadRight() throws Exception {
        String set = "/structures/set/jobs/";
        assertEquals(200, send(rights, "POST", set + "add", EDITOR, "a/b").statusCode());
        for (var search : java.util.Map.of("a/b", "true", "a", "false").entrySet()) {
            var found = send(rights, "POST", set + "contains", VIEWER, search.getKey());
            assertEquals(200, found.statusCode(), found.body());
            assertEquals(search.getValue(), found.body().strip());
        }
        assertEquals("1", send(rights, "GET", set + "size", VIEWER, null).body().strip());
        assertEquals(403, send(rights, "POST", set + "add", VIEWER, "c").statusCode());
        assertEquals(
                403,
                send(rights, "POST", "/structures/set/elsewhere/contains", VIEWER, "a")
                        .statusCode());
    }

    @Test
    void aCounterSessionReadsWithTheReadRightAndRefusesAnUnknownObservation() throws Exception {
        String counter = "/structures/counter/jobs/";
        var added = send(rights, "POST", counter + "sessionAdd?delta=-4", EDITOR, "");
        assertEquals(200, added.statusCode(), added.body());
        var fields = io.fginc.legio.api.protocol.ServiceWire.parse(added.body().strip());
        assertEquals("-4", fields.get(0));
        var read = send(rights, "POST", counter + "sessionGet", VIEWER, fields.get(1));
        assertEquals(added.body(), read.body());
        assertEquals(
                403,
                send(rights, "POST", counter + "sessionAdd?delta=1", VIEWER, "").statusCode());
        assertEquals(
                403,
                send(rights, "POST", "/structures/counter/elsewhere/sessionGet", VIEWER, "")
                        .statusCode());
        assertEquals(
                405, send(rights, "GET", counter + "sessionGet", VIEWER, null).statusCode());
        for (String invalid : List.of("sessionAdd", "sessionAdd?delta=many", "sessionAdd?delta=9223372036854775808"))
            assertEquals(
                    400, send(rights, "POST", counter + invalid, EDITOR, "").statusCode(), invalid);
        for (String route : List.of("sessionGet", "sessionAdd?delta=1"))
            assertEquals(
                    400,
                    send(rights, "POST", counter + route, EDITOR, "nonsense").statusCode(),
                    route);
        // What another counter has seen means nothing here: this copy lacks it.
        assertEquals(1, legio.counter("other").incrementAndGet());
        String elsewhere = legio.counter("other").read("").observation();
        for (String route : List.of("sessionGet", "sessionAdd?delta=1")) {
            var stale = send(rights, "POST", counter + route, EDITOR, elsewhere);
            assertEquals(412, stale.statusCode(), route);
            assertEquals("{\"error\":\"stale_replica\"}", stale.body().strip());
        }
        assertEquals(-4, legio.counter("jobs").get());
    }

    @Test
    void aWaitForAFreeSlotNeedsTheWriteRightAndABoundedTime() throws Exception {
        String wait = "/structures/queue/jobs/offerWait?timeoutMillis=";
        assertEquals(403, send(rights, "POST", wait + "0", VIEWER, "x").statusCode());
        for (String invalid : new String[] {"-1", "300001", "soon"})
            assertEquals(400, send(rights, "POST", wait + invalid, EDITOR, "x").statusCode(), invalid);
        assertEquals(405, send(rights, "GET", wait + "0", VIEWER, null).statusCode());
    }

    @Test
    void aBatchOfMessagesIsCheckedBeforeTheFirstIsPublished() throws Exception {
        String batch = "/structures/topic/jobs/publishAll";
        assertEquals(403, send(rights, "POST", batch, VIEWER, "").statusCode());
        assertEquals(405, send(rights, "GET", batch, VIEWER, null).statusCode());
        String many = ServiceWire.fields(java.util.Collections.nCopies(65, "x").toArray());
        for (String invalid : new String[] {"plain", "+YQ.~", "+YQ==", "+YQ.", "+_w", many})
            assertEquals(400, send(rights, "POST", batch, EDITOR, invalid).statusCode(), invalid);
        String big = ServiceWire.fields("ok", "x".repeat((1 << 20) + 1));
        assertEquals(413, send(rights, "POST", batch, EDITOR, big).statusCode());
        String huge = "+".repeat((4 << 20) + 1);
        assertEquals(413, send(rights, "POST", batch, EDITOR, huge).statusCode());
        var none = send(rights, "POST", batch, EDITOR, "");
        assertEquals("0", none.body().strip(), "nothing was published");
        // Larger than the limit of a single message.
        String half = "x".repeat(1 << 20);
        var published = send(rights, "POST", batch, EDITOR, ServiceWire.fields(half, "", half));
        assertEquals(200, published.statusCode(), published.body());
        assertEquals(
                "3",
                send(rights, "POST", "/structures/topic/jobs/publish", EDITOR, "last")
                        .body()
                        .strip());
    }

    @Test
    void mapWritesHaveTheSameSizeLimitOnEveryRoute() throws Exception {
        String big = "x".repeat(8 << 20);
        var legacy = send(rights, "PUT", "/maps/jobs/k", EDITOR, big);
        var v1 = send(rights, "PUT", "/v1/maps/jobs/entries/k2", EDITOR, big);
        assertEquals(413, legacy.statusCode());
        assertEquals(413, v1.statusCode());
        assertNull(legio.memberMap("jobs").get("k"));
        assertNull(legio.memberMap("jobs").get("k2"));
        String limit = "y".repeat(ClientApi.MAX_BYTES);
        assertEquals(
                201, send(rights, "PUT", "/maps/jobs/at-limit", EDITOR, limit).statusCode());
        assertEquals(limit, legio.memberMap("jobs").get("at-limit"));
        // A form can POST, not PUT: POST is no longer a way to write.
        var post = send(rights, "POST", "/maps/jobs/k", EDITOR, "v", null);
        assertEquals(405, post.statusCode());
        assertEquals("GET, PUT, DELETE", post.headers().firstValue("Allow").orElseThrow());
    }

    @Test
    void onlyBoundedRejectedUploadsGetALongerDrain() {
        assertEquals(8 << 20, Http.drainLimit(413, Integer.toString(8 << 20)));
        assertEquals(8 << 20, Http.drainLimit(414, Integer.toString(8 << 20)));
        assertEquals(65536, Http.drainLimit(414, null));
        assertEquals(16 << 20, Http.drainLimit(507, Integer.toString(16 << 20)));
        assertEquals(65536, Http.drainLimit(413, Integer.toString((8 << 20) + 1)));
        assertEquals(65536, Http.drainLimit(507, Integer.toString((16 << 20) + 1)));
        assertEquals(65536, Http.drainLimit(507, null));
        assertEquals(65536, Http.drainLimit(413, "5000000000"));
        assertEquals(65536, Http.drainLimit(403, "2000000"));
    }

    @Test
    void oneByteOverTheLimitIsRejectedOnBothRoutesAndTheNextWriteWorks() throws Exception {
        String tooLarge = "x".repeat(ClientApi.MAX_BYTES + 1);
        for (String path : java.util.List.of("/maps/jobs/boundary", "/v1/maps/jobs/entries/boundary")) {
            assertEquals(413, send(rights, "PUT", path, EDITOR, tooLarge).statusCode());
            assertNull(legio.memberMap("jobs").get("boundary"));
        }
        assertEquals(
                201, send(rights, "PUT", "/maps/jobs/boundary", EDITOR, "ok").statusCode());
        assertEquals("ok", legio.memberMap("jobs").get("boundary"));
    }

    @Test
    void bothRoutesCountDecodedKeyBytesAndLeaveOversizeEntriesUntouched() throws Exception {
        var security = HttpSecurity.fromEnvironment(
                Map.of("LEGIO_HTTP_CLIENTS", "reader:" + VIEWER + ":read=limits\nwriter:" + EDITOR + ":rw=limits"));
        var keys = HttpKeyLimit.fromEnvironment(Map.of("LEGIO_HTTP_MAX_KEY_BYTES", "6"));
        var map = legio.<String, String>memberMap("limits");
        try (var api = HttpApi.start(legio, 0, false, false, security, null, keys)) {
            for (String base : List.of("/maps/limits/", "/v1/maps/limits/entries/")) {
                boolean v1 = base.startsWith("/v1/");
                for (var entry : Map.of(
                                "abcde",
                                "abcde",
                                "abcdef",
                                "abcdef",
                                "%61%62%63%64%65%66",
                                "abcdef",
                                "%C3%A9%2F%252F",
                                "é/%2F",
                                "%F0%9F%8C%8D%C3%A9",
                                "🌍é")
                        .entrySet()) {
                    String path = base + entry.getKey();
                    assertEquals(201, send(api, "PUT", path, EDITOR, "ok").statusCode(), path);
                    assertEquals("ok", map.get(entry.getValue()));
                    var read = send(api, "GET", path, VIEWER, null);
                    assertEquals(200, read.statusCode());
                    assertEquals(v1 ? "ok" : "ok\n", read.body());
                    assertEquals(200, send(api, "DELETE", path, EDITOR, null).statusCode());
                    assertNull(map.get(entry.getValue()));
                }
                for (var entry : Map.of("abcdefg", "abcdefg", "%F0%9F%8C%8D%C3%A9%21", "🌍é!")
                        .entrySet()) {
                    String path = base + entry.getKey();
                    assertEquals(403, send(api, "PUT", path, VIEWER, "denied").statusCode());
                    assertEquals(414, send(api, "PUT", path, EDITOR, "new").statusCode());
                    assertNull(map.get(entry.getValue()));
                    map.put(entry.getValue(), "kept");
                    for (String method : List.of("GET", "PUT", "DELETE")) {
                        var response = send(api, method, path, EDITOR, method.equals("PUT") ? "overwrite" : null);
                        assertEquals(414, response.statusCode(), method + " " + path);
                        assertEquals(
                                "{\"error\":\"key_too_large\"}", response.body().strip());
                        assertEquals("kept", map.get(entry.getValue()));
                    }
                    map.remove(entry.getValue());
                }
            }
            for (String path : List.of(
                    "/map-ops/limits/putIfAbsent/abcdefg",
                    "/map-ops/limits/replace/abcdefg",
                    "/replicated/limits/entries/abcdefg")) {
                assertEquals(414, send(api, "PUT", path, EDITOR, "new").statusCode(), path);
            }
            assertNull(map.get("abcdefg"));
        }
    }

    @Test
    void withoutTokenAnotherSitesWritesAreRefused() throws Exception {
        var write = send(open, "POST", "/maps/m/k", null, "v");
        var put = send(open, "PUT", "/maps/m/k", null, "v");
        var loss = send(open, "POST", "/cluster/persistence/accept-loss", null, null);
        var state = send(open, "PUT", "/cluster/state?value=FROZEN", null, null);
        var deploy = send(open, "POST", "/compute/deploy?id=x", null, "zip");
        assertEquals(403, write.statusCode(), write.body());
        assertEquals(403, put.statusCode(), put.body());
        assertEquals(403, loss.statusCode(), loss.body());
        assertEquals(403, state.statusCode(), state.body());
        assertEquals(403, deploy.statusCode());
        assertTrue(write.body().contains("Cross-site request refused"), write.body());
        assertNull(legio.memberMap("m").get("k"));
        // The server's own pages, and clients that send no Origin, still write.
        String self = "http://127.0.0.1:" + open.port();
        assertEquals(201, send(open, "PUT", "/maps/m/own", null, "v", self).statusCode());
        assertEquals(201, send(open, "PUT", "/maps/m/tool", null, "v", null).statusCode());
        // Reads from another origin are left to the browser's same-origin policy.
        assertEquals(200, send(open, "GET", "/maps/m/own", null, null).statusCode());
        // With a token, the token is the protection: another site cannot add it.
        assertEquals(201, send(rights, "PUT", "/maps/jobs/site", EDITOR, "v").statusCode());
    }

    @Test
    void withoutTokenOnlyThisServersHostNamesAreServed() throws Exception {
        assertEquals(403, raw(open.port(), "GET", "/members", "rebound.attacker.example:" + open.port()));
        assertEquals(403, raw(open.port(), "GET", "/", "rebound.attacker.example"));
        assertEquals(200, raw(open.port(), "GET", "/members", "localhost:" + open.port()));
        assertEquals(200, raw(open.port(), "GET", "/members", "127.0.0.1:" + open.port()));
        assertEquals(200, raw(open.port(), "GET", "/members", "[::1]:" + open.port()));
        // The probes never look at the host.
        assertEquals(200, raw(open.port(), "GET", "/health/live", "rebound.attacker.example"));
        // A token makes the check useless: any name is served.
        assertEquals(401, raw(rights.port(), "GET", "/members", "rebound.attacker.example"));

        var guard = new BrowserGuard(Set.of("legio.internal"), Set.of("node-1.legio"));
        assertTrue(guard.allowedHost("legio.internal"));
        assertTrue(guard.allowedHost("node-1.legio"));
        assertTrue(guard.allowedHost("10.1.2.3"));
        assertTrue(guard.allowedHost("fe80::1"));
        assertFalse(guard.allowedHost("10.1.2.3.attacker.example"));
        assertTrue(new BrowserGuard(Set.of("*"), Set.of()).allowedHost("anything.example"));
        assertEquals("node-1.legio", BrowserGuard.hostName("Node-1.Legio.:8080"));
        assertEquals("::1", BrowserGuard.hostName("[::1]:8080"));
        assertNull(BrowserGuard.hostName("user@host"));
        assertNull(BrowserGuard.hostName("host:port"));
        assertEquals(
                Set.of("legio.internal", "*"),
                HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_ALLOWED_HOSTS", " Legio.Internal, *,"))
                        .allowedHosts());
    }

    /** A request with this {@code Host} header (none when null), which {@link HttpClient} cannot send. */
    private static int raw(int port, String method, String path, String host) throws IOException {
        try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), port)) {
            String request = method + " " + path + " HTTP/1.1\r\n" + (host == null ? "" : "Host: " + host + "\r\n")
                    + "Connection: close\r\n\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            String status = new String(socket.getInputStream().readNBytes(12), StandardCharsets.US_ASCII);
            return Integer.parseInt(status.substring(9, 12));
        }
    }

    @Test
    void aMalformedEscapeIsABadRequestNotAClosedConnection() throws Exception {
        // The JDK's server parses the request line as a URI and answers 400 itself.
        for (String path : new String[] {
            "/maps/a%zz",
            "/maps/a/b%",
            "/structures/counter/c/get?format=%G1",
            "/map-ops/m/size?x=%2",
            "/info?format=%",
            "/cluster/state?value=%zz",
            "/events/maps/a%2",
            "/health/safe/1?x=%"
        }) {
            assertEquals(400, raw(open.port(), "GET", path, "localhost"), path);
        }
    }

    @Test
    void withoutTokenAdministrationAnswersOnlyThisMachine() throws Exception {
        InetAddress lan = nonLoopbackAddress();
        assumeTrue(lan != null, "no network address besides the loopback one");
        String other = "http://" + lan.getHostAddress() + ":" + open.port();
        for (var request : new String[][] {
            {"PUT", "/cluster/state?value=FROZEN"},
            {"PUT", "/cluster/attribute?key=a&value=b"},
            {"POST", "/cluster/persistence/accept-loss"},
            {"POST", "/cluster/persistence/backup?name=b"},
            {"POST", "/cluster/persistence/restore?name=b"},
            {"DELETE", "/applications/any"}
        }) {
            var res = client.send(
                    HttpRequest.newBuilder(URI.create(other + request[1]))
                            .method(request[0], HttpRequest.BodyPublishers.noBody())
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(403, res.statusCode(), request[1] + " " + res.body());
            assertTrue(res.body().contains("LEGIO_HTTP_TOKEN"), res.body());
        }
        assertEquals("ACTIVE", legio.clusterState().name());
        // Reads stay open, and the same writes from this machine are served.
        assertEquals(
                200,
                client.send(
                                HttpRequest.newBuilder(URI.create(other + "/cluster/state"))
                                        .build(),
                                HttpResponse.BodyHandlers.ofString())
                        .statusCode());
        assertEquals(
                404, send(open, "DELETE", "/applications/any", null, null, null).statusCode());
    }

    @Test
    void oneCallerHoldsABoundedNumberOfEventStreams() throws Exception {
        // A server of its own: the streams of this test hold their places until the server notices.
        HttpApi own = HttpApi.start(
                legio,
                0,
                false,
                false,
                HttpSecurity.fromEnvironment(
                        Map.of("LEGIO_HTTP_CLIENTS", "viewer:" + VIEWER + ":read=jobs\neditor:" + EDITOR + ":rw=jobs")),
                null);
        var streams = new ArrayList<HttpResponse<java.io.InputStream>>();
        try {
            for (int i = 0; i < EventsApi.MAX_STREAMS_PER_CALLER; i++) {
                var stream = client.send(
                        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + own.port() + "/events/maps/jobs"))
                                .header("Authorization", "Bearer " + VIEWER)
                                .build(),
                        HttpResponse.BodyHandlers.ofInputStream());
                assertEquals(200, stream.statusCode());
                streams.add(stream);
            }
            var refused = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + own.port() + "/events/maps/jobs"))
                            .header("Authorization", "Bearer " + VIEWER)
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(429, refused.statusCode(), refused.body());
            // Another identity keeps its own streams.
            var other = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + own.port() + "/events/maps/jobs"))
                            .header("Authorization", "Bearer " + EDITOR)
                            .build(),
                    HttpResponse.BodyHandlers.ofInputStream());
            assertEquals(200, other.statusCode());
            streams.add(other);
        } finally {
            for (var stream : streams) stream.body().close();
            own.stop();
        }
    }

    @Test
    void withoutTokenARequestRelayedByAProxyIsNotLocal() throws Exception {
        for (String header : new String[] {"Forwarded", "X-Forwarded-For", "X-Real-IP"}) {
            var res = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + open.port() + "/applications/any"))
                            .header(header, header.equals("Forwarded") ? "for=203.0.113.7" : "203.0.113.7")
                            .DELETE()
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(403, res.statusCode(), header + " " + res.body());
        }
        assertEquals(
                404, send(open, "DELETE", "/applications/any", null, null, null).statusCode());
    }

    private static InetAddress nonLoopbackAddress() throws SocketException {
        for (NetworkInterface nic : NetworkInterface.networkInterfaces().toList()) {
            if (!nic.isUp() || nic.isLoopback()) continue;
            for (InetAddress address : nic.inetAddresses().toList()) {
                if (address instanceof Inet4Address && !address.isLoopbackAddress()) return address;
            }
        }
        return null;
    }

    @Test
    void theWebConsoleCannotBeFramedNorLoadOtherSitesCode() throws Exception {
        var page = send(open, "GET", "/", null, null, null);
        assertEquals(200, page.statusCode());
        String policy = page.headers().firstValue("Content-Security-Policy").orElseThrow();
        assertTrue(policy.contains("frame-ancestors 'none'"), policy);
        assertTrue(policy.contains("default-src 'self'"), policy);
        assertEquals("no-referrer", page.headers().firstValue("Referrer-Policy").orElseThrow());
        assertEquals(
                "nosniff", page.headers().firstValue("X-Content-Type-Options").orElseThrow());
    }

    @Test
    void aFailureNeverTellsItsExceptionMessage() throws Exception {
        // The node's exception names the reserved map. Neither registry name may reach the caller.
        for (String name : List.of("__legio.service:compute/jobs", "__legio.service-data:compute/apps")) {
            var stats = send(open, "GET", "/stats/" + name, null, null, null);
            assertEquals(500, stats.statusCode());
            assertEquals("{\"error\":\"Statistics unavailable: see the server log\"}\n", stats.body());
        }
    }

    @Test
    void aFloodOfLongSafetyChecksNeverTurnsTheProbesAway() throws Exception {
        // A single member with a backup to keep is never SAFE: each check waits its full time.
        var flood = new ArrayList<CompletableFuture<HttpResponse<String>>>();
        for (int i = 0; i < 12; i++) {
            flood.add(client.sendAsync(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + open.port() + "/health/safe/8"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString()));
        }
        Thread.sleep(500);
        var probes = new java.util.TreeMap<Integer, Integer>();
        for (int i = 0; i < 6; i++) {
            var probe = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + open.port() + "/health/safe/1"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            probes.merge(probe.statusCode(), 1, Integer::sum);
        }
        assertEquals(Map.of(503, 6), probes, "readiness probes under a flood of long checks");
        long turnedAway = flood.stream()
                .map(CompletableFuture::join)
                .filter(r -> r.statusCode() == 429)
                .count();
        assertEquals(12 - SafetyProbe.MAX_WAITING_PER_ADDRESS, turnedAway, "long checks from one address");
        assertTrue(flood.stream()
                .map(CompletableFuture::join)
                .allMatch(r -> r.statusCode() == 429 || r.statusCode() == 503));
    }

    @Test
    void shortTokensAreRefusedAtStart() {
        var operator = assertThrows(
                IllegalArgumentException.class,
                () -> HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", "fifteen-chars-x")));
        assertTrue(operator.getMessage().contains("16"), operator.getMessage());
        assertFalse(operator.getMessage().contains("fifteen"), operator.getMessage());
        var clientToken = assertThrows(
                IllegalArgumentException.class,
                () -> HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_CLIENTS", "desk:short-token:read=a")));
        assertFalse(clientToken.getMessage().contains("short-token"), clientToken.getMessage());
        HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", "sixteen-chars-xx"));
    }
}
