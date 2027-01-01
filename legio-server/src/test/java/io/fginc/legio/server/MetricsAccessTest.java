package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterState;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What the {@code metrics} right of {@code LEGIO_HTTP_CLIENTS} opens, and everything it does not. */
@Timeout(120)
class MetricsAccessTest {
    private static final String OPERATOR = "test-operator-credential";
    private static final String METRICS = "test-metrics-credential";
    private static final String BOTH = "test-metrics-and-map-credential";
    private static final String READER = "test-reader-credential";
    private static final List<String> CREDENTIALS = List.of(OPERATOR, METRICS, BOTH, READER);

    private static LegioNode legio;
    private static HttpApi api;
    private static HttpClient http;

    @BeforeAll
    static void start() throws Exception {
        legio = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .service(io.fginc.legio.stream.api.Streams.SERVICE)
                .clusterName("metrics-access-" + UUID.randomUUID())
                .multicast(false)
                .persistIdentity(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .banner(false)
                .build());
        var security = HttpSecurity.fromEnvironment(Map.of(
                "LEGIO_HTTP_TOKEN",
                OPERATOR,
                "LEGIO_HTTP_CLIENTS",
                "prometheus:" + METRICS + ":metrics\n"
                        + "desk:" + BOTH + ":read=prices,metrics,batch-read=nightly\n"
                        + "reader:" + READER + ":read=prices"));
        api = HttpApi.start(legio, 0, false, true, security, null);
        http = HttpClient.newHttpClient();
        legio.<String, String>map("prices").put("bread", "2");
        legio.<String, String>replicatedMap("prices").put("bread", "2");
        legio.counter("prices").addAndGet(5);
        legio.list("prices").add("2");
    }

    @AfterAll
    static void stop() {
        if (http != null) http.close();
        if (api != null) api.stop();
        if (legio != null) legio.shutdown();
    }

    /** A request, and whether the operator gets an answer to it here without changing anything. */
    private record Route(String method, String path, boolean read) {}

    /** At least one request per context of the server, and per operation when a context has several. */
    private static List<Route> routes() {
        var routes = new ArrayList<Route>();
        for (String path : List.of(
                // Maps and what they hold.
                "/maps/prices",
                "/maps/prices/bread",
                "/v1/maps/prices/entries/bread",
                "/stats/prices",
                "/api/maps",
                "/api/maps?format=names",
                "/api/maps?details=stats",
                "/api/maps?details=stats&format=fields",
                "/api/maps?details=overview",
                "/api/maps/prices",
                "/api/maps/prices/entries",
                "/api/maps/prices/entry?key=bread",
                "/map-ops/prices/keys",
                "/map-ops/prices/list",
                "/map-ops/prices/size",
                "/map-ops/prices/contains/bread",
                "/map-ops/prices/indexes",
                "/map-ops/prices/stats?format=fields",
                "/map-ops/prices/route?format=fields&key=bread",
                "/replicated/prices/entries/bread",
                "/replicated/prices/keys",
                "/replicated/prices/list",
                "/replicated/prices/size",
                // Other structures and files.
                "/structures/id",
                "/structures/counter/prices/get",
                "/structures/set/prices/list",
                "/structures/queue/prices/peek",
                "/structures/queue/prices/size",
                "/structures/multimap/prices/values/bread",
                "/structures/ringbuffer/prices/read?ringCapacity=4",
                "/structures/ringbuffer/prices/bounds?ringCapacity=4",
                "/structures/list/prices/get?index=0",
                "/structures/list/prices/size",
                "/structures/list/prices/page",
                "/file-ops/trees",
                "/api/files",
                // The cluster, its logs and its administration.
                "/members",
                "/info",
                "/info?format=text",
                "/cluster/logs/members",
                "/cluster/observe/info",
                "/cluster/observe/cluster",
                "/cluster/observe/persistence",
                "/cluster/observe/maintenance",
                "/cluster/audit",
                "/cluster/maintenance",
                "/cluster/state",
                "/cluster/members",
                "/cluster/partitions",
                "/cluster/migrations",
                "/cluster/quorum",
                "/cluster/metrics",
                "/cluster/persistence",
                "/applications",
                "/api/datasets/jobs",
                "/compute/jobs",
                "/compute/cron",
                "/compute/services",
                // The web console.
                "/",
                "/ui/app.js",
                "/api/observatory",
                "/api/observatory/history",
                "/api/observatory/cp",
                "/api/observatory/about",
                "/api/observatory/compute",
                "/api/observatory/streams",
                "/api/observatory/traffic",
                "/api/observatory/diagnostic.zip")) routes.add(new Route("GET", path, true));
        for (String path : List.of(
                "/cluster/logs",
                "/cluster/logs/recent",
                "/cluster/attribute",
                "/cluster/tls",
                "/cluster/observe/jvm?uuid=x&generation=1",
                "/api/observatory/jvm?member=x&generation=1",
                "/api/observatory/batches",
                "/api/observatory/workflows",
                "/api/observatory/workflows?id=close",
                "/api/observatory/views",
                "/api/observatory/link",
                "/api/observatory/key",
                "/events/maps/prices",
                "/events/topics/prices",
                "/batches/status?id=nightly",
                "/batches/open?id=nightly",
                "/batches/page?id=nightly&revision=1&index=0&limit=1",
                "/api/files/docs/download?path=/a",
                "/api/datasets/outcome?id=x",
                "/api/datasets/result?id=x",
                "/map-ops/prices/query",
                "/unknown",
                "/metric",
                "/v1/metrics",
                "/maps/../metrics")) routes.add(new Route("GET", path, false));
        for (String change : List.of(
                "PUT /maps/prices/bread",
                "DELETE /maps/prices/bread",
                "PUT /v1/maps/prices/entries/bread",
                "DELETE /v1/maps/prices/entries/bread",
                "PUT /map-ops/prices/putIfAbsent/bread",
                "PUT /map-ops/prices/replace/bread",
                "PUT /map-ops/prices/setTtl/bread",
                "PUT /map-ops/prices/putMaxIdle/bread",
                "DELETE /map-ops/prices/clear",
                "POST /map-ops/prices/getAll",
                "POST /map-ops/prices/putAll",
                "POST /map-ops/prices/removeAll",
                "POST /map-ops/prices/page",
                "POST /map-ops/prices/load",
                "POST /map-ops/prices/loadKeys?replace=true",
                "DELETE /map-ops/prices/evict/bread",
                "DELETE /map-ops/prices/evictAll",
                "PUT /map-ops/prices/putTransient/bread",
                "POST /map-ops/prices/flush",
                "PUT /map-ops/prices/indexes",
                "PUT /replicated/prices/entries/bread",
                "DELETE /replicated/prices/entries/bread",
                "DELETE /replicated/prices/clear",
                "POST /structures/counter/prices/add",
                "POST /structures/counter/prices/sessionGet",
                "POST /structures/counter/prices/sessionAdd?delta=1",
                "POST /structures/set/prices/add",
                "POST /structures/set/prices/contains",
                "POST /structures/queue/prices/offer",
                "POST /structures/queue/prices/offerWait",
                "POST /structures/multimap/prices/add/bread",
                "POST /structures/queue/prices/poll",
                "POST /structures/topic/prices/publish",
                "POST /structures/topic/prices/publishAll",
                "POST /structures/ringbuffer/prices/add?ringCapacity=4",
                "POST /structures/list/prices/add",
                "POST /structures/list/prices/insert?index=0",
                "POST /structures/list/prices/set?index=0",
                "POST /structures/list/prices/remove?index=0",
                "POST /file-ops/mkdir?tree=docs&path=/a",
                "POST /batches/cancel?id=nightly&revision=1",
                "POST /batches/submit",
                "POST /compute/deploy",
                "POST /compute/submit",
                "POST /portable/compute/query",
                "POST /portable/compute/execute-on-key",
                "POST /portable/compute/batch",
                "POST /portable/compute/jobs",
                "POST /portable/compute/unknown",
                "POST /portable/schedule/add",
                "POST /portable/schedule/runs",
                "POST /portable/cp/open",
                "POST /portable/cp-semaphore/drain",
                "POST /portable/cp-map/set",
                "POST /portable/reference/get",
                "POST /portable/reference/compare-and-set",
                "POST /portable/latch/await",
                "POST /portable/latch/count-down",
                "POST /portable/unknown",
                "GET /portable/compute/query",
                "POST /cluster/logs?level=debug",
                "PUT /cluster/state?value=PASSIVE",
                "PUT /cluster/attribute?key=a&value=b",
                "PUT /cluster/maintenance?key=x%401&value=start",
                "POST /cluster/tls",
                "POST /cluster/persistence/backup",
                "POST /cluster/persistence/restore?name=x",
                "POST /cluster/persistence/accept-loss",
                "POST /api/network?peers=x",
                "PUT /api/observatory/views/x",
                "POST /api/observatory/streams/cursor",
                "DELETE /applications/x")) {
            routes.add(new Route(change.split(" ")[0], change.split(" ")[1], false));
        }
        return routes;
    }

    @Test
    void theMetricsRightOpensNoOtherRoute() throws Exception {
        var opened = new ArrayList<String>();
        for (Route route : routes()) {
            String request = route.method() + " " + route.path();
            var refused = send(route.method(), route.path(), METRICS);
            if (refused.statusCode() != 403 || !refused.body().strip().equals("{\"error\":\"Forbidden\"}"))
                opened.add(request + " answered " + refused.statusCode() + " " + refused.body());
            if (!route.read()) continue;
            // The same request means something to the server: the right is what is missing.
            int status = send(route.method(), route.path(), OPERATOR).statusCode();
            assertEquals(2, status / 100, request + " " + status);
        }
        assertEquals(List.of(), opened);
        assertEquals("2", legio.<String, String>map("prices").get("bread"));
        assertEquals("2", legio.<String, String>replicatedMap("prices").get("bread"));
        assertEquals(5, legio.counter("prices").get());
        assertEquals(1, legio.list("prices").size());
        assertEquals(ClusterState.ACTIVE, legio.clusterState());
        assertNull(legio.memberAttributes().get("a"));
    }

    @Test
    void theMetricsRightReadsTheSameMetricsAsTheOperatorOnTheExactPath() throws Exception {
        var scrape = send("GET", "/metrics", METRICS);
        assertEquals(200, scrape.statusCode());
        assertEquals(
                "text/plain; version=0.0.4; charset=utf-8",
                scrape.headers().firstValue("Content-Type").orElseThrow());
        var operator = send("GET", "/metrics", OPERATOR);
        assertEquals(series(operator.body()), series(scrape.body()));
        assertTrue(scrape.body().contains("legio_ready 1\n"));
        // Whatever the answer says besides its measures reaches both callers alike.
        assertEquals(operator.headers().map().keySet(), scrape.headers().map().keySet());

        assertEquals(200, send("HEAD", "/metrics", METRICS).statusCode());
        for (String method : List.of("POST", "PUT", "DELETE"))
            assertEquals(405, send(method, "/metrics", METRICS).statusCode(), method);
        for (String path : List.of("/metrics/", "/metrics/other", "/metricsx", "/metrics/../info", "/%6detrics")) {
            var other = send("GET", path, METRICS);
            assertEquals(404, other.statusCode(), path);
            assertFalse(other.body().contains("legio_"), path);
        }
    }

    private static List<String> series(String metrics) {
        return metrics.lines()
                .filter(line -> !line.startsWith("#"))
                .map(line -> line.substring(0, line.lastIndexOf(' ')))
                .toList();
    }

    @Test
    void anUnknownCallerIsChallengedOnTheMetricsAndEverywhereElse() throws Exception {
        var all = new ArrayList<>(routes());
        all.add(new Route("GET", "/metrics", true));
        // A successful operator request resets the peer delay, not the listener-wide window.
        // Keep this matrix of refusals separate from the listener used by the other tests.
        var security = HttpSecurity.fromEnvironment(
                Map.of("LEGIO_HTTP_TOKEN", OPERATOR, "LEGIO_HTTP_CLIENTS", "prometheus:" + METRICS + ":metrics"));
        try (var target = HttpApi.start(legio, 0, false, true, security, null)) {
            for (Route route : all) {
                assertEquals(
                        200, afterBackoff(target, "GET", "/members", OPERATOR).statusCode());
                for (String token : new String[] {null, "test-metrics-credentia", METRICS + "x", ""}) {
                    var refused = afterBackoff(target, route.method(), route.path(), token);
                    assertEquals(401, refused.statusCode(), route + " " + token);
                    assertEquals(
                            "Bearer realm=\"legio\"",
                            refused.headers().firstValue("WWW-Authenticate").orElseThrow());
                    assertFalse(refused.body().contains("legio_"), route.path());
                }
            }
        }
    }

    private static HttpResponse<String> afterBackoff(HttpApi target, String method, String path, String token)
            throws Exception {
        var answer = send(target, method, path, token);
        if (answer.statusCode() != 429) return answer;
        assertEquals("1", answer.headers().firstValue("Retry-After").orElseThrow());
        Thread.sleep(1000);
        return send(target, method, path, token);
    }

    @Test
    void theOtherClientsKeepTheirRights() throws Exception {
        for (String token : List.of(READER, BOTH)) {
            assertEquals("2\n", send("GET", "/maps/prices/bread", token).body());
            assertEquals(
                    "prices\n", send("GET", "/api/maps?format=names", token).body());
            assertEquals(200, send("GET", "/structures/id", token).statusCode());
            assertEquals(403, send("PUT", "/maps/prices/bread", token).statusCode());
            assertEquals(403, send("GET", "/maps/orders/1", token).statusCode());
            assertEquals(403, send("GET", "/members", token).statusCode());
            assertEquals(403, send("GET", "/cluster/audit", token).statusCode());
            assertEquals(403, send("GET", StreamsApi.PATH, token).statusCode());
            assertEquals(403, send("POST", StreamsApi.PATH + "/cursor", token).statusCode());
        }
        assertEquals(403, send("GET", "/metrics", READER).statusCode());
        assertEquals(200, send("GET", "/metrics", BOTH).statusCode());
        assertNotEquals(403, send("GET", "/batches/status?id=nightly", BOTH).statusCode());
    }

    @Test
    void theMetricsAndTheAuditNeverNameACredential() throws Exception {
        send("PUT", "/cluster/state?value=PASSIVE", METRICS);
        String audit = send("GET", "/cluster/audit", OPERATOR).body();
        assertTrue(audit.contains("\"actor\":\"prometheus\""), audit);
        String metrics = send("GET", "/metrics", METRICS).body();
        for (String credential : CREDENTIALS) {
            assertFalse(audit.contains(credential));
            assertFalse(metrics.contains(credential));
        }
        assertFalse(metrics.contains("prometheus"));
    }

    @Test
    void aServerWithThisClientAloneIsClosedToEveryoneElse() throws Exception {
        var security = HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_CLIENTS", "prometheus:" + METRICS + ":metrics"));
        assertEquals("HTTP with token", security.describe());
        try (var alone = HttpApi.start(legio, 0, false, true, security, null)) {
            assertEquals(200, send(alone, "GET", "/metrics", METRICS).statusCode());
            assertEquals(401, send(alone, "GET", "/metrics", null).statusCode());
            for (String path : List.of("/", "/maps/prices/bread", "/cluster/state")) {
                assertEquals(401, send(alone, "GET", path, null).statusCode(), path);
                assertEquals(403, send(alone, "GET", path, METRICS).statusCode(), path);
            }
            assertEquals(
                    401,
                    send(alone, "PUT", "/cluster/state?value=PASSIVE", null).statusCode());
            assertEquals(200, send(alone, "GET", "/health/ready", null).statusCode());
        }
    }

    @Test
    void anInvalidMetricsRuleIsRefusedWithoutShowingTheToken() {
        for (String policy :
                List.of("metrics,metrics", "metrics=", "metrics=prices", "Metrics", "metrics,", " metrics")) {
            var refused = assertThrows(
                    IllegalArgumentException.class,
                    () -> HttpSecurity.fromEnvironment(
                            Map.of("LEGIO_HTTP_CLIENTS", "prometheus:" + METRICS + ":" + policy)),
                    policy);
            assertFalse(refused.getMessage().contains(METRICS), policy);
        }
    }

    @Test
    void aShortTokenIsNamedByItsLine() {
        String clients = "desk:" + METRICS + ":read=prices\nfirst-field:short:metrics";
        var refused = assertThrows(
                IllegalArgumentException.class,
                () -> HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_CLIENTS", clients)));
        assertEquals(
                "Invalid LEGIO_HTTP_CLIENTS: the token of line 2 must have at least 16 characters",
                refused.getMessage());
    }

    private static HttpResponse<String> send(String method, String path, String token) throws Exception {
        return send(api, method, path, token);
    }

    private static HttpResponse<String> send(HttpApi api, String method, String path, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path))
                .method(method, HttpRequest.BodyPublishers.noBody());
        if (token != null) request.header("Authorization", "Bearer " + token);
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }
}
