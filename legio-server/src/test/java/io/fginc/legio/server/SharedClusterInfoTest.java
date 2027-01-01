package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.Authenticator;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import java.io.ByteArrayInputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.zip.GZIPInputStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The routes the pages poll, over HTTP, on a clock that only the test moves. */
class SharedClusterInfoTest {

    private static final String VIEWER = "viewer";
    private static final HttpClient CLIENT = HttpClient.newHttpClient();

    private static LegioNode legio;

    private final AtomicLong clock = new AtomicLong();
    private final AtomicInteger collections = new AtomicInteger();
    private volatile Supplier<CompletableFuture<ClusterInfo>> source = () -> legio.clusterInfo();
    private HttpServer server;

    @BeforeAll
    static void startNode() {
        int port = TestPorts.free(1)[0];
        legio = LegioNode.start(LegioConfig.builder()
                .clusterName("shared-cluster-info-" + System.nanoTime())
                .port(port)
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .persistIdentity(false)
                .multicast(false)
                .banner(false)
                .build());
        legio.memberMap("prices").put("k", "v");
        legio.memberMap("secret").put("k", "v");
    }

    @AfterAll
    static void stopNode() {
        legio.close();
    }

    @BeforeEach
    void serve() throws Exception {
        SharedClusterInfo clusterInfo = new SharedClusterInfo(
                () -> {
                    collections.incrementAndGet();
                    return source.get();
                },
                clock::get);
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/info", ex -> HttpApi.info(clusterInfo, ex));
        server.createContext("/api/maps", new MapsApi(legio, clusterInfo)::handle)
                .setAuthenticator(new Authenticator() {
                    @Override
                    public Result authenticate(HttpExchange ex) {
                        return new Success(
                                VIEWER.equals(ex.getRequestHeaders().getFirst("Authorization"))
                                        ? MapAccess.client(VIEWER, "read=prices")
                                        : MapAccess.operator());
                    }
                });
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void severalPagesCauseOneCollection() throws Exception {
        var release = new CompletableFuture<Void>();
        source = () -> release.thenCompose(go -> legio.clusterInfo());
        List<CompletableFuture<HttpResponse<String>>> pages = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            pages.add(CLIENT.sendAsync(request("/info?shared=true", null), HttpResponse.BodyHandlers.ofString()));
            pages.add(CLIENT.sendAsync(
                    request("/api/maps?shared=true&details=overview", null), HttpResponse.BodyHandlers.ofString()));
        }
        // Whoever comes while it is under way waits for it, whoever comes soon after reads it again.
        release.complete(null);
        for (var page : pages) assertEquals(200, page.get(30, TimeUnit.SECONDS).statusCode());
        assertEquals(1, collections.get());

        clock.addAndGet(SharedClusterInfo.MAX_AGE.toNanos());
        assertTrue(get("/info?shared=true", null).contains("\"ageMillis\":1500,"));
        assertEquals(1, collections.get());

        clock.incrementAndGet();
        assertTrue(get("/info?shared=true", null).contains("\"ageMillis\":0,"));
        assertEquals(2, collections.get());
    }

    @Test
    void aCollectionUnderWayIsSharedWhateverItsAge() {
        var answer = new CompletableFuture<ClusterInfo>();
        var clusterInfo = new SharedClusterInfo(() -> answer.copy(), clock::get);
        var underWay = clusterInfo.shared();
        clock.addAndGet(Duration.ofSeconds(10).toNanos());
        assertSame(underWay, clusterInfo.shared());
        answer.complete(legio.info());
        assertNotSame(underWay, clusterInfo.shared());
    }

    @Test
    void aFailedCollectionIsNotKept() throws Exception {
        source = () -> CompletableFuture.failedFuture(new IllegalStateException("no answer"));
        assertEquals(500, send("/info?shared=true", null).statusCode());
        source = () -> {
            throw new IllegalStateException("not started");
        };
        assertEquals(500, send("/info?shared=true", null).statusCode());
        source = () -> legio.clusterInfo();
        assertEquals(200, send("/info?shared=true", null).statusCode());
        assertEquals(3, collections.get());
    }

    @Test
    void eachCallerReadsItsOwnMapsInTheSharedCollection() throws Exception {
        for (String route : List.of(
                "/api/maps?shared=true",
                "/api/maps?shared=true&details=overview",
                "/api/maps?shared=true&format=names")) {
            String operator = get(route, null);
            assertTrue(operator.contains("prices") && operator.contains("secret"), operator);
            String viewer = get(route, VIEWER);
            assertTrue(viewer.contains("prices") && !viewer.contains("secret"), viewer);
            assertTrue(get(route, null).contains("secret"));
        }
        assertEquals(1, collections.get());
    }

    @Test
    void aReaderThatDoesNotAskForItNeverGetsTheSharedCollection() throws Exception {
        get("/info?shared=true", null);
        legio.memberMap("just-written").put("k", "v");
        assertFalse(get("/api/maps?shared=true", null).contains("just-written"), "the clock has not moved");
        assertEquals(1, collections.get());

        for (String route : List.of("/info", "/info?format=text", "/api/maps", "/api/maps?format=names")) {
            assertTrue(get(route, null).contains("just-written"), route);
        }
        assertEquals(5, collections.get());
        // Nor does its answer replace the one the pages share.
        assertFalse(get("/api/maps?shared=true", null).contains("just-written"));
    }

    @Test
    void thePolledDocumentLeavesTheMapsOutAndIsCompressed() throws Exception {
        String whole = get("/info", null);
        assertTrue(whole.contains("\"maps\":[{\"name\":") && !whole.contains("ageMillis"), whole);
        String polled = get("/info?shared=true", null);
        assertFalse(polled.contains("\"maps\":[{\"name\":"), polled);
        assertTrue(polled.contains("\"partitions\":[{\"id\":0,"), polled);

        var response = CLIENT.send(
                HttpRequest.newBuilder(uri("/info?shared=true"))
                        .header("Accept-Encoding", "gzip, deflate, br, zstd")
                        .build(),
                HttpResponse.BodyHandlers.ofByteArray());
        assertEquals("gzip", response.headers().firstValue("Content-Encoding").orElseThrow());
        try (var gzip = new GZIPInputStream(new ByteArrayInputStream(response.body()))) {
            assertEquals(polled.strip(), new String(gzip.readAllBytes(), StandardCharsets.UTF_8));
        }
        assertTrue(response.body().length * 5 < polled.length(), response.body().length + " of " + polled.length());
    }

    private String get(String path, String caller) throws Exception {
        HttpResponse<String> response = send(path, caller);
        assertEquals(200, response.statusCode(), response.body());
        return response.body();
    }

    private HttpResponse<String> send(String path, String caller) throws Exception {
        return CLIENT.send(request(path, caller), HttpResponse.BodyHandlers.ofString());
    }

    private HttpRequest request(String path, String caller) {
        var request = HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(30));
        if (caller != null) request.header("Authorization", caller);
        return request.build();
    }

    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + path);
    }
}
