package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.querycache.QueryCache;
import io.fginc.legio.querycache.QueryCache.State;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Followed maps and their views over HTTP: the wire, the loss of the connection, a slow client, the rights. */
@Timeout(120)
class FollowTest {
    private static final MapPredicate ALL = new MapPredicate("*");
    private static LegioNode near;
    private static LegioNode far;

    private static LegioNode start(String cluster, int[] ports, int index) throws Exception {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .port(ports[index])
                .seeds("127.0.0.1:" + ports[0])
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .build());
    }

    @BeforeAll
    static void open() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = UUID.randomUUID().toString();
        near = start(cluster, ports, 0);
        far = start(cluster, ports, 1);
        await(() -> List.of(near, far).stream().allMatch(n -> n.members().size() == 2 && n.isReady()));
    }

    @AfterAll
    static void close() {
        if (far != null) far.close();
        if (near != null) near.close();
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() >= end) fail("Timed out");
            Thread.sleep(10);
        }
    }

    private static URI uri(HttpApi api) {
        return URI.create("http://127.0.0.1:" + api.port());
    }

    private static String name() {
        return "follow-" + UUID.randomUUID();
    }

    private static HttpRequest request(HttpApi api, String options) {
        return HttpRequest.newBuilder(uri(api).resolve("/events/follow/" + options))
                .build();
    }

    /** Reads the raw stream: a client that filtered by itself would hide what the server sends. */
    @Test
    void theStreamHoldsTheMatchingEntriesOnly() throws Exception {
        String name = name();
        var writer = far.map(name);
        for (int i = 0; i < 100; i++) writer.put("other-" + i, "secret");
        writer.put("k", "v");
        try (var api = HttpApi.local(near);
                var http = HttpClient.newHttpClient()) {
            var response = http.send(
                    request(api, name + "?format=fields&where=this%20%3D%20'v'"),
                    HttpResponse.BodyHandlers.ofInputStream());
            assertEquals(200, response.statusCode());
            assertEquals(
                    "text/event-stream; charset=utf-8",
                    response.headers().firstValue("Content-Type").orElseThrow());
            var entries = new ArrayList<List<String>>();
            var loaded = new ArrayList<Integer>();
            try (var body = new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
                while (loaded.isEmpty() || loaded.getLast() > 0) {
                    String line = body.readLine();
                    if (!line.startsWith("data: ")) continue;
                    var call = ServiceWire.parse(line.substring(6));
                    switch (call.getFirst()) {
                        case "LOADED" -> loaded.add(Integer.parseInt(call.get(2)));
                        case "ENTRY" -> entries.add(call);
                        default -> fail(line);
                    }
                }
            }
            assertEquals(1, entries.size());
            assertEquals(List.of("k", "v"), entries.getFirst().subList(2, 4));
            assertEquals(271, loaded.size(), "once each partition");

            for (String invalid : List.of(
                    "?format=fields",
                    "?where=*",
                    "?format=json&where=*",
                    "?format=fields&where=this",
                    "?format=fields&where="))
                assertEquals(
                        400,
                        http.send(request(api, name + invalid), HttpResponse.BodyHandlers.ofString())
                                .statusCode(),
                        invalid);
        }
    }

    @Test
    void aStreamCountsAmongThoseOfItsCallerUntilItIsClosed() throws Exception {
        String all = name() + "?format=fields&where=*";
        try (var api = HttpApi.local(near);
                var http = HttpClient.newHttpClient()) {
            List<InputStream> open = new ArrayList<>();
            for (int i = 0; i < EventsApi.MAX_STREAMS_PER_CALLER; i++)
                open.add(http.send(request(api, all), HttpResponse.BodyHandlers.ofInputStream())
                        .body());
            assertEquals(
                    429,
                    http.send(request(api, all), HttpResponse.BodyHandlers.ofString())
                            .statusCode());
            open.getFirst().close();
            // the server notices at its next line, a keep-alive at the latest
            await(() -> {
                try (var body = http.send(request(api, all), HttpResponse.BodyHandlers.ofInputStream())
                        .body()) {
                    return body.read() == ':'; // ": ready", where a refusal is JSON
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            });
            for (var body : open) body.close();
        }
    }

    /** On a member and through a client: a destroyed map leaves nothing in the views open on it. */
    @Test
    void aViewFollowsADestroyedMapAndTheNextOne() throws Exception {
        String name = name();
        far.map(name).put("old", "1");
        try (var api = HttpApi.local(near);
                var client = Nuntius.connect(uri(api));
                var member = QueryCache.open("member", near.map(name), ALL);
                var remote = QueryCache.open("remote", client.map(name), ALL)) {
            for (var view : List.of(member, remote)) await(() -> view.state() == State.READY && view.size() == 1);
            assertTrue(far.objects().destroy(io.fginc.legio.api.DistributedObjects.MAP, name));
            for (var view : List.of(member, remote)) await(() -> view.state() == State.READY && view.size() == 0);
            far.map(name).put("new", "2");
            for (var view : List.of(member, remote)) await(() -> view.entries().equals(Map.of("new", "2")));
        }
    }

    @Test
    void aViewOutlivesTheRestartOfItsServer() throws Exception {
        String name = name();
        var writer = far.map(name);
        for (int i = 0; i < 20; i++) writer.put("k" + i, "1");
        var api = HttpApi.local(near);
        int port = api.port();
        try (var client = Nuntius.connect(uri(api));
                var view = QueryCache.open("v", client.map(name), ALL)) {
            assertTrue(view.awaitReady(Duration.ofSeconds(30)));
            api.close();
            await(() -> view.state() == State.STALE);
            writer.put("k0", "2");
            writer.remove("k1");
            writer.put("new", "1");
            assertEquals("1", view.get("k0"), "the last known value");
            assertEquals(20, view.size());
            api = HttpApi.start(near, port, false, false);
            assertTrue(view.awaitReady(Duration.ofSeconds(30)));
            assertEquals("2", view.get("k0"));
            assertNull(view.get("k1"));
            assertEquals("1", view.get("new"));
            assertEquals(20, view.size());
            writer.put("k0", "3");
            await(() -> view.get("k0").equals("3"));
        } finally {
            api.close();
        }
    }

    @Test
    void aViewMovesToAnotherServer() throws Exception {
        String name = name();
        near.map(name).put("k", "1");
        try (var second = HttpApi.local(far)) {
            var first = HttpApi.local(near);
            try (var client = Nuntius.connect(List.of(uri(first), uri(second)), null);
                    var view = QueryCache.open("v", client.map(name), ALL)) {
                assertTrue(view.awaitReady(Duration.ofSeconds(30)));
                first.close();
                near.map(name).put("k", "2");
                await(() -> view.get("k").equals("2") && view.state() == State.READY);
            } finally {
                first.close();
            }
        }
    }

    @Test
    void aViewNeedsTheRightToReadTheMapEachTimeItConnects() throws Exception {
        String operatorToken = "operator-token-0123456789", readerToken = "reader-token-0123456789";
        var security = HttpSecurity.fromEnvironment(Map.of(
                "LEGIO_HTTP_TOKEN", operatorToken, "LEGIO_HTTP_CLIENTS", "reader:" + readerToken + ":read=docs"));
        near.map("docs").put("k", "v");
        var api = HttpApi.local(near, security, false);
        int port = api.port();
        try (var reader = Nuntius.connect(uri(api), readerToken)) {
            var refused = assertThrows(LegioException.class, () -> QueryCache.open("v", reader.map("secrets"), ALL));
            assertEquals(
                    403,
                    assertInstanceOf(HttpStatusException.class, refused.getCause())
                            .statusCode());
            var view = QueryCache.open("v", reader.map("docs"), ALL);
            assertTrue(view.awaitReady(Duration.ofSeconds(30)));
            assertEquals("v", view.get("k"));
            api.close();
            var withdrawn = HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", operatorToken));
            api = HttpApi.start(near, port, false, false, withdrawn, null);
            await(() -> view.state() == State.CLOSED);
            assertNotNull(view.status().cause());
            assertEquals(0, view.status().entries());
            assertThrows(IllegalStateException.class, () -> view.get("k"));
        } finally {
            api.close();
        }
    }

    /** The client stops reading: the server holds the follower, and the members drop what they cannot keep. */
    @Test
    void aClientTooSlowIsToldItIsStaleThenCatchesUp() throws Exception {
        String name = name();
        var writer = far.map(name);
        var stuck = new CountDownLatch(1);
        var stale = new AtomicInteger();
        var ready = new CountDownLatch(1);
        Map<String, String> held = new ConcurrentHashMap<>();
        var follower = new MapFollower<String, String>() {
            @Override
            public void onEntry(int partition, String key, String value) {
                try {
                    stuck.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                held.put(key, value);
            }

            @Override
            public void onRemoved(int partition, String key) {
                held.remove(key);
            }

            @Override
            public void onStale(int partition) {
                stale.incrementAndGet();
            }

            @Override
            public void onLoaded(int partition, int remaining) {
                if (remaining == 0) ready.countDown();
            }
        };
        try (var api = HttpApi.local(near);
                var client = Nuntius.connect(uri(api))) {
            client.map(name).follow(ALL, follower);
            assertTrue(ready.await(30, TimeUnit.SECONDS));
            String padding = "x".repeat(1_000);
            for (int round = 0; round < 60; round++) {
                for (int batch = 0; batch < 10; batch++) {
                    Map<String, String> entries = new HashMap<>();
                    for (int i = 0; i < 64; i++) entries.put("k" + (batch * 64 + i), round + padding);
                    writer.putAll(entries);
                }
            }
            for (int i = 0; i < 100; i++) writer.remove("k" + i);
            assertEquals(0, stale.get());
            stuck.countDown();
            await(() -> stale.get() > 0);
            await(() -> held.size() == 540 && held.values().stream().allMatch(v -> v.equals(59 + padding)));
        }
    }

    @Test
    @SuppressWarnings("try") // closed before the end, to see what it releases
    void theServerKeepsABoundedPartOfWhatAClientDoesNotRead() throws Exception {
        String name = name();
        try (var followed = FollowedMap.open(near, name, ALL)) {
            var writer = far.map(name);
            String value = "x".repeat(100_000);
            for (int i = 0; i < 100; i++) writer.put("k" + i, value);
            await(() -> followed.waiting() > FollowedMap.MAX_WAITING);
            Thread.sleep(300);
            assertTrue(followed.waiting() < FollowedMap.MAX_WAITING + 200_000, "waiting " + followed.waiting());
            Thread held = Thread.ofVirtual().start(() -> followed.onStale(0));
            assertFalse(held.join(Duration.ofMillis(200)));
            followed.close();
            assertTrue(held.join(Duration.ofSeconds(10)), "the end releases the calls");
        }
    }
}
