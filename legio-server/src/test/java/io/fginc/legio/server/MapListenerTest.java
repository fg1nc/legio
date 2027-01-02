package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.ItemEvent;
import io.fginc.legio.api.ItemListener;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapEvent;
import io.fginc.legio.api.MapListener;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.Services;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Listeners over HTTP: what goes through the connection, its loss and the rights of the caller. */
@Timeout(90)
class MapListenerTest {
    private static LegioNode near;
    private static LegioNode far;

    private static LegioNode start(String cluster, int[] ports, int index) throws Exception {
        return start(cluster, ports, index, false);
    }

    private static LegioNode start(String cluster, int[] ports, int index, boolean lite) throws Exception {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .port(ports[index])
                .seeds("127.0.0.1:" + ports[0])
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .liteMember(lite)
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

    /** Keys whose primary is the member the server does not run on. */
    private static List<String> farKeys(String map, int count) {
        List<String> keys = new ArrayList<>();
        for (int i = 0; keys.size() < count; i++) {
            if (far.map(map)
                    .ownerOf("k" + i)
                    .orElseThrow()
                    .uuid()
                    .equals(far.localMember().uuid())) keys.add("k" + i);
        }
        return keys;
    }

    private static final class Recorder implements MapListener<String, String> {
        final List<MapEvent<String, String>> events = new CopyOnWriteArrayList<>();
        final List<Long> lost = new CopyOnWriteArrayList<>();
        final List<LegioException> ends = new CopyOnWriteArrayList<>();

        @Override
        public void onEvent(MapEvent<String, String> event) {
            events.add(event);
        }

        @Override
        public void onLost(int partition, long count) {
            lost.add(count);
        }

        @Override
        public void onEnd(LegioException cause) {
            ends.add(cause);
        }
    }

    private static List<MapEvent<String, String>> read(Services.Feed feed, int count) throws Exception {
        List<MapEvent<String, String>> events = new ArrayList<>();
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (events.size() < count && System.nanoTime() < end) {
            var e = feed.poll();
            if (e == null) continue;
            events.add(new MapEvent<>(MapEvent.Type.valueOf(e.kind().name()), e.key(), e.oldValue(), e.value()));
        }
        return events;
    }

    @Test
    void watchAndTheListenerGiveTheSameEventsOfAKeyHeldByAnotherMember() throws Exception {
        String name = "watch-" + UUID.randomUUID();
        List<String> keys = farKeys(name, 2);
        String followed = keys.get(0), other = keys.get(1);
        try (var api = HttpApi.local(near);
                var client = Nuntius.connect(uri(api));
                var remoteFeed = client.watch(name, followed);
                var localFeed = near.watch(name, followed);
                var otherFeed = client.watch(name, other);
                var wholeFeed = client.watch(name, null)) {
            var remote = new Recorder();
            var local = new Recorder();
            client.map(name).addEntryListener(followed, remote, true);
            near.map(name).addEntryListener(followed, local, true);
            var writer = far.map(name);
            for (int i = 0; i < 20; i++) {
                writer.put(followed, "a" + i);
                writer.put(other, "b" + i);
            }
            writer.remove(followed);
            writer.remove(other);
            var expected = read(remoteFeed, 21);
            assertEquals(21, expected.size());
            assertTrue(expected.stream().allMatch(e -> e.key().equals(followed)));
            assertEquals(new MapEvent<>(MapEvent.Type.ADDED, followed, null, "a0"), expected.getFirst());
            assertEquals(new MapEvent<>(MapEvent.Type.REMOVED, followed, "a19", null), expected.getLast());
            assertEquals(expected, read(localFeed, 21));
            await(() -> remote.events.size() == 21 && local.events.size() == 21);
            assertEquals(expected, remote.events);
            assertEquals(expected, local.events);
            assertTrue(read(otherFeed, 21).stream().allMatch(e -> e.key().equals(other)));
            assertEquals(42, read(wholeFeed, 42).size());
            assertNull(remoteFeed.poll());
            assertEquals(List.of(), remote.lost);
            assertEquals(List.of(), local.lost);
        }
    }

    /** Reads the raw stream: a client that filtered by itself would hide what the server sends. */
    @Test
    void theServerSendsOnlyTheEventsSelected() throws Exception {
        String name = "wire-" + UUID.randomUUID();
        try (var api = HttpApi.local(near);
                var http = HttpClient.newHttpClient()) {
            for (String options : List.of(
                    "maps/" + name + "?format=fields&key=k",
                    "entries/" + name + "?format=fields&key=k",
                    "entries/" + name + "?format=fields&values=false&where=__key%20%3D%20'k'")) {
                var response = http.send(
                        HttpRequest.newBuilder(uri(api).resolve("/events/" + options))
                                .build(),
                        HttpResponse.BodyHandlers.ofInputStream());
                assertEquals(200, response.statusCode());
                var writer = far.map(name);
                for (int i = 0; i < 100; i++) writer.put("other-" + i, "secret");
                writer.put("k", "v");
                try (var body = new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
                    String line;
                    do line = body.readLine();
                    while (!line.startsWith("data:"));
                    var event = ServiceWire.event(line.substring(6));
                    assertEquals("k", event.key(), options);
                    assertEquals(options.contains("values=false") ? null : "v", event.value(), options);
                }
                writer.clear();
            }
            for (String invalid : List.of(
                    "?format=fields&key=k&where=*",
                    "?format=fields&values=maybe",
                    "?format=fields&where=this",
                    "?format=fields&key=",
                    "?format=fields&capacity=4")) {
                var refused = http.send(
                        HttpRequest.newBuilder(uri(api).resolve("/events/entries/" + name + invalid))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(400, refused.statusCode(), invalid);
            }
        }
    }

    @Test
    void aServerThatComesBackIsFollowedAgainAndThePossibleLossSaid() throws Exception {
        String name = "restart-" + UUID.randomUUID();
        var api = HttpApi.local(near);
        int port = api.port();
        try (var client = Nuntius.connect(uri(api));
                var feed = client.watch(name, "k")) {
            var one = new Recorder();
            var open = new Recorder();
            client.map(name).addEntryListener("k", one, true);
            client.map(name).addEntryListener(new MapPredicate("this = 'open'"), open, true);
            var writer = far.map(name);
            writer.put("k", "open");
            await(() -> one.events.size() == 1 && open.events.size() == 1);
            assertEquals(1, read(feed, 1).size());
            api.close();
            writer.put("k", "closed"); // nobody listens
            Thread.sleep(500);
            api = HttpApi.start(near, port, false, false);
            await(() -> !one.lost.isEmpty() && !open.lost.isEmpty());
            // Each stream comes back on its own: the feed misses what is written before it does.
            Services.Event loss;
            do loss = feed.poll();
            while (loss == null);
            assertEquals(Services.Kind.LOST, loss.kind());
            writer.put("k", "open");
            writer.put("j", "closed");
            await(() -> one.events.size() == 2 && open.events.size() == 2);
            assertEquals(List.of(-1L), one.lost);
            assertEquals(List.of(-1L), open.lost);
            assertEquals(new MapEvent<>(MapEvent.Type.UPDATED, "k", "closed", "open"), one.events.getLast());
            assertEquals(new MapEvent<>(MapEvent.Type.ADDED, "k", null, "open"), open.events.getLast());
            assertEquals(one.events.getLast(), read(feed, 1).getFirst());
            assertEquals(List.of(), one.ends);
        } finally {
            api.close();
        }
    }

    /** The server holds no data and stays; the member that takes over knows nothing of the changes made before. */
    @Test
    void listenersHearTheMemberThatReplacesTheOnlyOneThatHeldTheMap() throws Exception {
        int[] ports = TestPorts.free(3);
        String cluster = UUID.randomUUID().toString();
        try (var server = start(cluster, ports, 0, true)) {
            var data = start(cluster, ports, 1);
            try (var api = HttpApi.local(server);
                    var client = Nuntius.connect(uri(api))) {
                await(() -> server.members().size() == 2 && data.members().size() == 2 && server.isReady());
                var all = new Recorder();
                var one = new Recorder();
                client.<String, String>map("m").addEntryListener(all, true);
                client.<String, String>map("m").addEntryListener("k", one, true);
                for (int i = 0; i < 20; i++) data.map("m").put("k", "before-" + i);
                await(() -> all.events.size() == 20 && one.events.size() == 20);
                assertEquals(List.of(), all.lost);
                assertEquals(List.of(), one.lost);

                data.close();
                await(() -> server.members().size() == 1);
                try (var anew = start(cluster, ports, 2)) {
                    await(() -> server.members().size() == 2 && anew.members().size() == 2 && anew.isReady());
                    var map = anew.<String, String>map("m");
                    for (var recorder : List.of(all, one)) {
                        await(() -> {
                            map.put("k", "after");
                            return recorder.events.size() > 20;
                        });
                        assertFalse(recorder.lost.isEmpty(), "the changes that may be missing are reported");
                    }
                    map.put("k", "last");
                    await(() -> List.of(all, one).stream()
                            .allMatch(r -> "last".equals(r.events.getLast().newValue())));
                }
            } finally {
                data.close();
            }
        }
    }

    @Test
    void aListenerMovesToAnotherServer() throws Exception {
        String name = "move-" + UUID.randomUUID();
        try (var second = HttpApi.local(far)) {
            var first = HttpApi.local(near);
            try (var client = Nuntius.connect(List.of(uri(first), uri(second)), null)) {
                var recorder = new Recorder();
                client.map(name).addEntryListener("k", recorder, true);
                near.map(name).put("k", "1");
                await(() -> recorder.events.size() == 1);
                first.close();
                await(() -> recorder.lost.equals(List.of(-1L)));
                near.map(name).put("k", "2");
                await(() -> recorder.events.size() == 2);
                assertEquals(new MapEvent<>(MapEvent.Type.UPDATED, "k", "1", "2"), recorder.events.getLast());
                assertEquals(List.of(), recorder.ends);
            } finally {
                first.close();
            }
        }
    }

    @Test
    void aListenerNeedsTheRightToReadTheMap() throws Exception {
        String operatorToken = "operator-token-0123456789", readerToken = "reader-token-0123456789";
        var security = HttpSecurity.fromEnvironment(Map.of(
                "LEGIO_HTTP_TOKEN", operatorToken, "LEGIO_HTTP_CLIENTS", "reader:" + readerToken + ":read=docs"));
        try (var api = HttpApi.local(near, security, false);
                var reader = Nuntius.connect(uri(api), readerToken)) {
            var recorder = new Recorder();
            var allowed = reader.map("docs").addEntryListener("k", recorder, true);
            near.map("docs").put("k", "v");
            await(() -> recorder.events.size() == 1);
            allowed.close();
            for (var refused : List.of(
                    assertThrows(
                            LegioException.class, () -> reader.map("secrets").addEntryListener("k", recorder, true)),
                    assertThrows(
                            LegioException.class,
                            () -> reader.map("secrets").addEntryListener(new MapPredicate("*"), recorder, true)))) {
                assertEquals(
                        403,
                        assertInstanceOf(HttpStatusException.class, refused.getCause())
                                .statusCode());
            }
        }
    }

    private static final class Items implements ItemListener<String> {
        final List<String> events = new CopyOnWriteArrayList<>();

        @Override
        public void onEvent(ItemEvent<String> event) {
            events.add(event.type() + " " + event.value());
        }

        @Override
        public void onLost(long count) {
            events.add("LOST " + count);
        }
    }

    @Test
    void theListenersOfTheOtherStructuresSurviveARestartOfTheServer() throws Exception {
        String name = "restart-" + UUID.randomUUID();
        var api = HttpApi.local(near);
        int port = api.port();
        try (var client = Nuntius.connect(uri(api))) {
            var replica = new Recorder();
            var queued = new Items();
            var held = new Items();
            client.replicatedMap(name).addEntryListener(replica, true);
            client.queue(name, 4).addItemListener(queued, true);
            client.crdtSet(name).addItemListener(held, true);
            api.close();
            far.queue(name, 4).offer("nobody listens");
            Thread.sleep(500);
            api = HttpApi.start(near, port, false, false);
            await(() -> replica.lost.size() == 1 && queued.events.size() == 1 && held.events.size() == 1);
            far.replicatedMap(name).put("k", "v");
            far.queue(name, 4).poll();
            far.crdtSet(name).add("x");
            await(() -> replica.events.size() == 1 && queued.events.size() == 2 && held.events.size() == 2);
            assertEquals(List.of(-1L), replica.lost);
            assertEquals(new MapEvent<>(MapEvent.Type.ADDED, "k", null, "v"), replica.events.getFirst());
            assertEquals(List.of("LOST -1", "REMOVED nobody listens"), queued.events);
            assertEquals(List.of("LOST -1", "ADDED x"), held.events);
        } finally {
            api.close();
        }
    }

    @Test
    void theListenersOfTheOtherStructuresNeedTheRightToReadTheirName() throws Exception {
        String operatorToken = "operator-token-0123456789", readerToken = "reader-token-0123456789";
        var security = HttpSecurity.fromEnvironment(Map.of(
                "LEGIO_HTTP_TOKEN", operatorToken, "LEGIO_HTTP_CLIENTS", "reader:" + readerToken + ":read=docs"));
        try (var api = HttpApi.local(near, security, false);
                var http = HttpClient.newHttpClient()) {
            for (String kind : List.of("replicated", "queues", "sets")) {
                for (String token : new String[] {null, readerToken}) {
                    var request = HttpRequest.newBuilder(uri(api).resolve("/events/" + kind + "/secrets"));
                    if (token != null) request.header("Authorization", "Bearer " + token);
                    var refused = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
                    assertEquals(token == null ? 401 : 403, refused.statusCode(), kind);
                }
                var allowed = http.send(
                        HttpRequest.newBuilder(uri(api).resolve("/events/" + kind + "/docs"))
                                .header("Authorization", "Bearer " + readerToken)
                                .build(),
                        HttpResponse.BodyHandlers.ofInputStream());
                assertEquals(200, allowed.statusCode(), kind);
                allowed.body().close();
            }
        }
    }

    @Test
    void anInvalidStreamOfTheOtherStructuresIsRefused() throws Exception {
        try (var api = HttpApi.local(near);
                var http = HttpClient.newHttpClient()) {
            for (String invalid : List.of(
                    "replicated/m?key=k&where=*",
                    "replicated/m?key=",
                    "replicated/m?capacity=4",
                    "replicated/m?values=maybe",
                    "queues/q?key=k",
                    "queues/q?capacity=4",
                    "queues/q?values=maybe",
                    "sets/s?key=k",
                    "sets/__legio.reserved")) {
                var refused = http.send(
                        HttpRequest.newBuilder(uri(api).resolve("/events/" + invalid))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(400, refused.statusCode(), invalid);
            }
        }
    }
}
