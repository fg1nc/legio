package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Compute;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.Schedule;
import io.fginc.legio.api.StaleReplicaException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.UnsupportedCapabilityException;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;

@Timeout(15)
class ServerPoolTest {
    static final class Node implements AutoCloseable {
        final HttpServer server;
        final URI uri;
        final List<String> calls = new CopyOnWriteArrayList<>();
        volatile int ready = 200;
        volatile String protocol = "nuntius/1";
        volatile String capabilities;
        volatile int status = 200;
        volatile boolean probeHadCredentials;

        Node(String name) throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
            server.createContext("/health/ready", ex -> {
                try (ex) {
                    if (ex.getRequestHeaders().containsKey("Authorization")) probeHadCredentials = true;
                    if (protocol != null) ex.getResponseHeaders().set("X-Legio-Protocol", protocol);
                    if (capabilities != null) ex.getResponseHeaders().set("X-Legio-Capabilities", capabilities);
                    ex.sendResponseHeaders(ready, -1);
                }
            });
            server.createContext("/", ex -> {
                try (ex) {
                    ex.getRequestBody().readAllBytes();
                    String path = ex.getRequestURI().getPath();
                    calls.add(path);
                    if (status == 0) return;
                    String result = path.endsWith("/cp/open")
                            ? ServiceWire.fields(java.util.UUID.randomUUID().toString())
                            : name;
                    byte[] data = result.getBytes(StandardCharsets.UTF_8);
                    ex.sendResponseHeaders(status, data.length);
                    ex.getResponseBody().write(data);
                }
            });
            server.start();
        }

        public void close() {
            server.stop(0);
        }
    }

    @Test
    void switchesBeforeSendingAndKeepsTheSessionWithItsOwner() throws Exception {
        try (var a = new Node("a");
                var b = new Node("b");
                var client = Nuntius.connect(List.of(a.uri, b.uri), "secret")) {
            var map = client.map("cities");
            assertEquals("a", map.get("FR"));
            try (var session = client.openSession(Duration.ofSeconds(30))) {
                a.ready = 503;
                assertEquals("b", map.get("FR"));
                a.ready = 200;
                assertEquals("b", map.get("FR"));
                session.renew();
            }
            assertEquals(
                    List.of(
                            "/v1/maps/cities/entries/FR",
                            "/portable/cp/open",
                            "/portable/cp/renew",
                            "/portable/cp/close"),
                    a.calls);
            b.ready = 503;
            assertEquals("a", map.get("FR"));
            assertFalse(a.probeHadCredentials || b.probeHadCredentials);
        }
    }

    @Test
    void skipsOnlyUnavailableOrIncompatibleOriginsAndRecovers() throws Exception {
        try (var a = new Node("a");
                var b = new Node("b");
                var client = Nuntius.connect(List.of(a.uri, b.uri), null)) {
            var map = client.map("cities");
            a.ready = 403;
            assertInstanceOf(
                    HttpStatusException.class,
                    assertThrows(LegioException.class, () -> map.get("FR")).getCause());
            a.ready = 200;
            a.protocol = null;
            b.protocol = "nuntius/2";
            var error = assertThrows(LegioException.class, () -> map.put("FR", "Paris"));
            assertTrue(error.getMessage().contains("Incompatible"));
            assertTrue(a.calls.isEmpty() && b.calls.isEmpty());
            b.protocol = "nuntius/1";
            assertEquals("b", map.get("FR"));
            b.ready = 503;
            a.ready = 503;
            assertThrows(LegioException.class, () -> map.get("FR"));
            b.ready = 200;
            assertEquals("b", map.get("FR"));
        }
    }

    @Test
    void aLostWriteOrBusinessFailureNeverGoesToTheBackup() throws Exception {
        try (var a = new Node("a");
                var b = new Node("b");
                var client = Nuntius.connect(List.of(a.uri, b.uri), null)) {
            var map = client.map("cities");
            a.status = 0;
            assertThrows(UnknownOutcomeException.class, () -> map.put("FR", "Paris"));
            a.status = 503;
            assertThrows(LegioException.class, () -> map.get("FR"));
            assertEquals(2, a.calls.size());
            assertTrue(b.calls.isEmpty());
        }
    }

    @Test
    void checksAllOriginsBeforeSendingAnything() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> Nuntius.connect(List.of(), null));
        try (var live = new Node("live")) {
            for (String invalid :
                    List.of("http://u:p@host", "http://host/maps", "https://host", "file:///tmp", "http://host?key")) {
                assertThrows(
                        IllegalArgumentException.class,
                        () -> Nuntius.connect(List.of(live.uri, URI.create(invalid)), null));
            }
            URI dead;
            try (var stopped = new Node("stopped")) {
                dead = stopped.uri;
            }
            try (var client = Nuntius.connect(List.of(dead, live.uri), null)) {
                assertEquals("live", client.map("cities").get("FR"));
            }
        }
    }

    @Test
    void anOptionalOperationGoesToAServerThatOffersIt() throws Exception {
        try (var older = new Node("true");
                var newer = new Node("true");
                var client = Nuntius.connect(List.of(older.uri, newer.uri), null)) {
            var map = client.map("cities");
            newer.capabilities = "from-the-future/3, " + Capabilities.MAP_PUT_IF_ABSENT_TTL;
            assertTrue(map.putIfAbsent("FR", "Paris", Duration.ofMinutes(1)));
            assertTrue(older.calls.isEmpty());
            assertEquals(List.of("/map-ops/cities/putIfAbsentTtl/FR"), newer.calls);
            newer.ready = 503;
            // The older server still serves the base protocol.
            assertTrue(map.putIfAbsent("FR", "Paris"));
            var refused = assertThrows(
                    UnsupportedCapabilityException.class, () -> map.putIfAbsent("FR", "Paris", Duration.ofMinutes(1)));
            assertEquals(Capabilities.MAP_PUT_IF_ABSENT_TTL, refused.capability());
            assertEquals(List.of("/map-ops/cities/putIfAbsent/FR"), older.calls);
        }
    }

    @Test
    void aSingleOlderServerRefusesAnOptionalOperation() throws Exception {
        try (var older = new Node("Unsupported map operation");
                var client = Nuntius.connect(older.uri)) {
            assertEquals(Set.of(), client.capabilities());
            older.status = 405;
            assertThrows(
                    UnsupportedCapabilityException.class,
                    () -> client.map("cities").putIfAbsent("FR", "Paris", Duration.ofMinutes(1)));
            older.status = 503;
            // Refused for another reason: the outcome is unknown, not the operation.
            assertThrows(
                    UnknownOutcomeException.class,
                    () -> client.map("cities").putIfAbsent("FR", "Paris", Duration.ofMinutes(1)));
        }
    }

    @Test
    void eachOptionalServiceGoesToAServerThatOffersIt() throws Exception {
        try (var older = new Node("true");
                var newer = new Node("true");
                var client = Nuntius.connect(List.of(older.uri, newer.uri), null)) {
            newer.capabilities = String.join(",", Capabilities.CURRENT);
            var queue = client.queue("jobs", 2);
            var set = client.crdtSet("tags");
            var topic = client.topic("news", 2);
            assertTrue(queue.offer("a", Duration.ofSeconds(1)));
            assertTrue(set.contains("a"));
            assertTrue(older.calls.isEmpty());
            assertEquals(List.of("/structures/queue/jobs/offerWait", "/structures/set/tags/contains"), newer.calls);
            newer.ready = 503;
            // The older server still serves the base protocol, and never receives the rest.
            assertTrue(queue.offer("a"));
            var refused = List.of(
                    assertThrows(UnsupportedCapabilityException.class, () -> queue.offer("a", Duration.ZERO)),
                    assertThrows(UnsupportedCapabilityException.class, () -> set.contains("a")),
                    assertThrows(UnsupportedCapabilityException.class, set::size),
                    assertThrows(UnsupportedCapabilityException.class, () -> topic.publishAll(List.of("a"))),
                    assertInstanceOf(
                            UnsupportedCapabilityException.class,
                            assertThrows(
                                            ExecutionException.class,
                                            () -> topic.publishAllAsync(List.of("a"))
                                                    .get(30, TimeUnit.SECONDS))
                                    .getCause()));
            assertEquals(
                    List.of(
                            Capabilities.QUEUE_OFFER_WAIT,
                            Capabilities.SET_CONTAINS,
                            Capabilities.SET_SIZE,
                            Capabilities.TOPIC_PUBLISH_ALL,
                            Capabilities.TOPIC_PUBLISH_ALL),
                    refused.stream()
                            .map(UnsupportedCapabilityException::capability)
                            .toList());
            assertEquals(List.of("/structures/queue/jobs/offer"), older.calls);
        }
    }

    @Test
    void aSingleOlderServerRefusesAnOptionalService() throws Exception {
        try (var older = new Node("Unsupported structure operation");
                var client = Nuntius.connect(older.uri)) {
            var queue = client.queue("jobs", 2);
            var set = client.crdtSet("tags");
            for (int status : new int[] {404, 405}) {
                older.status = status;
                assertThrows(UnsupportedCapabilityException.class, () -> queue.offer("a", Duration.ZERO));
                assertThrows(UnsupportedCapabilityException.class, () -> set.contains("a"));
                assertThrows(UnsupportedCapabilityException.class, set::size);
                assertThrows(
                        UnsupportedCapabilityException.class,
                        () -> client.topic("news", 2).publishAll(List.of("a")));
                // Part of the base protocol: the refusal keeps its status.
                assertThrows(HttpStatusException.class, () -> queue.offer("a"));
            }
            older.status = 503;
            assertThrows(HttpStatusException.class, () -> queue.offer("a", Duration.ZERO));
        }
    }

    @Test
    void aCounterSessionMovesOnlyToAServerThatHasSeenAsMuch() throws Exception {
        String seen = ServiceWire.fields(7, "seen");
        try (var a = new Node(seen);
                var b = new Node(seen);
                var client = Nuntius.connect(List.of(a.uri, b.uri), "secret")) {
            a.capabilities = b.capabilities = Capabilities.COUNTER_SESSION;
            String get = "/structures/counter/sales/sessionGet";
            String add = "/structures/counter/sales/sessionAdd";
            var session = client.counter("sales").session();
            assertEquals(7, session.get());
            a.status = 412;
            assertEquals(6, session.getAndIncrement());
            assertEquals(List.of(get, add), a.calls);
            assertEquals(List.of(add), b.calls);
            b.status = 412;
            var late = assertThrows(StaleReplicaException.class, session::get);
            assertInstanceOf(HttpStatusException.class, late.getCause());
            assertEquals(List.of(get, add, get), a.calls);
            assertEquals(List.of(add, get), b.calls);
            // A server that is not ready, or older, is no help either.
            a.ready = 503;
            assertThrows(StaleReplicaException.class, session::get);
            a.ready = 200;
            a.capabilities = null;
            assertThrows(StaleReplicaException.class, session::get);
            assertEquals(3, a.calls.size());
            b.status = 200;
            session.restart();
            assertEquals(7, session.get());
        }
    }

    @Test
    void anAdditionWhoseAnswerIsLostIsNeverSentAgain() throws Exception {
        try (var a = new Node(ServiceWire.fields(7, "seen"));
                var b = new Node(ServiceWire.fields(7, "seen"));
                var client = Nuntius.connect(List.of(a.uri, b.uri), null)) {
            a.capabilities = b.capabilities = Capabilities.COUNTER_SESSION;
            var counter = client.counter("sales");
            var session = counter.session();
            a.status = 0;
            assertThrows(IOException.class, session::incrementAndGet);
            assertThrows(IOException.class, () -> counter.getAndAdd(2));
            a.status = 503;
            assertThrows(HttpStatusException.class, () -> session.getAndAdd(2));
            assertEquals(3, a.calls.size());
            assertTrue(b.calls.isEmpty());
        }
        try (var garbled = new Node("7");
                var client = Nuntius.connect(garbled.uri)) {
            assertThrows(
                    IOException.class, () -> client.counter("sales").session().incrementAndGet());
            assertEquals(1, garbled.calls.size());
        }
    }

    @Test
    void anOlderServerHasNoCounterSessions() throws Exception {
        try (var older = new Node("5");
                var alone = Nuntius.connect(older.uri);
                var pool = Nuntius.connect(List.of(older.uri), null)) {
            // Derived from an operation of the base protocol.
            assertEquals(3, alone.counter("sales").getAndAdd(2));
            older.calls.clear();
            assertThrows(
                    UnsupportedCapabilityException.class,
                    () -> pool.counter("sales").session().get());
            assertTrue(older.calls.isEmpty());
            for (int status : new int[] {404, 405}) {
                older.status = status;
                var refused = assertThrows(
                        UnsupportedCapabilityException.class,
                        () -> alone.counter("sales").session().incrementAndGet());
                assertEquals(Capabilities.COUNTER_SESSION, refused.capability());
            }
        }
    }

    @Test
    void aListenerGoesToAServerThatOffersThem() throws Exception {
        try (var older = new Node("Unknown event stream");
                var newer = new Node("not a stream");
                var one = Nuntius.connect(older.uri);
                var pool = Nuntius.connect(List.of(older.uri, newer.uri), null)) {
            older.status = 404;
            var refused = assertThrows(
                    UnsupportedCapabilityException.class,
                    () -> one.map("cities").addEntryListener("FR", event -> {}, true));
            assertEquals(Capabilities.MAP_ENTRY_LISTENER, refused.capability());
            older.calls.clear();
            newer.capabilities = Capabilities.MAP_ENTRY_LISTENER;
            assertThrows(LegioException.class, () -> pool.map("cities").addEntryListener("FR", event -> {}, true));
            assertTrue(older.calls.isEmpty());
            assertEquals(List.of("/events/entries/cities"), newer.calls);

            assertEquals(
                    Capabilities.REPLICATED_ENTRY_LISTENER,
                    assertThrows(
                                    UnsupportedCapabilityException.class,
                                    () -> one.replicatedMap("cities").addEntryListener(event -> {}, true))
                            .capability());
            assertEquals(
                    Capabilities.QUEUE_ITEM_LISTENER,
                    assertThrows(
                                    UnsupportedCapabilityException.class,
                                    () -> one.queue("cities", 4).addItemListener(event -> {}, true))
                            .capability());
            assertEquals(
                    Capabilities.SET_ITEM_LISTENER,
                    assertThrows(
                                    UnsupportedCapabilityException.class,
                                    () -> one.crdtSet("cities").addItemListener(event -> {}, true))
                            .capability());
            assertEquals(
                    List.of("/events/replicated/cities", "/events/queues/cities", "/events/sets/cities"), older.calls);
        }
    }

    @Test
    void aFollowerGoesToAServerThatOffersThem() throws Exception {
        var follower = new MapFollower<String, String>() {
            @Override
            public void onEntry(int partition, String key, String value) {}

            @Override
            public void onRemoved(int partition, String key) {}

            @Override
            public void onStale(int partition) {}

            @Override
            public void onLoaded(int partition, int remaining) {}
        };
        var all = new MapPredicate("*");
        try (var older = new Node("Unknown event stream");
                var newer = new Node("not a stream");
                var one = Nuntius.connect(older.uri);
                var pool = Nuntius.connect(List.of(older.uri, newer.uri), null)) {
            older.status = 404;
            var refused = assertThrows(
                    UnsupportedCapabilityException.class,
                    () -> one.map("cities").follow(all, follower));
            assertEquals(Capabilities.MAP_FOLLOW, refused.capability());
            older.calls.clear();
            newer.capabilities = Capabilities.MAP_FOLLOW;
            assertThrows(LegioException.class, () -> pool.map("cities").follow(all, follower));
            assertTrue(older.calls.isEmpty());
            assertEquals(List.of("/events/follow/cities"), newer.calls);
        }
    }

    @Test
    void theLimitsOfAnEntryAskForTheirOwnCapabilities() throws Exception {
        try (var older = new Node("true");
                var newer = new Node("true");
                var client = Nuntius.connect(List.of(older.uri, newer.uri), null)) {
            var map = client.map("cities");
            var minute = Duration.ofMinutes(1);
            newer.capabilities = Capabilities.MAP_SET_TTL + "," + Capabilities.MAP_MAX_IDLE;
            assertTrue(map.setTtl("FR", minute));
            assertTrue(map.putIfAbsent("FR", "Paris", minute, minute));
            assertEquals("true", map.put("FR", "Paris", minute, minute));
            assertEquals(
                    List.of(
                            "/map-ops/cities/setTtl/FR",
                            "/map-ops/cities/putIfAbsentMaxIdle/FR",
                            "/map-ops/cities/putMaxIdle/FR"),
                    newer.calls);
            newer.ready = 503;
            assertEquals(
                    Capabilities.MAP_SET_TTL,
                    assertThrows(UnsupportedCapabilityException.class, () -> map.setTtl("FR", minute))
                            .capability());
            assertEquals(
                    Capabilities.MAP_MAX_IDLE,
                    assertThrows(UnsupportedCapabilityException.class, () -> map.put("FR", "Paris", minute, minute))
                            .capability());
            assertTrue(older.calls.isEmpty());
        }
    }

    @Test
    void aMultiMapOnlyTalksToAServerThatOffersIt() throws Exception {
        try (var older = new Node("true");
                var newer = new Node("true");
                var client = Nuntius.connect(List.of(older.uri, newer.uri), null);
                var single = Nuntius.connect(older.uri)) {
            newer.capabilities = Capabilities.MULTIMAP;
            var orders = client.multiMap("orders");
            assertTrue(orders.add("a/b", "x"));
            assertTrue(orders.remove("a/b", "x"));
            assertEquals(
                    List.of("/structures/multimap/orders/add/a/b", "/structures/multimap/orders/remove/a/b"),
                    newer.calls);
            newer.ready = 503;
            assertThrows(UnsupportedCapabilityException.class, () -> orders.add("k", "x"));
            assertTrue(older.calls.isEmpty());
            for (int status : new int[] {404, 405}) {
                older.status = status;
                var alone = single.multiMap("orders");
                assertEquals(
                        Capabilities.MULTIMAP,
                        assertThrows(UnsupportedCapabilityException.class, () -> alone.add("k", "x"))
                                .capability());
                assertThrows(UnsupportedCapabilityException.class, () -> alone.values("k"));
                assertThrows(UnsupportedCapabilityException.class, () -> alone.count("k"));
                assertThrows(UnsupportedCapabilityException.class, () -> alone.removeAll("k"));
            }
            older.status = 503;
            assertThrows(
                    UnknownOutcomeException.class,
                    () -> single.multiMap("orders").add("k", "x"));
        }
    }

    @Test
    void operationsOnMatchingEntriesAskForTheirOwnCapabilities() throws Exception {
        try (var older = new Node("7");
                var newer = new Node("7");
                var client = Nuntius.connect(List.of(older.uri, newer.uri), null);
                var single = Nuntius.connect(older.uri)) {
            var closed = new MapPredicate("this = 'closed'");
            var remove = new Compute.Processor(Compute.Mutation.REMOVE, null);
            var map = client.map("cities");
            newer.capabilities = Capabilities.MAP_REMOVE_ALL_PREDICATE;
            assertEquals(7, map.removeAll(closed));
            assertEquals(
                    Capabilities.MAP_EXECUTE_ON_ENTRIES,
                    assertThrows(UnsupportedCapabilityException.class, () -> map.executeOnEntries(remove, closed))
                            .capability());
            newer.capabilities = Capabilities.MAP_EXECUTE_ON_ENTRIES;
            assertEquals(7, map.executeOnEntries(remove, closed));
            assertEquals(List.of("/map-ops/cities/removeAllWhere", "/map-ops/cities/executeOnEntries"), newer.calls);
            assertTrue(older.calls.isEmpty());

            older.status = 405;
            assertThrows(
                    UnsupportedCapabilityException.class,
                    () -> single.map("cities").removeAll(closed));
            older.status = 400;
            // An older server refuses the consistency header first.
            assertThrows(
                    UnsupportedCapabilityException.class,
                    () -> single.map("cities", Consistency.QUORUM).removeAll(closed));
            older.capabilities = Capabilities.MAP_REMOVE_ALL_PREDICATE;
            assertThrows(
                    IllegalArgumentException.class, () -> single.map("cities").removeAll(closed));
            older.status = 503;
            older.calls.clear();
            assertThrows(
                    UnknownOutcomeException.class, () -> single.map("cities").removeAll(closed));
            assertEquals(1, older.calls.size(), "never sent again");
        }
    }

    @Test
    void anOlderServerRefusesToChangeThePermitsOfASession() throws Exception {
        try (var older = new Node("Unknown operation");
                var newer = new Node("true");
                var client = Nuntius.connect(List.of(older.uri, newer.uri), "secret");
                var session = client.openSession(Duration.ofSeconds(30))) {
            newer.capabilities = String.join(",", Capabilities.CURRENT);
            for (int status : new int[] {404, 405}) {
                older.status = status;
                var refused = List.of(
                        assertThrows(UnsupportedCapabilityException.class, () -> session.drainPermits("seats")),
                        assertThrows(UnsupportedCapabilityException.class, () -> session.increasePermits("seats", 1)),
                        assertThrows(UnsupportedCapabilityException.class, () -> session.reducePermits("seats", 1)));
                for (var failure : refused) assertEquals(Capabilities.CP_SEMAPHORE_PERMITS, failure.capability());
                // Part of the base protocol: the refusal keeps its status.
                assertThrows(HttpStatusException.class, () -> session.release("seats"));
            }
            // A session stays with the server that opened it.
            assertTrue(newer.calls.isEmpty());
            assertEquals(
                    List.of(
                            "/portable/cp/open",
                            "/portable/cp-semaphore/drain",
                            "/portable/cp-semaphore/increase",
                            "/portable/cp-semaphore/reduce",
                            "/portable/cp/release"),
                    older.calls.subList(0, 5));
            int sent = older.calls.size();
            assertThrows(IllegalArgumentException.class, () -> session.increasePermits("seats", -1));
            assertThrows(IllegalArgumentException.class, () -> session.reducePermits("seats", -1));
            assertEquals(sent, older.calls.size());
            older.status = 409;
            assertThrows(HttpStatusException.class, () -> session.reducePermits("seats", 1));
            older.status = 200;
        }
    }

    @Test
    void aReferenceIsUsedOnlyOnAServerThatOffersIt() throws Exception {
        try (var older = new Node("");
                var newer = new Node("");
                var client = Nuntius.connect(List.of(older.uri, newer.uri), null);
                var single = Nuntius.connect(older.uri)) {
            newer.capabilities = Capabilities.ATOMIC_REFERENCE;
            client.atomicReference("r").set("x");
            assertEquals(List.of("/portable/reference/set"), newer.calls);
            newer.ready = 503;
            var reference = client.atomicReference("r");
            for (Executable call : List.<Executable>of(
                    reference::get,
                    () -> reference.set("x"),
                    () -> reference.getAndSet("x"),
                    () -> reference.compareAndSet(null, "x"))) {
                var refused = assertThrows(UnsupportedCapabilityException.class, call);
                assertEquals(Capabilities.ATOMIC_REFERENCE, refused.capability());
            }
            assertTrue(older.calls.isEmpty(), "never sent");
            // Alone, the older server is asked, and does not know the route.
            older.status = 404;
            assertThrows(
                    UnsupportedCapabilityException.class,
                    () -> single.atomicReference("r").set("x"));
        }
    }

    @Test
    void aChangeOfAReferenceIsUncertainUnlessTheServerSaysOtherwise() throws Exception {
        String certain = "{\"error\":\"nothing_changed\"}";
        try (var a = new Node(certain);
                var b = new Node("");
                var client = Nuntius.connect(List.of(a.uri, b.uri), null)) {
            a.capabilities = b.capabilities = Capabilities.ATOMIC_REFERENCE;
            var reference = client.atomicReference("r");
            a.status = 503;
            var refused = assertThrows(LegioException.class, () -> reference.set("x"));
            assertFalse(refused instanceof UnknownOutcomeException, refused.toString());
            for (int status : new int[] {0, 500, 502, 504, 200}) {
                a.status = status; // 200: an answer this client cannot read
                assertThrows(UnknownOutcomeException.class, () -> reference.set("x"), "status " + status);
                assertThrows(UnknownOutcomeException.class, () -> reference.getAndSet("x"), "status " + status);
                assertThrows(
                        UnknownOutcomeException.class, () -> reference.compareAndSet("x", "y"), "status " + status);
                var read = assertThrows(LegioException.class, reference::get, "status " + status);
                assertFalse(read instanceof UnknownOutcomeException, read.toString());
            }
            assertEquals(21, a.calls.size(), "each operation sent once");
            assertTrue(b.calls.isEmpty(), "and to one server");
        }
    }

    @Test
    void anInterruptedChangeOfAReferenceIsUncertainAndKeepsTheInterruption() throws Exception {
        try (var a = new Node("");
                var client = Nuntius.connect(a.uri)) {
            var reference = client.atomicReference("r");
            Thread.currentThread().interrupt();
            assertThrows(UnknownOutcomeException.class, () -> reference.set("x"));
            assertTrue(Thread.interrupted());
            Thread.currentThread().interrupt();
            assertFalse(assertThrows(LegioException.class, reference::get) instanceof UnknownOutcomeException);
            assertTrue(Thread.interrupted());
        }
    }

    @Test
    void aLatchIsUsedOnlyOnAServerThatOffersIt() throws Exception {
        try (var older = new Node("");
                var newer = new Node("");
                var client = Nuntius.connect(List.of(older.uri, newer.uri), null);
                var single = Nuntius.connect(older.uri)) {
            newer.capabilities = Capabilities.COUNT_DOWN_LATCH;
            client.countDownLatch("l").countDown();
            assertEquals(List.of("/portable/latch/count-down"), newer.calls);
            newer.ready = 503;
            var latch = client.countDownLatch("l");
            for (Executable call : List.<Executable>of(
                    () -> latch.trySetCount(1), latch::countDown, latch::getCount, () -> latch.await(Duration.ZERO))) {
                var refused = assertThrows(UnsupportedCapabilityException.class, call);
                assertEquals(Capabilities.COUNT_DOWN_LATCH, refused.capability());
            }
            assertTrue(older.calls.isEmpty(), "never sent");
            // Alone, the older server is asked, and does not know the route.
            older.status = 404;
            var alone = single.countDownLatch("l");
            assertThrows(UnsupportedCapabilityException.class, alone::countDown);
            assertThrows(UnsupportedCapabilityException.class, () -> alone.await(Duration.ofMinutes(1)));
        }
    }

    @Test
    void aChangeOfALatchIsUncertainUnlessTheServerSaysOtherwise() throws Exception {
        String certain = "{\"error\":\"nothing_changed\"}";
        try (var a = new Node(certain);
                var b = new Node("");
                var client = Nuntius.connect(List.of(a.uri, b.uri), null)) {
            a.capabilities = b.capabilities = Capabilities.COUNT_DOWN_LATCH;
            var latch = client.countDownLatch("l");
            a.status = 503;
            var refused = assertThrows(LegioException.class, latch::countDown);
            assertFalse(refused instanceof UnknownOutcomeException, refused.toString());
            for (int status : new int[] {0, 500, 502, 504, 200}) {
                a.status = status; // 200: an answer this client cannot read
                assertThrows(UnknownOutcomeException.class, latch::countDown, "status " + status);
                assertThrows(UnknownOutcomeException.class, () -> latch.trySetCount(2), "status " + status);
                for (Executable read : List.<Executable>of(latch::getCount, () -> latch.await(Duration.ofMinutes(1)))) {
                    var failure = assertThrows(LegioException.class, read, "status " + status);
                    assertFalse(failure instanceof UnknownOutcomeException, failure.toString());
                }
            }
            assertEquals(21, a.calls.size(), "each operation sent once");
            assertTrue(b.calls.isEmpty(), "and to one server");
        }
    }

    @Test
    void theLongestWaitEndsBeforeItsRequest() throws Exception {
        try (var a = new Node("");
                var client = Nuntius.connect(a.uri)) {
            var request = client.portableRequest("latch/await", "", 300_000, null);
            assertTrue(request.timeout().orElseThrow().compareTo(Duration.ofSeconds(330)) >= 0);
        }
    }

    @Test
    void anInterruptedWaitThrowsAndAnInterruptedCountDownIsUncertain() throws Exception {
        try (var a = new Node("");
                var client = Nuntius.connect(a.uri)) {
            var latch = client.countDownLatch("l");
            Thread.currentThread().interrupt();
            assertThrows(InterruptedException.class, () -> latch.await(Duration.ofMinutes(1)));
            assertFalse(Thread.interrupted(), "cleared, as for every InterruptedException");
            assertTrue(a.calls.isEmpty(), "nothing was sent");
            Thread.currentThread().interrupt();
            assertThrows(UnknownOutcomeException.class, latch::countDown);
            assertTrue(Thread.interrupted());
        }
    }

    @Test
    void aScheduleGoesToAServerThatOffersIt() throws Exception {
        var task = new Compute.Task("app", "example.Task");
        var after = Schedule.after(Duration.ofMinutes(1));
        try (var older = new Node("Not found");
                var newer = new Node(ServiceWire.fields(true));
                var client = Nuntius.connect(List.of(older.uri, newer.uri), null);
                var single = Nuntius.connect(older.uri)) {
            newer.capabilities = String.join(",", Capabilities.CURRENT);
            assertTrue(client.compute().schedule("later", after, task));
            assertTrue(older.calls.isEmpty());
            assertEquals(List.of("/portable/schedule/add"), newer.calls);
            newer.ready = 503;
            for (int status : new int[] {404, 405}) {
                older.status = status;
                for (Nuntius each : List.of(client, single)) {
                    var add = assertThrows(
                            UnsupportedCapabilityException.class,
                            () -> each.compute().schedule("later", after, task));
                    assertEquals(Capabilities.SCHEDULE, add.capability());
                    var runs = assertThrows(
                            UnsupportedCapabilityException.class,
                            () -> each.compute().runs("later"));
                    assertEquals(Capabilities.SCHEDULE_RUNS, runs.capability());
                }
            }
        }
    }

    @Test
    void aListOnlyTalksToAServerThatOffersIt() throws Exception {
        try (var older = new Node("7");
                var newer = new Node("7");
                var client = Nuntius.connect(List.of(older.uri, newer.uri), null);
                var single = Nuntius.connect(older.uri)) {
            newer.capabilities = Capabilities.LIST;
            assertEquals(7, client.list("a/b").add("x"));
            assertEquals(List.of("/structures/list/a/b/add"), newer.calls);
            newer.ready = 503;
            assertThrows(
                    UnsupportedCapabilityException.class,
                    () -> client.list("a/b").add("x"));
            assertTrue(older.calls.isEmpty());
            var alone = single.list("steps");
            for (int status : new int[] {404, 405}) {
                older.status = status;
                for (Executable call : List.<Executable>of(
                        () -> alone.add("x"),
                        () -> alone.add(0, "x"),
                        () -> alone.get(0),
                        () -> alone.set(0, "x"),
                        () -> alone.remove(0),
                        alone::size,
                        () -> alone.page(null, 1)))
                    assertEquals(
                            Capabilities.LIST,
                            assertThrows(UnsupportedCapabilityException.class, call)
                                    .capability());
            }
            older.status = 503;
            assertThrows(UnknownOutcomeException.class, () -> alone.remove(0));
            assertFalse(assertThrows(LegioException.class, () -> alone.get(0)) instanceof UnknownOutcomeException);
        }
        try (var strange = new Node("not a number");
                var client = Nuntius.connect(strange.uri)) {
            assertThrows(
                    UnknownOutcomeException.class, () -> client.list("steps").add("x"));
        }
    }

    @Test
    void aRingBufferOnlyTalksToAServerThatOffersIt() throws Exception {
        try (var older = new Node("7");
                var newer = new Node("7");
                var client = Nuntius.connect(List.of(older.uri, newer.uri), null);
                var single = Nuntius.connect(older.uri)) {
            newer.capabilities = Capabilities.RINGBUFFER;
            var readings = client.ringBuffer("a/b", 4);
            assertEquals(7, readings.add("x"));
            assertEquals(List.of("/structures/ringbuffer/a/b/add"), newer.calls);
            newer.ready = 503;
            assertThrows(UnsupportedCapabilityException.class, () -> readings.add("x"));
            assertTrue(older.calls.isEmpty());
            var alone = single.ringBuffer("readings", 4);
            for (int status : new int[] {404, 405}) {
                older.status = status;
                assertEquals(
                        Capabilities.RINGBUFFER,
                        assertThrows(UnsupportedCapabilityException.class, () -> alone.add("x"))
                                .capability());
                assertThrows(UnsupportedCapabilityException.class, () -> alone.read(0, 1));
                assertThrows(UnsupportedCapabilityException.class, () -> alone.readOne(0, Duration.ZERO));
                assertThrows(UnsupportedCapabilityException.class, alone::bounds);
            }
            older.status = 503;
            assertThrows(UnknownOutcomeException.class, () -> alone.add("x"));
            var unread = assertThrows(LegioException.class, () -> alone.read(0, 1));
            assertFalse(unread instanceof UnknownOutcomeException);
            older.status = 413;
            var refused = assertThrows(LegioException.class, () -> alone.add("x"));
            assertFalse(refused instanceof UnknownOutcomeException, "nothing was added");
        }
    }

    @Test
    void theOperationsOfTheStoreGoToAServerThatHasThem() throws Exception {
        try (var older = new Node("true");
                var newer = new Node("true");
                var client = Nuntius.connect(List.of(older.uri, newer.uri), null)) {
            var map = client.map("cities");
            newer.capabilities =
                    String.join(",", Capabilities.MAP_EVICT, Capabilities.MAP_PUT_TRANSIENT, Capabilities.MAP_FLUSH);
            assertTrue(map.evict("FR"));
            map.evictAll();
            map.putTransient("FR", "Paris");
            map.putTransient("FR", "Paris", Duration.ofMinutes(1));
            map.flush();
            assertEquals(
                    List.of(
                            "/map-ops/cities/evict/FR",
                            "/map-ops/cities/evictAll",
                            "/map-ops/cities/putTransient/FR",
                            "/map-ops/cities/putTransient/FR",
                            "/map-ops/cities/flush"),
                    newer.calls);
            assertEquals(
                    Capabilities.MAP_LOAD_KEYS,
                    assertThrows(UnsupportedCapabilityException.class, () -> map.loadAll(Set.of("FR"), true))
                            .capability());
            assertTrue(older.calls.isEmpty());
        }
    }

    @Test
    void anOlderServerRefusesTheNewWritesOfTheMapsOfASession() throws Exception {
        try (var older = new Node("Unknown operation");
                var newer = new Node("true");
                var client = Nuntius.connect(List.of(older.uri, newer.uri), "secret");
                var session = client.openSession(Duration.ofSeconds(30))) {
            newer.capabilities = String.join(",", Capabilities.CURRENT);
            var map = session.map("settings", Codec.TEXT, Codec.INTEGER);
            for (int status : new int[] {404, 405}) {
                older.status = status;
                var refused = List.of(
                        assertThrows(UnsupportedCapabilityException.class, () -> map.putIfAbsent("k", 1)),
                        assertThrows(UnsupportedCapabilityException.class, () -> map.set("k", 1)),
                        assertThrows(UnsupportedCapabilityException.class, () -> map.delete("k")));
                for (var failure : refused) assertEquals(Capabilities.CP_MAP_WRITES, failure.capability());
                // Part of the base protocol: the refusal keeps its status.
                assertThrows(HttpStatusException.class, () -> map.put("k", 1));
            }
            // A session stays with the server that opened it.
            assertTrue(newer.calls.isEmpty());
            assertEquals(
                    List.of(
                            "/portable/cp/open",
                            "/portable/cp-map/put-if-absent",
                            "/portable/cp-map/set",
                            "/portable/cp-map/delete",
                            "/portable/cp/map-put"),
                    older.calls.subList(0, 5));
            older.status = 200;
        }
    }

    @Test
    void capabilitiesAreReadWhileTheServerJoins() throws Exception {
        try (var node = new Node("a");
                var client = Nuntius.connect(node.uri, "secret")) {
            node.capabilities = Capabilities.MAP_PUT_IF_ABSENT_TTL + ",other/2";
            node.ready = 503;
            assertEquals(Set.of(Capabilities.MAP_PUT_IF_ABSENT_TTL, "other/2"), client.capabilities());
            assertFalse(node.probeHadCredentials);
            node.ready = 500;
            assertThrows(LegioException.class, client::capabilities);
        }
    }

    private static Throwable failure(CompletableFuture<Long> publication) {
        return assertThrows(ExecutionException.class, () -> publication.get(10, TimeUnit.SECONDS))
                .getCause();
    }

    @Test
    void aPublicationWithoutWaitingFailsAsTheOneThatWaitsAndIsNeverSentAgain() throws Exception {
        try (var node = new Node("7")) {
            var client = Nuntius.connect(node.uri);
            var topic = client.topic("news", 2);
            node.status = 0; // the request arrives, the answer does not
            assertThrows(IOException.class, () -> topic.publish("a"));
            assertInstanceOf(IOException.class, failure(topic.publishAsync("a")));
            node.status = 503;
            assertThrows(HttpStatusException.class, () -> topic.publish("a"));
            assertInstanceOf(HttpStatusException.class, failure(topic.publishAsync("a")));
            node.status = 200;
            assertEquals(7L, topic.publishAsync("a").get(10, TimeUnit.SECONDS));
            assertEquals(5, node.calls.size());
            client.close();
            assertInstanceOf(IllegalStateException.class, failure(topic.publishAsync("a")));
            assertEquals(5, node.calls.size());
        }
    }
}
