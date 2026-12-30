package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapEvent;
import io.fginc.legio.api.MapListener;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.MapRegistration;
import io.fginc.legio.api.Services.Event;
import io.fginc.legio.api.Services.Kind;
import io.fginc.legio.api.TopicListener;
import io.fginc.legio.api.TopicMessage;
import io.fginc.legio.api.protocol.ServiceWire;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class EventStreamTest {
    @Test
    @Timeout(10)
    void onlyCompleteFramesAdvanceTheCursorAndRevokedAccessStopsReconnection() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var calls = new AtomicInteger();
        server.createContext("/events/topics/a+b", ex -> {
            try (ex) {
                int call = calls.incrementAndGet();
                var headers = ex.getRequestHeaders();
                String cursor = headers.getFirst("Last-Event-ID");
                if (!"Bearer read".equals(headers.getFirst("Authorization"))
                        || !"text/event-stream".equals(headers.getFirst("Accept"))
                        || !"format=fields&capacity=4".equals(ex.getRequestURI().getQuery())
                        || !switch (call) {
                            case 1 -> cursor == null;
                            case 2 -> "6".equals(cursor);
                            case 3 -> "7".equals(cursor);
                            default -> false;
                        }) {
                    ex.sendResponseHeaders(400, -1);
                    return;
                }
                if (call == 3) {
                    ex.sendResponseHeaders(403, -1);
                    return;
                }
                String data = call == 1
                        ? ": ready\n\nid: 6\ndata: +Ng.+TUVTU0FHRQ.~.~.+c2l4.+LTE.+MA\n\n: heartbeat\n\nid: 7\ndata: partial\n"
                        : "id: 7\r\ndata: +Nw.+TUVTU0FHRQ.~.~.+c2VwdA.+LTE.+MA\r\n\r\n";
                byte[] bytes = data.getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", "text/event-stream");
                ex.sendResponseHeaders(200, bytes.length);
                ex.getResponseBody().write(bytes);
            }
        });
        server.start();
        try (var client = Nuntius.connect(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()), "read")) {
            List<String> lines = new ArrayList<>();
            var denied = assertThrows(HttpStatusException.class, () -> {
                try (var feed = client.topic("a+b", 4).subscribe()) {
                    for (; ; ) {
                        var event = feed.poll();
                        if (event != null) lines.add(event.value());
                    }
                }
            });
            assertEquals(403, denied.statusCode());
            assertEquals(3, calls.get());
            assertEquals(List.of("six", "sept"), lines);
        } finally {
            server.stop(0);
        }
    }

    /** Connections: events and an end, too many requests, an event that closes nothing, then a refusal. */
    @Test
    @Timeout(20)
    void aListenerGoesOnAfterACutAndHearsOfARefusal() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var calls = new AtomicInteger();
        List<String> cursors = new CopyOnWriteArrayList<>();
        server.createContext("/events/entries/cities", ex -> {
            try (ex) {
                int call = calls.incrementAndGet();
                cursors.add(String.valueOf(ex.getRequestHeaders().getFirst("Last-Event-ID")));
                if (!"format=fields&values=false&where=this%20%3D%20%27a%27"
                        .equals(ex.getRequestURI().getRawQuery())) {
                    ex.sendResponseHeaders(400, -1);
                    return;
                }
                if (call == 2 || call == 4) {
                    ex.sendResponseHeaders(call == 2 ? 429 : 403, -1);
                    return;
                }
                var event = call == 1 ? new Event(0, Kind.ADDED, "FR", null, null, -1, 0) : Event.lost(0, -1, -1);
                byte[] bytes = ("id: 0\n: ready\n\nid: 0\ndata: " + ServiceWire.event(event) + "\n\n")
                        .getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", "text/event-stream");
                ex.sendResponseHeaders(200, bytes.length);
                ex.getResponseBody().write(bytes);
            }
        });
        server.start();
        try (var client = Nuntius.connect(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()))) {
            List<String> heard = new CopyOnWriteArrayList<>();
            var ended = new CompletableFuture<LegioException>();
            client.map("cities")
                    .addEntryListener(
                            new MapPredicate("this = 'a'"),
                            new MapListener<>() {
                                @Override
                                public void onEvent(MapEvent<String, String> event) {
                                    heard.add(event.type() + " " + event.key());
                                    throw new IllegalStateException("a listener's own failure");
                                }

                                @Override
                                public void onLost(int partition, long count) {
                                    heard.add("lost " + count);
                                }

                                @Override
                                public void onEnd(LegioException cause) {
                                    ended.complete(cause);
                                }
                            },
                            false);
            var cause = assertInstanceOf(HttpStatusException.class, ended.get().getCause());
            assertEquals(403, cause.statusCode());
            assertEquals(List.of("ADDED FR", "lost -1"), heard);
            assertEquals(List.of("null", "0", "0", "0"), cursors);
        } finally {
            server.stop(0);
        }
    }

    @Test
    @Timeout(20)
    void aListenerCanCloseItselfAndItsClientClosesTheOthers() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var stop = new CountDownLatch(1);
        server.setExecutor(Executors.newCachedThreadPool(task -> {
            var thread = new Thread(task);
            thread.setDaemon(true);
            return thread;
        }));
        server.createContext("/events/entries/cities", ex -> {
            try (ex) {
                ex.getResponseHeaders().set("Content-Type", "text/event-stream");
                ex.sendResponseHeaders(200, 0);
                String line = ServiceWire.event(new Event(0, Kind.ADDED, "FR", null, null, -1, 0));
                for (int i = 0; i < 3; i++)
                    ex.getResponseBody().write(("id: 0\ndata: " + line + "\n\n").getBytes(StandardCharsets.UTF_8));
                ex.getResponseBody().flush();
                stop.await();
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
        try {
            var client = Nuntius.connect(
                    URI.create("http://127.0.0.1:" + server.getAddress().getPort()));
            var map = client.map("cities");
            var calls = new AtomicInteger();
            var own = new CompletableFuture<MapRegistration>();
            var done = new CompletableFuture<Boolean>();
            own.complete(map.addEntryListener(
                    "FR",
                    event -> {
                        calls.incrementAndGet();
                        own.join().close();
                        done.complete(Thread.currentThread().isInterrupted());
                    },
                    false));
            assertEquals(false, done.get());
            var others = new AtomicInteger();
            map.addEntryListener("FR", event -> others.incrementAndGet(), false);
            while (others.get() < 3) Thread.sleep(5);
            assertEquals(1, calls.get(), "nothing comes after close");
            client.close();
            assertThrows(IllegalStateException.class, () -> map.addEntryListener("FR", event -> {}, false));
        } finally {
            stop.countDown();
            server.stop(0);
        }
    }

    /** Serves one script per connection: a status, or the frames of a stream that then breaks. */
    private static HttpServer scripted(List<String> cursors, Object... connections) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var calls = new AtomicInteger();
        server.createContext("/events/topics/news", ex -> {
            try (ex) {
                int call = calls.getAndIncrement();
                cursors.add(String.valueOf(ex.getRequestHeaders().getFirst("Last-Event-ID")));
                if (connections[Math.min(call, connections.length - 1)] instanceof String frames) {
                    byte[] bytes = frames.getBytes(StandardCharsets.UTF_8);
                    ex.getResponseHeaders().set("Content-Type", "text/event-stream");
                    ex.sendResponseHeaders(200, bytes.length);
                    ex.getResponseBody().write(bytes);
                } else ex.sendResponseHeaders((int) connections[Math.min(call, connections.length - 1)], -1);
            }
        });
        server.start();
        return server;
    }

    private static String frame(Event event) {
        return "id: " + event.cursor() + "\ndata: " + ServiceWire.event(event) + "\n\n";
    }

    private static Event message(long sequence, String text) {
        return new Event(sequence + 1, Kind.MESSAGE, null, null, text, -1, 0);
    }

    /** What a listener received, then why it ended. */
    private static final class Recorder implements TopicListener<String> {
        final BlockingQueue<String> calls = new LinkedBlockingQueue<>();

        @Override
        public void onMessage(TopicMessage<String> message) {
            calls.add(message.sequence() + ":" + message.value());
        }

        @Override
        public void onLost(long cursor, long count) {
            calls.add("lost " + cursor + ":" + count);
        }

        @Override
        public void onEnd(LegioException cause) {
            calls.add("end " + ((HttpStatusException) cause.getCause()).statusCode());
        }

        String next() throws InterruptedException {
            return calls.poll(10, TimeUnit.SECONDS);
        }
    }

    @Test
    @Timeout(30)
    void aListenerResumesAfterTheLastMessageAndLearnsThatItWasRefused() throws Exception {
        List<String> cursors = new CopyOnWriteArrayList<>();
        var server = scripted(
                cursors,
                "id: 4\n: ready\n\n", // broken before the first message
                "id: 4\n: ready\n\n" + frame(message(4, "four")) + "id: 9\ndata: +",
                503,
                429,
                "id: 5\n: ready\n\n" + frame(Event.lost(7, -1, 2)) + frame(message(7, "")),
                403);
        try (var client = Nuntius.connect(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()))) {
            var received = new Recorder();
            client.topic("news", 4).addMessageListener(received);
            assertEquals("4:four", received.next());
            assertEquals("lost 7:2", received.next());
            assertEquals("7:", received.next());
            assertEquals("end 403", received.next());
            // The first answer gives the position: what is overwritten before the first message is counted.
            assertEquals(List.of("null", "4", "5", "5", "5", "8"), cursors);
        } finally {
            server.stop(0);
        }
    }

    @Test
    @Timeout(30)
    void aListenerStartsAtItsCursorOrNotAtAll() throws Exception {
        List<String> cursors = new CopyOnWriteArrayList<>();
        // The limit of streams frees a place late: the registration waits for it.
        var server = scripted(cursors, 429, ": ready\n\n", 503, "" + frame(message(6, "six")), 401);
        try (var client = Nuntius.connect(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()))) {
            var received = new Recorder();
            client.topic("news", 4).addMessageListener(6, received);
            assertEquals("6:six", received.next());
            assertEquals("end 401", received.next());
            assertEquals(List.of("6", "6", "6", "6", "7"), cursors);
            var refused = assertThrows(
                    HttpStatusException.class, () -> client.topic("news", 4).addMessageListener(received));
            assertEquals(401, refused.statusCode());
            assertNull(received.calls.poll(), "a registration refused at once throws and calls nothing");
        } finally {
            server.stop(0);
        }
    }

    @Test
    @Timeout(30)
    void aCallbackInProgressIsNotInterruptedByClosing() throws Exception {
        var server = scripted(new CopyOnWriteArrayList<>(), frame(message(0, "a")) + frame(message(1, "b")));
        var client = Nuntius.connect(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()));
        try {
            var entered = new CountDownLatch(1);
            var closed = new CountDownLatch(1);
            var received = new LinkedBlockingQueue<String>();
            client.topic("news", 4).addMessageListener(message -> {
                entered.countDown();
                try {
                    closed.await();
                    received.add(message.value());
                } catch (InterruptedException e) {
                    received.add("interrupted");
                }
            });
            entered.await();
            client.close();
            closed.countDown();
            assertEquals("a", received.poll(10, TimeUnit.SECONDS));
            assertNull(received.poll(300, TimeUnit.MILLISECONDS));
            assertThrows(
                    IllegalStateException.class, () -> client.topic("news", 4).addMessageListener(message -> {}));
        } finally {
            client.close();
            server.stop(0);
        }
    }
}
