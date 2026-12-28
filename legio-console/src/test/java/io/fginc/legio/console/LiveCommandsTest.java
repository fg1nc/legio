package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EventsLost;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.LocalEvents;
import io.fginc.legio.TestPorts;
import io.fginc.legio.cli.Cli;
import io.fginc.legio.cli.CommandSession;
import io.fginc.legio.cli.ExitCode;
import io.fginc.legio.operations.ServiceLines;
import io.fginc.legio.server.HttpApi;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class LiveCommandsTest {
    private LegioNode node;
    private HttpApi api;

    @BeforeEach
    void start() throws Exception {
        int port = TestPorts.one();
        node = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName("live-" + UUID.randomUUID())
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build());
        api = HttpApi.local(node, "reader:test-token-0123456789:read=prices,read=news");
    }

    @AfterEach
    void stop() {
        if (api != null) api.close();
        if (node != null) node.close();
    }

    private String url() {
        return "http://127.0.0.1:" + api.port();
    }

    private final LinkedBlockingQueue<String> lines = new LinkedBlockingQueue<>();

    private Thread startReader(boolean remote, boolean shell, String... words) {
        return Thread.startVirtualThread(() -> {
            if (remote) {
                var in = new ByteArrayInputStream((String.join(" ", words) + "\n").getBytes(StandardCharsets.UTF_8));
                var out = new PrintStream(OutputStream.nullOutputStream()) {
                    @Override
                    public void print(String s) {
                        lines.add(s.stripTrailing());
                    }
                };
                new Cli(Map.of("LEGIO_SERVER", url(), "LEGIO_TOKEN", "test-token-0123456789"), in, out, out)
                        .run(shell ? new String[] {"shell"} : words);
            } else {
                var session = new CommandSession(new EmbeddedClient(node), lines::add, lines::add);
                session.execute(List.of(words), shell ? null : InputStream.nullInputStream());
            }
        });
    }

    private void cancel(Thread reader) throws InterruptedException {
        reader.interrupt();
        assertTrue(reader.join(Duration.ofSeconds(5)), "interrupt must stop an idle reader");
        lines.clear();
    }

    @Test
    void bothLaunchersFollowOneKeyAndEscapeValues() throws Exception {
        var prices = node.<String, String>memberMap("prices");
        String key = "a+/é";
        for (boolean remote : List.of(false, true)) {
            Thread reader = startReader(remote, remote, "watch", "prices", key, "--json");
            try {
                // Establish readiness through the same stream before checking the next mutations.
                String first = null;
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
                while (first == null && System.nanoTime() < deadline) {
                    prices.put(key, "ready");
                    first = lines.poll(100, TimeUnit.MILLISECONDS);
                }
                assertTrue(first != null && first.contains("\"newValue\":\"ready\""), first);
                prices.put("other", "hidden");
                prices.put(key, "x\ny");
                prices.remove(key);
                String update;
                do {
                    update = lines.poll(3, TimeUnit.SECONDS);
                } while (update != null && update.contains("\"newValue\":\"ready\""));
                assertEquals(
                        "{\"type\":\"UPDATED\",\"key\":\"a+/é\",\"oldValue\":\"ready\",\"newValue\":\"x\\ny\"}",
                        update);
                assertEquals(
                        "{\"type\":\"REMOVED\",\"key\":\"a+/é\",\"oldValue\":\"x\\ny\",\"newValue\":null}",
                        lines.poll(3, TimeUnit.SECONDS));
            } finally {
                cancel(reader);
            }
        }
    }

    @Test
    void independentReadersSeeRetainedAndLiveMessages() throws Exception {
        var topic = node.<String>memberTopic("news", 2);
        for (boolean remote : List.of(true, false)) {
            long sequence = topic.publish("one");
            Thread reader = startReader(remote, !remote, "subscribe", "news", "--capacity=2");
            try {
                if (sequence > 0) assertEquals((sequence - 1) + " \"two\"", lines.poll(5, TimeUnit.SECONDS));
                assertEquals(sequence + " \"one\"", lines.poll(5, TimeUnit.SECONDS));
                topic.publish("two");
                assertEquals((sequence + 1) + " \"two\"", lines.poll(5, TimeUnit.SECONDS));
            } finally {
                cancel(reader);
            }
        }
    }

    @Test
    void aCursorBeyondTheEndSignalsAnUnknownGapAndRestartsAtTheOldest() throws Exception {
        var topic = node.<String>memberTopic("news", 2);
        topic.publish("again");
        try (var source = LocalEvents.subscribe(topic, 12)) {
            var gap = source.poll();
            assertEquals(0, gap.cursor());
            assertEquals("EventsLost partition=-1 count=-1", ServiceLines.event(gap, false));
            var message = source.poll();
            assertEquals(1, message.cursor());
            assertEquals("0 \"again\"", ServiceLines.event(message, false));
        }
    }

    @Test
    void mapListenerLossAndLocalOverflowAreVisible() throws Exception {
        try (var source = LocalEvents.watch(node.memberMap("prices"), null, false)) {
            source.onLost(new EventsLost("prices", 3, 5));
            assertEquals("EventsLost partition=3 count=5", ServiceLines.event(source.poll(), false));
            for (int i = 0; i < 257; i++) source.onLost(new EventsLost("prices", 3, 1));
            for (int i = 0; i < 256; i++)
                assertEquals("EventsLost partition=3 count=1", ServiceLines.event(source.poll(), false));
            assertEquals("EventsLost partition=-1 count=-1", ServiceLines.event(source.poll(), false));
        }
    }

    @Test
    void resumesSseAndReportsBothKindsOfGaps() throws Exception {
        var topic = node.<String>memberTopic("news", 2);
        for (var value : List.of("zero", "one", "two")) topic.publish(value);
        try (var client = HttpClient.newHttpClient()) {
            var request = HttpRequest.newBuilder(URI.create(url() + "/events/topics/news?capacity=2"))
                    .header("Authorization", "Bearer test-token-0123456789")
                    .header("Last-Event-ID", "0");
            var response = client.send(request.build(), HttpResponse.BodyHandlers.ofLines());
            try (var body = response.body()) {
                assertEquals(200, response.statusCode());
                var events =
                        body.filter(line -> line.startsWith("data:")).limit(3).toList();
                assertEquals(
                        List.of(
                                "data: {\"type\":\"EventsLost\",\"partition\":-1,\"count\":1}",
                                "data: {\"type\":\"MESSAGE\",\"sequence\":1,\"message\":\"one\"}",
                                "data: {\"type\":\"MESSAGE\",\"sequence\":2,\"message\":\"two\"}"),
                        events);
            }
            request.uri(URI.create(url() + "/events/maps/prices?format=text"));
            try (var body = client.send(request.build(), HttpResponse.BodyHandlers.ofLines())
                    .body()) {
                assertEquals(
                        "data: EventsLost partition=-1 count=-1",
                        body.filter(line -> line.startsWith("data:"))
                                .findFirst()
                                .orElseThrow());
            }
        }
    }

    @Test
    void deniesOtherNamesAndInvalidCursorsBeforeStartingTheStream() throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            for (String path : List.of("/events/maps/price", "/events/topics/other")) {
                var builder = HttpRequest.newBuilder(URI.create(url() + path));
                assertEquals(
                        401,
                        client.send(builder.build(), HttpResponse.BodyHandlers.discarding())
                                .statusCode());
                builder.header("Authorization", "Bearer test-token-0123456789");
                assertEquals(
                        403,
                        client.send(builder.build(), HttpResponse.BodyHandlers.discarding())
                                .statusCode());
            }
            var invalid = HttpRequest.newBuilder(URI.create(url() + "/events/maps/prices"))
                    .header("Authorization", "Bearer test-token-0123456789")
                    .header("Last-Event-ID", "-2")
                    .build();
            assertEquals(
                    400,
                    client.send(invalid, HttpResponse.BodyHandlers.discarding()).statusCode());
        }
        var silent = new PrintStream(OutputStream.nullOutputStream());
        var cli = new Cli(
                Map.of("LEGIO_SERVER", url(), "LEGIO_TOKEN", "test-token-0123456789"),
                InputStream.nullInputStream(),
                silent,
                silent);
        assertEquals(ExitCode.AUTH, cli.run("subscribe", "other"));
        assertEquals(ExitCode.USAGE, cli.run("watch", "prices", "--capacity", "2"));
        assertEquals(ExitCode.USAGE, cli.run("subscribe", "news", "--wait", "1"));
        assertEquals(ExitCode.USAGE, cli.run("watch", "__legio.data"));
    }
}
