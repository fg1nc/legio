package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.stream.api.KeyedProcessFunction;
import io.fginc.legio.stream.api.MapChangeSource;
import io.fginc.legio.stream.api.StreamStats;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.TopicStreamSink;
import io.fginc.legio.stream.api.TopicStreamSource;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(90)
class StreamsApiTest {
    private static final HttpClient CLIENT = HttpClient.newHttpClient();

    @Test
    void exposesLocalCountersWithUnitsAndNoLagOnDiscontinuity() {
        String counters = StreamsApi.counters("x", 123L, new StreamStats(4, 123, 111, 12, 4567))
                .toString();
        assertTrue(
                counters.contains(
                        "\"subtasks\":4,\"elementsIn\":123,\"elementsOut\":111,\"lateElements\":12,\"backpressureMs\":4567"),
                counters);
        String discontinuity = StreamsApi.position(new MapChangeSource.Progress(Long.MAX_VALUE, 0, 0))
                .toString();
        assertTrue(discontinuity.contains("\"status\":\"discontinuity\""), discontinuity);
        assertTrue(discontinuity.contains("\"next\":\"9223372036854775807\""), discontinuity);
        assertTrue(discontinuity.contains("\"lagRecords\":null"), discontinuity);
    }

    @Test
    void readsRealRetentionBoundariesWithoutAcknowledgingOrCreatingASubscriber() throws Exception {
        int port = TestPorts.free(1)[0];
        var config = LegioConfig.builder()
                .clusterName(UUID.randomUUID().toString())
                .port(port)
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .seeds("127.0.0.1:" + port)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .partitionCount(7)
                .service(Streams.SERVICE)
                .build();
        try (var node = LegioNode.start(config);
                var api = HttpApi.start(node, 0, false, true)) {
            await(() -> node.isReady()
                    && !node.serviceDirectory().targets(Streams.SERVICE).isEmpty());
            String base = "http://127.0.0.1:" + api.port() + StreamsApi.PATH;
            var local = send(base, null);
            assertEquals(200, local.statusCode(), local.body());
            assertTrue(local.body().contains(node.localMember().uuid()), local.body());
            assertTrue(local.body().contains("\"backpressureMs\":0"), local.body());
            assertEquals(404, send(base + "/wrong", null).statusCode());
            assertEquals(405, send(base, "body").statusCode());
            String url = base + "/cursor";
            assertEquals(405, send(url, null).statusCode());
            assertEquals(400, send(url + "?map=orders", "").statusCode());
            assertEquals(413, send(url, "x".repeat(4097)).statusCode());
            assertEquals(400, send(url, "orders\nslow\n3\n7").statusCode());
            assertEquals(400, send(url, "orders\nslow\n1\n0").statusCode());
            assertEquals(400, send(url, "orders\n\n3\n0").statusCode());

            node.<Integer>memberTopic("in", 16).publish(7);
            var job = Streams.on(node)
                    .from(TopicStreamSource.<Integer>of("in", 16), WatermarkStrategy.none())
                    .keyBy(value -> value)
                    .process((Integer key, Integer value, KeyedProcessFunction.Context<Integer, Integer> ctx) ->
                            ctx.emit(value))
                    .to(TopicStreamSink.<Integer>of("out", 16))
                    .start("live", 1);
            try {
                await(() -> Streams.on(node).localStats().elementsIn() > 0 || job.error() != null);
                assertTrue(Streams.on(node).localStats().elementsIn() > 0, job::error);
                String live = send(base, null).body();
                assertFalse(live.contains("\"elementsIn\":0"), live);
                assertFalse(live.contains("\"subtasks\":0"), live);
            } finally {
                job.cancel();
            }

            var source = new MapChangeSource<Integer, Integer>("orders", 3);
            var data = node.<Integer, Integer>memberMap("orders");
            int p = data.partitionOf(1);
            String request = "orders\nslow\n3\n" + p;
            var missing = send(url, request);
            assertEquals(503, missing.statusCode());
            assertFalse(missing.body().contains("orders"));
            try (var capture = source.capture(node)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                assertEquals(503, send(url, "orders\nslow\n4\n" + p).statusCode());
                var snapshot = send(url, request);
                assertEquals(200, snapshot.statusCode(), snapshot.body());
                assertEquals(
                        "no-store",
                        snapshot.headers().firstValue("Cache-Control").orElseThrow());
                assertFalse(snapshot.body().contains("slow"));
                assertTrue(snapshot.body().contains("\"lagRecords\":\"2\""), snapshot.body());
                assertFalse(source.forget(node, "slow", p));
                assertEquals(2, source.consume(node, "slow", p, 2, e -> {}));
                assertTrue(send(url, request).body().contains("\"lagRecords\":\"0\""));
                for (int i = 0; i < 10; i++) data.put(1, i);
                await(() -> source.progress(node, "slow", p).end() >= 12);
                String expired = send(url, request).body();
                assertTrue(expired.contains("\"status\":\"expired\""), expired);
                assertTrue(expired.contains("\"lagRecords\":null"), expired);
                assertEquals(2, source.progress(node, "slow", p).next());
            }
        }
    }

    private static HttpResponse<String> send(String url, String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(url));
        if (body != null) request.POST(HttpRequest.BodyPublishers.ofString(body));
        return CLIENT.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!done.getAsBoolean()) {
            assertTrue(System.nanoTime() < until, "Condition timed out");
            Thread.sleep(25);
        }
    }
}
