package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.CompletionException;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

class MapTrafficTest {
    @Test
    void countsMixedTrafficOnceAndTracksDeparturesAndNewGenerations() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = "traffic-" + System.nanoTime();
        var liteConfig = config(cluster, ports[1], ports[0])
                .nodeId("client")
                .liteMember(true)
                .build();
        try (var server = LegioNode.start(config(cluster, ports[0], ports[0]).build());
                var api = HttpApi.local(server);
                var http = HttpClient.newHttpClient()) {
            long generation;
            try (var lite = LegioNode.start(liteConfig)) {
                await(() -> server.members().size() == 2 && lite.members().size() == 2 && server.isReady());
                generation = server.memberGenerations().get("client");
                var map = lite.map("orders");
                assertNull(map.put("x", "test"));
                assertEquals("test", map.put("x", "update"));
                assertNull(map.get("missing"));
                server.memberMap("orders").put("other", 42);
                assertThrows(ClassCastException.class, () -> map.get("other"));
                assertEquals(200, send(http, api, "PUT", "maps/orders/x").statusCode());
                assertEquals(
                        200, send(http, api, "GET", "v1/maps/orders/entries/x").statusCode());
                assertEquals(409, send(http, api, "GET", "maps/orders/other").statusCode());
                assertEquals(404, send(http, api, "GET", "v1/unknown").statusCode());
                var reply = send(http, api, "GET", "api/observatory/traffic");
                assertEquals(200, reply.statusCode());
                String json = reply.body();
                assertFalse(json.contains("orders") || json.contains("update"), json);
                assertTrue(json.contains("\"covered\":2,\"cluster\":"), json);
                String totals = json.substring(json.lastIndexOf("\"cluster\":"));
                assertTrue(totals.contains("\"java\":{\"read\":{\"count\":2,\"errors\":1"), totals);
                assertTrue(totals.contains("\"http\":{\"read\":{\"count\":2,\"errors\":1"), totals);
                assertTrue(totals.contains("\"all\":{\"read\":{\"count\":4,\"errors\":2"), totals);
                assertTrue(totals.contains("\"write\":{\"count\":4,\"errors\":0"), totals);
                var readings = server.mapTraffic("client", generation).join();
                assertEquals(2, readings.javaWrites().samples());
                assertEquals(0, readings.httpReads().samples());
                assertEquals(1, readings.javaReads().errors());
            }
            await(() -> !server.memberGenerations().containsKey("client"));
            assertTrue(send(http, api, "GET", "api/observatory/traffic").body().contains("\"expected\":1"));
            try (var replacement = LegioNode.start(liteConfig)) {
                await(() ->
                        server.members().size() == 2 && replacement.members().size() == 2);
                assertNotEquals(generation, server.memberGenerations().get("client"));
                assertThrows(
                        CompletionException.class,
                        () -> server.mapTraffic("client", generation).join());
                var snapshot = server.mapTraffic(
                                "client", server.memberGenerations().get("client"))
                        .join();
                assertEquals(0, snapshot.javaReads().samples());
                assertTrue(Double.isNaN(snapshot.javaReads().percentileMs(99)));
                assertTrue(
                        send(http, api, "GET", "api/observatory/traffic").body().contains("\"covered\":2"));
                assertEquals(
                        405, send(http, api, "POST", "api/observatory/traffic").statusCode());
                assertEquals(
                        404,
                        send(http, api, "GET", "api/observatory/traffic/extra").statusCode());
                assertEquals(
                        400,
                        send(http, api, "GET", "api/observatory/traffic?url=x").statusCode());
            }
        }
    }

    private static HttpResponse<String> send(HttpClient client, HttpApi api, String method, String path)
            throws Exception {
        return client.send(
                HttpRequest.newBuilder(URI.create(api.url() + path))
                        .timeout(Duration.ofSeconds(10))
                        .method(
                                method,
                                method.equals("PUT")
                                        ? HttpRequest.BodyPublishers.ofString("via-http")
                                        : HttpRequest.BodyPublishers.noBody())
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static LegioConfig.Builder config(String cluster, int port, int seed) {
        return LegioConfig.builder()
                .clusterName(cluster)
                .multicast(false)
                .persistIdentity(false)
                .port(port)
                .portAutoIncrement(false)
                .seeds("127.0.0.1:" + seed)
                .partitionCount(17)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .banner(false);
    }

    private static void await(BooleanSupplier ready) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!ready.getAsBoolean()) {
            if (System.nanoTime() > end) fail("Membership did not converge");
            Thread.sleep(25);
        }
    }
}
