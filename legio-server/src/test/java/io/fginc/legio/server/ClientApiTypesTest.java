package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;

/**
 * The v1 protocol on values written from Java: a type the server knows but is not a string, and an
 * application type whose class the server does not have. Neither is a cluster failure (503).
 */
class ClientApiTypesTest {

    public record Price(String currency, long cents) {}

    @Test
    void mutationsNeverOverwriteOrDeleteAValueOfAnotherType() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = "v1types-" + System.nanoTime();
        LegioNode server = LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(ports[0])
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .build());
        LegioNode app = LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(ports[1])
                .seeds("127.0.0.1:" + ports[0])
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .registerType(Price.class, 1000)
                .build());
        try (HttpApi api = HttpApi.local(server);
                HttpClient http = HttpClient.newHttpClient()) {
            long deadline = System.nanoTime() + 20_000_000_000L;
            while ((server.members().size() < 2 || app.members().size() < 2) && System.nanoTime() < deadline) {
                Thread.sleep(100);
            }
            assertEquals(2, server.members().size());
            app.<String, Object>memberMap("types").put("k", new Price("EUR", 1299));
            app.<String, Object>memberMap("types").put("n", 42);
            URI base = URI.create("http://127.0.0.1:" + api.port());

            var number = http.send(
                    HttpRequest.newBuilder(base.resolve("/v1/maps/types/entries/n"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(409, number.statusCode(), number.body());
            var get = http.send(
                    HttpRequest.newBuilder(base.resolve("/v1/maps/types/entries/k"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(409, get.statusCode(), get.body());
            assertEquals("{\"error\":\"not_a_string\"}\n", get.body());
            var legacy = http.send(
                    HttpRequest.newBuilder(base.resolve("/maps/types/k")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(409, legacy.statusCode(), legacy.body());

            var delete = http.send(
                    HttpRequest.newBuilder(base.resolve("/v1/maps/types/entries/k"))
                            .DELETE()
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(409, delete.statusCode(), delete.body());
            assertTrue(app.<String, Object>memberMap("types").containsKey("k"));
            var put = http.send(
                    HttpRequest.newBuilder(base.resolve("/v1/maps/types/entries/k"))
                            .PUT(HttpRequest.BodyPublishers.ofString("lost"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(409, put.statusCode());
            assertEquals(new Price("EUR", 1299), app.memberMap("types").get("k"));
        } finally {
            app.shutdown();
            server.shutdown();
        }
    }
}
