package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.reports.WebTheme;
import io.fginc.legio.reports.spi.Telemetry;
import io.fginc.legio.spi.MapTracer;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

class HttpTracingTest {
    private static final String TOKEN = "operator-token-0123456789";
    private static final String CALLER = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    /** Notes the caller of each operation that a request starts. */
    private static final class Recorder implements Telemetry {
        private final ThreadLocal<String> caller = new ThreadLocal<>();
        private final List<String> operations = new CopyOnWriteArrayList<>();
        private final List<String> requests = new CopyOnWriteArrayList<>();

        @Override
        public Optional<MapTracer> mapTracer() {
            return Optional.of(operation -> {
                if (caller.get() != null) operations.add(operation + " " + caller.get());
                return success -> {};
            });
        }

        @Override
        public Scope received(UnaryOperator<String> header) {
            String parent = String.valueOf(header.apply("traceparent"));
            requests.add(parent);
            caller.set(parent);
            return caller::remove;
        }

        @Override
        public void joined(LegioNode node) {}

        @Override
        public void close() {}
    }

    @Test
    void theOperationsOfAnAuthorizedRequestBelongToTheTraceOfItsCaller() throws Exception {
        var recorder = new Recorder();
        int port = TestPorts.one();
        try (var node = LegioNode.start(LegioConfig.builder()
                        .clusterName("http-tracing-" + port)
                        .bindAddress("127.0.0.1")
                        .port(port)
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .mapTracer(recorder.mapTracer().orElseThrow())
                        .build());
                var api = HttpApi.start(
                        node,
                        0,
                        false,
                        false,
                        HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", TOKEN)),
                        null,
                        HttpKeyLimit.fromEnvironment(Map.of()),
                        null,
                        WebTheme.DEFAULT,
                        recorder);
                var client = HttpClient.newHttpClient()) {
            assertEquals(401, put(client, api, "/maps/orders/1", "wrong-token-0123456789"));
            assertTrue(recorder.requests.isEmpty(), "a refused caller chooses nothing");
            assertEquals(201, put(client, api, "/maps/orders/1", TOKEN));
            assertEquals(201, put(client, api, "/v1/maps/orders/entries/2", TOKEN));
            assertEquals(List.of(CALLER, CALLER), recorder.requests);
            assertEquals(List.of("PutIfAbsent " + CALLER, "PutIfAbsent " + CALLER), recorder.operations);
        }
    }

    private static int put(HttpClient client, HttpApi api, String path, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path))
                .header("Authorization", "Bearer " + token)
                .header("traceparent", CALLER)
                .PUT(HttpRequest.BodyPublishers.ofString("value"))
                .build();
        return client.send(request, HttpResponse.BodyHandlers.ofString()).statusCode();
    }
}
