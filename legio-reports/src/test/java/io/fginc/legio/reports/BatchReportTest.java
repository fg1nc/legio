package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.batch.Batch;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class BatchReportTest {
    @Test
    @Timeout(30)
    void countsFailedIndicesWithoutExposingMessagesOrValues() throws Exception {
        var config = LegioConfig.builder()
                .clusterName(UUID.randomUUID().toString())
                .service(ClusterExecutor.SERVICE)
                .port(TestPorts.one())
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .persistIdentity(false)
                .multicast(false)
                .banner(false)
                .build();
        try (var node = LegioNode.start(config);
                var client = HttpClient.newHttpClient()) {
            var batch = new Batch<>(0, 99, i -> {
                if (i == 2 || i == 98) throw new IllegalArgumentException("private-error");
                return "private-value";
            });
            String job;
            try (var cursor = batch.cursor(node, new Batch.Credits(2, 1000000, 100000), 20)) {
                job = cursor.jobId();
                while (!cursor.nextPage().isEmpty()) {
                    // Drain without retaining the results.
                }
                assertEquals(2, cursor.errors());
            }
            var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            try {
                server.createContext(ComputeReport.PATH, new ComputeReport(node));
                server.start();
                var url = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + ComputeReport.PATH);
                var response = client.send(HttpRequest.newBuilder(url).build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(200, response.statusCode());
                String body = response.body();
                assertTrue(body.contains("\"batches\":[{\"job\":\"" + job + "\""), body);
                assertTrue(body.contains("\"indices\":\"99\""), body);
                assertTrue(body.contains("\"errors\":\"2\""), body);
                assertTrue(body.contains("\"indicesPerSecond\":"), body);
                assertFalse(body.contains("\"indicesPerSecond\":null"));
                assertFalse(body.contains("private-"));

                server.createContext(DurableReport.PATH, new DurableReport(node));
                var durable = url.resolve(DurableReport.PATH);
                var none = client.send(HttpRequest.newBuilder(durable).build(), HttpResponse.BodyHandlers.ofString());
                assertEquals("{\"batches\":[]}", none.body(), "a batch in memory is not a durable one");
                var refused = client.send(
                        HttpRequest.newBuilder(durable).DELETE().build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(405, refused.statusCode());
            } finally {
                server.stop(0);
            }
        }
    }
}
