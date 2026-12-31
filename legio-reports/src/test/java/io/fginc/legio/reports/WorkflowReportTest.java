package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class WorkflowReportTest {
    private interface Calls {
        HttpResponse<String> send(String method, String path) throws Exception;
    }

    private interface Scenario {
        void run(Calls calls) throws Exception;
    }

    private static void with(Scenario scenario, Capability... services) throws Exception {
        var config = LegioConfig.builder()
                .clusterName(UUID.randomUUID().toString())
                .port(TestPorts.one())
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .persistIdentity(false)
                .multicast(false)
                .banner(false);
        for (var service : services) config.service(service);
        try (var node = LegioNode.start(config.build());
                var client = HttpClient.newHttpClient()) {
            var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext(WorkflowReport.PATH, new WorkflowReport(node));
            server.start();
            try {
                String base = "http://127.0.0.1:" + server.getAddress().getPort() + WorkflowReport.PATH;
                scenario.run((method, path) -> client.send(
                        HttpRequest.newBuilder(URI.create(base + path))
                                .method(method, HttpRequest.BodyPublishers.noBody())
                                .build(),
                        HttpResponse.BodyHandlers.ofString()));
            } finally {
                server.stop(0);
            }
        }
    }

    @Test
    void aMemberOfTheServiceWritesTheAnswer() throws Exception {
        with(
                calls -> {
                    var list = calls.send("GET", "");
                    assertEquals(200, list.statusCode());
                    assertEquals(FakeWorkflows.LIST, list.body());
                    assertEquals(
                            "no-store",
                            list.headers().firstValue("Cache-Control").orElseThrow());
                    assertEquals(
                            "{\"id\":\"close\"}", calls.send("GET", "?id=close").body());
                    assertEquals(404, calls.send("GET", "?id=unknown").statusCode());
                    assertEquals(FakeWorkflows.LIST, calls.send("GET", "").body());
                    var silent = calls.send("GET", "?id=silent");
                    assertEquals(503, silent.statusCode());
                    assertFalse(silent.body().contains("private"), silent.body());
                    for (String wrong : new String[] {"?id=", "?id=a%2Fb", "?name=close", "?id=close&x=1"}) {
                        assertEquals(400, calls.send("GET", wrong).statusCode(), wrong);
                    }
                    assertEquals(404, calls.send("GET", "/close").statusCode());
                    assertEquals(405, calls.send("DELETE", "?id=close").statusCode());
                },
                FakeWorkflows.SERVICE);
    }

    @Test
    void aClusterWithoutWorkflowsHasAnEmptyList() throws Exception {
        with(calls -> {
            assertEquals("{\"total\":0,\"workflows\":[]}", calls.send("GET", "").body());
            assertEquals(404, calls.send("GET", "?id=close").statusCode());
        });
    }
}
