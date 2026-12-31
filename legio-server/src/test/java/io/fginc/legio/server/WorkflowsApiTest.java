package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.operations.DurableForm;
import io.fginc.legio.operations.DurableForm.Option;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Who may send a workflow file, and what the server says of a wrong one. This member has no voters. */
@Timeout(60)
class WorkflowsApiTest {
    private static final String OPERATOR = "operator-0123456789abcdef";
    private static final String PLANNER = "planner-0123456789abcdef";
    private static final String READER = "reader-0123456789abcdef";
    private static final String MONITOR = "monitor-0123456789abcdef";
    private static final String BOTH = "both-0123456789abcdef";

    private static final String FILE = """
            format: 1
            workflow: stock-${version}
            parameters:
              version: string
            steps:
              stock: { type: CsvReader, path: stock.csv, columns: { produit: string, prix: decimal } }
              chers: { type: RowFilter, from: stock, filter: prix > 10 }
              sortie: { type: CsvWriter, from: chers.filter_on, folder: "chers-${version}" }
            """;

    private static LegioNode legio;
    private static HttpApi api;
    private static HttpClient client;

    @BeforeAll
    static void start() throws Exception {
        legio = LegioNode.start(LegioConfig.builder()
                .bindAddress("127.0.0.1")
                .port(TestPorts.free(1)[0])
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build());
        var security = HttpSecurity.fromEnvironment(Map.of(
                "LEGIO_HTTP_TOKEN",
                OPERATOR,
                "LEGIO_HTTP_CLIENTS",
                "planner:" + PLANNER + ":workflow\nreader:" + READER + ":rw=prices\nmonitor:" + MONITOR
                        + ":metrics\nboth:" + BOTH + ":metrics,workflow"));
        api = HttpApi.start(legio, 0, false, false, security, null);
        client = HttpClient.newHttpClient();
    }

    @AfterAll
    static void stop() {
        if (client != null) client.close();
        if (api != null) api.stop();
        if (legio != null) legio.shutdown();
    }

    private static HttpResponse<String> send(String method, String path, String token, String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path))
                .method(method, HttpRequest.BodyPublishers.ofString(body));
        if (token != null) request.header("Authorization", "Bearer " + token);
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String form(String... pairs) {
        var options = new ArrayList<Option>();
        for (int i = 0; i < pairs.length; i += 2) options.add(new Option(pairs[i], pairs[i + 1]));
        return DurableForm.form(options);
    }

    @Test
    void onlyTheOperatorAndTheWorkflowRightOpenTheRoutes() throws Exception {
        String valid = form("file", FILE, "param.version", "v1");
        for (String token : List.of(OPERATOR, PLANNER, BOTH)) {
            var answer = send("POST", "/workflows/check", token, valid);
            assertEquals(200, answer.statusCode(), answer.body());
            assertEquals("{\"id\":\"stock-v1\"}\n", answer.body());
        }
        assertEquals(401, send("POST", "/workflows/check", null, valid).statusCode());
        for (String token : List.of(READER, MONITOR)) {
            for (String route : List.of("check", "submit"))
                assertEquals(
                        403, send("POST", "/workflows/" + route, token, valid).statusCode());
            assertEquals(
                    403, send("GET", "/workflows/status?id=stock-v1", token, "").statusCode());
        }
    }

    @Test
    void theWorkflowRightOpensNothingElse() throws Exception {
        for (String path : List.of(
                "/maps/prices/k",
                "/batches/open?id=nightly",
                "/api/files",
                "/metrics",
                "/members",
                "/compute/jobs",
                "/api/observatory/workflows")) {
            assertEquals(403, send("GET", path, PLANNER, "").statusCode(), path);
        }
        assertEquals(403, send("POST", "/batches/code", PLANNER, "x").statusCode());
        assertEquals(200, send("GET", "/metrics", BOTH, "").statusCode());
    }

    @Test
    void everyFaultHasItsLineAndItsStep() throws Exception {
        String wrong = FILE.replace("prix > 10", "pris > 10").replace("type: CsvReader", "type: CsvReadr");
        for (String route : List.of("check", "submit")) {
            // A member without voters says so first, whatever the file.
            var answer = send("POST", "/workflows/" + route, PLANNER, form("file", wrong, "param.version", "v1"));
            assertEquals(route.equals("check") ? 400 : 503, answer.statusCode(), answer.body());
        }
        var type = send("POST", "/workflows/check", PLANNER, form("file", wrong, "param.version", "v1"));
        assertTrue(type.body().contains("\"problems\":[{\"line\":6,\"step\":\"stock\","), type.body());
        String column = FILE.replace("prix > 10", "pris > 10");
        var answer = send("POST", "/workflows/check", PLANNER, form("file", column, "param.version", "v1"));
        assertEquals(400, answer.statusCode());
        assertTrue(answer.body().contains("\"line\":7,\"step\":\"chers\""), answer.body());
        assertTrue(answer.body().contains("did you mean 'prix'"), answer.body());
        var values = send("POST", "/workflows/check", PLANNER, form("file", FILE, "param.versoin", "v1"));
        assertEquals(400, values.statusCode());
        assertTrue(values.body().contains("\"line\":0,\"step\":null"), values.body());
    }

    @Test
    void aBadRequestIsNotAFaultOfTheFile() throws Exception {
        for (String body : List.of(
                "",
                form("param.version", "v1"),
                form("file", ""),
                form("file", FILE, "file", FILE),
                form("file", FILE, "param.version", "a", "param.version", "b"),
                form("file", FILE, "version", "v1"),
                "file=" + "x".repeat(1 << 20))) {
            var answer = send("POST", "/workflows/check", PLANNER, body);
            assertEquals(400, answer.statusCode(), answer.body());
            assertFalse(answer.body().contains("problems"), answer.body());
        }
        assertEquals(405, send("GET", "/workflows/check", PLANNER, "").statusCode());
        assertEquals(405, send("POST", "/workflows/status?id=a", PLANNER, "").statusCode());
        assertEquals(404, send("POST", "/workflows/forget?id=a", PLANNER, "").statusCode());
    }

    @Test
    void submittingAndFollowingNameTheMissingSetting() throws Exception {
        String valid = form("file", FILE, "param.version", "v1");
        for (var answer : List.of(
                send("POST", "/workflows/submit", PLANNER, valid),
                send("GET", "/workflows/status?id=stock-v1", PLANNER, ""))) {
            assertEquals(503, answer.statusCode());
            assertTrue(answer.body().contains("LEGIO_CP_VOTERS"), answer.body());
        }
    }

    @Test
    void theTextFormatIsForPeople() throws Exception {
        String valid = form("file", FILE, "param.version", "v1");
        var answer = send("POST", "/workflows/check?format=text", PLANNER, valid);
        assertEquals("stock-v1: nothing to correct\n", answer.body());
    }

    @Test
    void aFileNestedTooDeeplyIsRefusedLikeAnotherFault() throws Exception {
        String formula = FILE.replace("prix > 10", "\"" + "(".repeat(100_000) + "prix\"");
        String nested = "steps: " + "[".repeat(100_000);
        for (String file : List.of(formula, nested)) {
            var answer = send("POST", "/workflows/check", PLANNER, form("file", file, "param.version", "v1"));
            assertEquals(400, answer.statusCode(), answer.body());
        }
    }
}
