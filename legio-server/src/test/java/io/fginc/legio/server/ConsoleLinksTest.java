package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.TestPorts;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Two server nodes, each with its HTTP API: each one's {@code /info} gives the other's console URL. */
class ConsoleLinksTest {

    private static final HttpClient CLIENT = HttpClient.newHttpClient();

    private LegioNode a;
    private LegioNode b;
    private HttpApi apiA;
    private HttpApi apiB;

    @AfterEach
    void stop() {
        for (HttpApi api : new HttpApi[] {apiA, apiB}) {
            if (api != null) {
                api.stop();
            }
        }
        for (LegioNode legio : new LegioNode[] {a, b}) {
            if (legio != null) {
                legio.shutdown();
            }
        }
    }

    @Test
    void eachNodeListsTheOthersConsoleAndForgetsItWhenItStops() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = "console-links-test-" + System.nanoTime();
        a = LegioNode.start(node(cluster, ports[0], ports));
        b = LegioNode.start(node(cluster, ports[1], ports));
        await(() -> a.members().size() == 2 && b.members().size() == 2);
        apiA = HttpApi.start(a, 0, false, true);
        apiB = HttpApi.start(b, 0, false, true, HttpSecurity.NONE, "legio-b.legio:30080");

        assertEquals("http://127.0.0.1:" + apiA.port() + "/", apiA.url(), "the member's address, the bound port");
        assertEquals("http://legio-b.legio:30080/", apiB.url(), "LEGIO_HTTP_ADVERTISE wins");
        assertEquals(Map.of(HttpApi.URL_ATTRIBUTE, apiA.url()), a.memberAttributes());

        await(() -> urlOf(b, a).equals(apiA.url()) && urlOf(a, b).equals(apiB.url()));
        String infoOnA = get(apiA, "/info");
        String infoOnB = get(apiB, "/info");
        assertTrue(infoOnA.contains("\"attributes\":{\"http.url\":\"" + apiB.url() + "\"}"), infoOnA);
        assertTrue(infoOnB.contains("\"attributes\":{\"http.url\":\"" + apiA.url() + "\"}"), infoOnB);

        apiB.stop();
        apiB = null;
        await(() -> urlOf(a, b).isEmpty());
        assertTrue(get(apiA, "/info").contains("\"attributes\":{}"), "b serves no console any more");
    }

    @Test
    void theConsoleReadsTheUrlsFromTheMembers() throws Exception {
        int[] ports = TestPorts.free(1);
        a = LegioNode.start(node("console-links-page-" + System.nanoTime(), ports[0], ports));
        apiA = HttpApi.start(a, 0, false, true);
        String js = get(apiA, "/ui/common.js");
        assertTrue(js.contains("'" + HttpApi.URL_ATTRIBUTE + "'"), "common.js links members by their published URL");
    }

    /** The URL {@code observer} knows for {@code member}'s console; empty when it knows none. */
    private static String urlOf(LegioNode observer, LegioNode member) {
        return observer.info().members().stream()
                .filter(i -> i.member().equals(member.localMember()))
                .map(MemberInfo::attributes)
                .map(attributes -> attributes.getOrDefault(HttpApi.URL_ATTRIBUTE, ""))
                .findFirst()
                .orElse("");
    }

    private static String get(HttpApi api, String path) throws Exception {
        HttpResponse<String> res = CLIENT.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path))
                        .timeout(Duration.ofSeconds(30))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, res.statusCode(), res.body());
        return res.body();
    }

    private static LegioConfig node(String cluster, int port, int[] seeds) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
        for (int seed : seeds) {
            builder.seeds("127.0.0.1:" + seed);
        }
        return builder.build();
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("condition not met within 30 s");
            }
            Thread.sleep(20);
        }
    }
}
