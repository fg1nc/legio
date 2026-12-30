package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.TestPorts;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What a collector learns from the headers of {@code GET /metrics}: which process answered, and when. */
class MetricsIdentityTest {

    private static final String COUNTER = "legio_tcp_responses_total";

    @TempDir
    Path dir;

    private record Scrape(String member, long generation, long sampledAt, String body) {
        long value(String series) {
            return body.lines()
                    .filter(line -> line.startsWith(series + " "))
                    .mapToLong(line -> Long.parseLong(line.substring(series.length() + 1)))
                    .findFirst()
                    .orElseThrow();
        }
    }

    @Test
    void eachMemberNamesItselfWithoutChangingTheBody() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = "metrics-identity-" + System.nanoTime();
        try (var west = LegioNode.start(config(cluster, ports[0], ports[1], "west"));
                var east = LegioNode.start(config(cluster, ports[1], ports[0], "east"));
                var westApi = HttpApi.local(west);
                var eastApi = HttpApi.local(east);
                var http = HttpClient.newHttpClient()) {
            await(() -> west.members().size() == 2 && east.members().size() == 2);
            long before = System.currentTimeMillis();
            Scrape first = scrape(http, westApi);
            long between = System.currentTimeMillis();
            Scrape second = scrape(http, eastApi);
            long after = System.currentTimeMillis();

            assertEquals(west.localMember().uuid(), first.member());
            assertEquals(east.localMember().uuid(), second.member());
            assertNotEquals(first.member(), second.member());
            assertEquals(self(west).generation(), first.generation());
            assertEquals(self(east).generation(), second.generation());
            assertTrue(before <= first.sampledAt() && first.sampledAt() <= between, first.toString());
            assertTrue(between <= second.sampledAt() && second.sampledAt() <= after, second.toString());
            for (Scrape scrape : new Scrape[] {first, second}) {
                assertTrue(scrape.body().startsWith("# HELP legio_ready "), scrape.body());
                assertFalse(scrape.body().contains(scrape.member()), "the member is not a label");
                assertFalse(
                        scrape.body().contains(Long.toString(scrape.generation())), "the generation is not a series");
                assertEquals(2, scrape.value("legio_members_alive"));
            }
        }
    }

    @Test
    void aRestartIsVisibleEvenWhenTheCounterIsAlreadyHigher() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = "metrics-restart-" + System.nanoTime();
        try (var peer = LegioNode.start(config(cluster, ports[0], ports[1], "peer"));
                var http = HttpClient.newHttpClient()) {
            Scrape former;
            try (var node = LegioNode.start(config(cluster, ports[1], ports[0], "restarted"));
                    var api = HttpApi.local(node)) {
                await(() -> node.members().size() == 2 && peer.members().size() == 2);
                former = scrape(http, api);
                Scrape next = scrape(http, api);
                assertEquals(former.member(), next.member());
                assertEquals(former.generation(), next.generation(), "same process, same generation");
                assertTrue(next.sampledAt() >= former.sampledAt());
            }
            await(() -> peer.members().size() == 1);
            try (var node = LegioNode.start(config(cluster, ports[1], ports[0], "restarted"));
                    var api = HttpApi.local(node)) {
                await(() -> node.members().size() == 2 && peer.members().size() == 2);
                var map = node.<String, String>memberMap("load");
                long target = former.value(COUNTER);
                for (int i = 0; node.tcpStats().orElseThrow().responses() <= target; i++) {
                    assertTrue(i < 100_000, "no answered request to the peer");
                    map.put("key-" + i, "value");
                }
                Scrape current = scrape(http, api);
                assertTrue(current.value(COUNTER) > target, "nothing in the counter reveals the restart");
                assertEquals(former.member(), current.member());
                assertTrue(current.generation() > former.generation(), former + " then " + current);
                assertTrue(current.sampledAt() > former.sampledAt());
            }
        }
    }

    @Test
    void aMemberThatLeftStillNamesItself() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = "metrics-left-" + System.nanoTime();
        try (var peer = LegioNode.start(config(cluster, ports[0], ports[1], "peer"));
                var node = LegioNode.start(config(cluster, ports[1], ports[0], "left"));
                var api = HttpApi.local(node);
                var http = HttpClient.newHttpClient()) {
            await(() -> node.members().size() == 2 && peer.members().size() == 2);
            Scrape running = scrape(http, api);
            node.shutdown();
            assertFalse(node.memberGenerations().containsKey(running.member()), "the node has left");
            Scrape departed = scrape(http, api);
            assertEquals(running.member(), departed.member());
            assertEquals(running.generation(), departed.generation());
        }
    }

    private static MemberInfo self(LegioNode node) {
        return node.info().members().stream()
                .filter(MemberInfo::local)
                .findFirst()
                .orElseThrow();
    }

    private static Scrape scrape(HttpClient http, HttpApi api) throws Exception {
        var response = http.send(
                HttpRequest.newBuilder(URI.create(api.url() + "metrics"))
                        .timeout(Duration.ofSeconds(10))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode(), response.body());
        var headers = response.headers();
        return new Scrape(
                headers.firstValue("X-Legio-Member").orElseThrow(),
                headers.firstValueAsLong("X-Legio-Generation").orElseThrow(),
                headers.firstValueAsLong("X-Legio-Sampled-At").orElseThrow(),
                response.body());
    }

    /** The identity is kept in the member's own directory, as on a server. */
    private LegioConfig config(String cluster, int port, int seed, String name) {
        return LegioConfig.builder()
                .clusterName(cluster)
                .multicast(false)
                .dataDir(dir.resolve(name))
                .port(port)
                .portAutoIncrement(false)
                .seeds("127.0.0.1:" + seed)
                .partitionCount(17)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .banner(false)
                .build();
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "condition not met in time");
            Thread.sleep(20);
        }
    }
}
