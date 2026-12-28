package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.LegioException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** An off-heap refusal must leave no trace in the journal, even if a later restart has more room. */
class PersistentOffHeapTest {
    private static final long MIB = 1L << 20;
    private static final String OVERSIZED = "x".repeat(2 << 20);

    @TempDir
    Path temp;

    private final String cluster = "orders-" + UUID.randomUUID();

    private LegioNode start(long limit) {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .dataDir(temp.resolve("node"))
                .persistenceDir(temp.resolve("journal"))
                .persistentMaps("orders")
                .offHeapMaps("orders")
                .offHeapMaxBytes(limit)
                .partitionCount(1)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(TestPorts.one())
                .multicast(false)
                .banner(false)
                .build());
    }

    @ParameterizedTest
    @ValueSource(longs = {MIB, 8 * MIB})
    void rejectedPutsAreAbsentBetweenSuccessfulWrites(long restartLimit) {
        try (var node = start(MIB)) {
            var orders = node.<String, String>memberMap("orders");
            orders.put("a", "initial");
            var refusal = assertThrows(LegioException.class, () -> orders.put("a", OVERSIZED));
            assertTrue(refusal.getMessage().contains("Off-heap store full"), refusal::getMessage);
            assertThrows(LegioException.class, () -> orders.put("b", OVERSIZED));
            assertEquals("initial", orders.get("a"));
            assertNull(orders.get("b"));
            orders.put("c", "later");
        }
        try (var node = start(restartLimit)) {
            var orders = node.<String, String>memberMap("orders");
            assertEquals("later", orders.get("c"));
            assertTrue("initial".equals(orders.get("a")), "the refused replacement must not be replayed");
            assertTrue(orders.get("b") == null, "the refused insertion must not be replayed");
        }
    }

    @Test
    void httpRefusalSurvivesRestart() throws Exception {
        try (var node = start(MIB);
                var api = HttpApi.local(node);
                var client = HttpClient.newHttpClient()) {
            var orders = node.<String, String>memberMap("orders");
            orders.put("a", "initial");
            var key = URI.create("http://127.0.0.1:" + api.port() + "/maps/orders/a");
            var request = HttpRequest.newBuilder(key)
                    // The largest body the API takes (1 MiB): still more than the store has room for.
                    .PUT(HttpRequest.BodyPublishers.ofString("x".repeat(ClientApi.MAX_BYTES)))
                    .build();
            var response = client.send(request, HttpResponse.BodyHandlers.discarding());
            assertEquals(503, response.statusCode());
            assertEquals("initial", orders.get("a"));
        }
        try (var node = start(8 * MIB)) {
            assertTrue(
                    "initial".equals(node.memberMap("orders").get("a")), "the refused HTTP PUT must not be replayed");
        }
    }

    @Test
    void tooLittleRoomToReplayAnAcceptedWriteReportsTheJournal() {
        try (var node = start(8 * MIB)) {
            node.memberMap("orders").put("a", OVERSIZED);
        }
        var failure = assertThrows(LegioException.class, () -> start(MIB).close());
        assertTrue(failure.getMessage().contains("persistent maps"), failure::getMessage);
        assertTrue(failure.getMessage().contains("may then bring back a write it refused"), failure::getMessage);
        try (var node = start(8 * MIB)) {
            assertTrue(OVERSIZED.equals(node.memberMap("orders").get("a")));
        }
    }
}
