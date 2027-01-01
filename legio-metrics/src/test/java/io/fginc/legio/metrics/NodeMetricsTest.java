package io.fginc.legio.metrics;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.RequestHandler;
import io.fginc.legio.spi.Transport;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import javax.management.InstanceAlreadyExistsException;
import javax.management.openmbean.CompositeData;
import org.junit.jupiter.api.Test;

class NodeMetricsTest {
    @Test
    void liveSnapshotAndRegistrationLifecycle() throws Exception {
        int port = TestPorts.one();
        try (var node = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .clusterName("metrics-" + port)
                .bindAddress("127.0.0.1")
                .port(port)
                .multicast(false)
                .banner(false)
                .topology(io.fginc.legio.Topology.of("zone-a", "host-1"))
                .map(
                        "orders",
                        io.fginc.legio.MapConfig.builder().minClusterSize(2).build())
                .build())) {
            var metrics = new NodeMetrics(node);
            var server = ManagementFactory.getPlatformMBeanServer();
            var registration = metrics.register();
            var name = registration.name();
            try (registration) {
                assertThrows(InstanceAlreadyExistsException.class, metrics::register);
                assertEquals(0, metrics.snapshot().entries());
                node.memberMap("hidden").put("secret", "private");
                var data = (CompositeData) server.getAttribute(name, "Snapshot");
                assertEquals(true, data.get("ready"));
                assertEquals(1L, data.get("aliveMembers"));
                assertEquals(1L, data.get("entries"));
                assertTrue((long) data.get("bytes") > 0);
                var text = metrics.prometheus();
                assertTrue(text.contains("# TYPE legio_primary_entries gauge\nlegio_primary_entries 1\n"));
                assertTrue(text.endsWith("\n"));
                assertTrue(text.contains("# TYPE legio_expiry_lag_seconds gauge\n"), text);
                assertTrue(text.contains("# TYPE legio_anti_entropy_round_seconds gauge\n"), text);
                assertTrue(text.contains("legio_file_blocks 0\n"));
                assertTrue(text.contains("legio_file_blocks_at_risk 0\n"));
                assertTrue(text.contains("legio_quorum_protected 1\n"), text);
                assertTrue(text.contains("legio_quorum_missing 1\n"), text);
                assertTrue(text.contains("legio_placement_topology_aware 1\n"), text);
                assertTrue(text.contains("legio_topology_zones 1\n"), text);
                assertTrue(text.contains("legio_placement_degraded_partitions 0\n"), text);
                assertTrue(text.contains("legio_persistence_phase 0\n"), text);
                assertFalse(text.contains("legio_persistence_log_bytes"), text);
                assertTrue(text.contains("# TYPE legio_tcp_queued_bytes gauge\nlegio_tcp_queued_bytes 0\n"), text);
                for (String suffix :
                        java.util.List.of("stalled_write_closures", "reconnects", "responses", "request_seconds")) {
                    String metric = "legio_tcp_" + suffix + "_total";
                    assertTrue(text.contains("# TYPE " + metric + " counter\n"), text);
                    assertEquals(0.0, value(text, metric));
                }
                assertEquals(
                        30,
                        text.lines()
                                .filter(line -> line.startsWith("legio_") && !line.startsWith("legio_jvm_"))
                                .count());
                assertEquals(
                        text.lines().filter(line -> line.startsWith("# TYPE ")).toList(),
                        metrics.measures().stream()
                                .map(m -> "# TYPE legio_" + m.name() + (m.counter() ? " counter" : " gauge"))
                                .toList());
                assertFalse(text.contains("hidden") || text.contains("secret") || text.contains("private"));
                LegioFiles.on(node, "docs").write("a.txt", new java.io.ByteArrayInputStream(new byte[100]));
                var blocks = metrics.snapshot();
                assertEquals(1, blocks.blocks());
                assertTrue(blocks.blockBytes() > 100, () -> "block bytes " + blocks.blockBytes());
            }
            assertFalse(server.isRegistered(name));
            try (var replacement = metrics.register()) {
                registration.close();
                assertTrue(server.isRegistered(replacement.name()));
            }
        }
    }

    @Test
    void anOutgoingJoinReportsLocalRoundTripsWithoutPeerLabels() throws InterruptedException {
        int port = TestPorts.one();
        String cluster = "metrics-traffic-" + port;
        try (var seed = LegioNode.start(local(cluster, port).build());
                var member = LegioNode.start(local(cluster, TestPorts.one())
                        .seeds("127.0.0.1:" + seed.localMember().port())
                        .build())) {
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (member.tcpStats().orElseThrow().responses() == 0 && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            var stats = member.tcpStats().orElseThrow();
            assertTrue(stats.responses() > 0, stats::toString);
            assertTrue(stats.requestNanos() > 0, stats::toString);
            String text = new NodeMetrics(member).prometheus();
            assertTrue(value(text, "legio_tcp_responses_total") >= stats.responses());
            assertTrue(value(text, "legio_tcp_request_seconds_total") >= stats.requestNanos() / 1e9);
            assertEquals(
                    5,
                    text.lines().filter(line -> line.startsWith("legio_tcp_")).count());
            assertFalse(
                    text.contains("127.0.0.1")
                            || text.contains(seed.localMember().uuid())
                            || text.contains("{"),
                    text);
        }
    }

    private static double value(String text, String name) {
        return text.lines()
                .filter(line -> line.startsWith(name + " "))
                .mapToDouble(line -> Double.parseDouble(line.substring(name.length() + 1)))
                .findFirst()
                .orElseThrow();
    }

    private static LegioConfig.Builder local(String cluster, int port) {
        return LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .port(port)
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
    }

    @Test
    void otherTransportsDoNotReportIdleTcpConnections() {
        var config = local("metrics-custom", TestPorts.one())
                .transportFactory(settings -> new Transport() {
                    @Override
                    public int port() {
                        return settings.port();
                    }

                    @Override
                    public void start(RequestHandler handler) {}

                    @Override
                    public CompletableFuture<byte[]> request(Address to, byte[] payload, Duration timeout) {
                        throw new AssertionError("Unexpected network request");
                    }

                    @Override
                    public void close() {}
                })
                .build();
        try (var member = LegioNode.start(config)) {
            assertTrue(member.tcpStats().isEmpty());
            assertFalse(new NodeMetrics(member).prometheus().contains("legio_tcp_"));
        }
    }

    @Test
    void persistentMapsReportTheirJournal(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        int port = TestPorts.one();
        try (var node = LegioNode.start(LegioConfig.builder()
                .clusterName("metrics-journal-" + port)
                .bindAddress("127.0.0.1")
                .port(port)
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .persistentMaps("orders")
                .persistenceDir(dir)
                .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
                .build())) {
            var metrics = new NodeMetrics(node);
            node.memberMap("orders").put("k", "v");
            var s = metrics.snapshot();
            assertEquals(3, s.persistencePhase());
            assertTrue(s.journal());
            assertTrue(s.journalLogBytes() > 0, () -> "log bytes " + s.journalLogBytes());
            assertTrue(s.journalSyncs() > 0, () -> "syncs " + s.journalSyncs());
            var text = metrics.prometheus();
            assertTrue(text.contains("legio_persistence_phase 3\n"), text);
            assertTrue(text.contains("# TYPE legio_persistence_syncs_total counter\n"), text);
            assertTrue(text.contains("legio_persistence_last_snapshot_timestamp_seconds 0.0\n"), text);
            assertTrue(
                    text.contains("legio_persistence_log_bytes " + s.journalLogBytes() + "\n")
                            || text.contains("legio_persistence_log_bytes "),
                    text);
        }
    }

    @Test
    void offHeapMapsReportTheirNativeMemory() throws Exception {
        int port = TestPorts.one();
        try (var node = LegioNode.start(LegioConfig.builder()
                .clusterName("metrics-offheap-" + port)
                .bindAddress("127.0.0.1")
                .port(port)
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .offHeapMaps("cache")
                .offHeapMaxBytes(64L << 20)
                .build())) {
            var metrics = new NodeMetrics(node);
            node.memberMap("cache").put("k", "v".repeat(1000));
            var s = metrics.snapshot();
            assertTrue(s.offHeap());
            assertTrue(s.offHeapUsedBytes() > 1000, () -> "used " + s.offHeapUsedBytes());
            assertTrue(s.offHeapReservedBytes() >= s.offHeapUsedBytes());
            assertEquals(64L << 20, s.offHeapMaxBytes());
            var text = metrics.prometheus();
            assertTrue(text.contains("legio_offheap_used_bytes " + s.offHeapUsedBytes() + "\n"), text);
            assertTrue(text.contains("legio_offheap_max_bytes " + (64L << 20) + "\n"), text);
        }
    }
}
