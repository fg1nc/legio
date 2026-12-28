package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.LinkCutter;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.MigrationInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.LegioException;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

class NetworkCommandTest {

    @Test
    void localConsoleListsTheCommandAndDoesNotProbeItself() {
        try (LegioNode node = LegioNode.start(LegioConfig.builder()
                .nodeId("local")
                .persistIdentity(false)
                .port(TestPorts.one())
                .multicast(false)
                .bindAddress("127.0.0.1")
                .build())) {
            Captured capture = new Captured();
            ConsoleShell shell = new LegioConsole(node, null, null, capture.out).shell();
            assertEquals(0, shell.execute("help network"));
            assertTrue(capture.lines().stream().anyMatch(line -> line.contains("network [<uuid>]")));
            assertEquals(0, shell.execute("network"));
            assertEquals("No remote members to probe", capture.last());
            assertEquals(2, shell.execute("network local"));
        }
    }

    @Test
    void bothConsolesShowTheCutAndRecoveryOfDirectTcpAndCopies() throws Exception {
        int[] ports = TestPorts.free(3);
        String secret = UUID.randomUUID().toString();
        LinkCutter links = new LinkCutter();
        String seed = "127.0.0.1:" + ports[0];
        try (LegioNode hub = LegioNode.start(
                        config(links, secret, "hub", ports[0]).liteMember(true).build());
                LegioNode west = LegioNode.start(
                        config(links, secret, "west", ports[1]).seeds(seed).build())) {
            await("west joins hub", () -> west.isReady() && west.members().size() == 2);
            west.memberMap("orders").put("accepted", "one");
            links.cut(west.localMember(), new Member("east", "127.0.0.1", ports[2], false));
            try (LegioNode east = LegioNode.start(
                    config(links, secret, "east", ports[2]).seeds(seed).build())) {
                Captured capture = new Captured();
                ConsoleShell observer = new LegioConsole(hub, null, null, capture.out).shell();
                try {
                    await(
                            "east sees west through hub and waits for copies",
                            () -> hub.members().size() == 3
                                    && west.members().size() == 3
                                    && east.members().size() == 3
                                    && !east.info().migrations().isEmpty()
                                    && hub.clusterInfo().join().migrations().stream()
                                            .anyMatch(migration ->
                                                    migration.target().equals(east.localMember())));
                    checkNetwork(west, east, hub, false);
                    checkNetwork(east, west, hub, false);
                    checkWebReport(west, false);
                    assertEquals(0, observer.execute("migrations"));
                    assertTrue(
                            capture.lines().stream().anyMatch(line -> line.endsWith(" -> " + east.localMember())),
                            capture.lines()::toString);
                } finally {
                    links.heal();
                }
                await("all copies recovered", () -> hub.clusterInfo().join().redundancy() == Redundancy.SAFE);
                checkNetwork(west, east, hub, true);
                checkNetwork(east, west, hub, true);
                checkWebReport(west, true);
                capture.clear();
                assertEquals(0, observer.execute("migrations"));
                assertEquals("(none)", capture.last());
                assertEquals(0, observer.execute("info --json"));
                assertTrue(capture.last().contains("\"complete\":true"), capture::last);
                assertTrue(capture.last().contains("\"redundancy\":\"SAFE\""), capture::last);
                // A get alone could be served by west. Check the copy physically present on east.
                var local = east.memberMap("orders").localStats();
                assertEquals(1, local.entries() + local.backupEntries());
                assertEquals("one", east.memberMap("orders").get("accepted"));
            }
        }
    }

    private static void checkWebReport(LegioNode west, boolean healed) throws Exception {
        try (var api = io.fginc.legio.server.HttpApi.local(west);
                var http = HttpClient.newHttpClient()) {
            var request = HttpRequest.newBuilder(URI.create(api.url() + "api/network?peers=east,hub"))
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build();
            var response = http.send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(200, response.statusCode());
            String report = response.body();
            assertTrue(report.matches(".*\"uuid\":\"hub\",\"generation\":[0-9]+,\"status\":\"REACHABLE\".*"), report);
            String expected = healed ? "REACHABLE" : "FAILED";
            assertTrue(
                    report.matches(".*\"uuid\":\"east\",\"generation\":[0-9]+,\"status\":\"" + expected + "\".*"),
                    report);
            assertFalse(report.contains("ConnectException"), report);
        }
    }

    private static LegioConfig.Builder config(LinkCutter links, String secret, String id, int port) {
        return LegioConfig.builder()
                .clusterName("network-test")
                .clusterSecret(secret)
                .nodeId(id)
                .persistIdentity(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .port(port)
                .portAutoIncrement(false)
                .partitionCount(7)
                .syncInterval(Duration.ofMillis(300))
                .probeInterval(Duration.ofSeconds(1))
                .probeTimeout(Duration.ofMillis(500))
                .suspicionTimeout(Duration.ofSeconds(5))
                .transportFactory(links);
    }

    private static void checkNetwork(LegioNode source, LegioNode peer, LegioNode hub, boolean healed) {
        Captured capture = new Captured();
        ConsoleShell shell = new LegioConsole(source, null, null, capture.out).shell();
        var ids = source.info().migrations().stream()
                .map(MigrationInfo::partition)
                .toList();
        if (healed) assertTrue(ids.isEmpty());
        int code = shell.execute("network");
        var lines = capture.lines();
        assertEquals(healed ? 0 : 3, code, lines::toString);
        String local = label(source);
        assertEquals(
                local + " local SYNCING copies: " + ids.size() + (ids.isEmpty() ? "" : " partitions " + ids),
                lines.getFirst());
        for (LegioNode target : List.of(peer, hub)) {
            String path = " " + local + " -> " + label(target) + " ";
            String status = target == hub || healed ? " REACHABLE" : " FAILED (ConnectException)";
            assertTrue(lines.stream().anyMatch(line -> line.contains(path) && line.endsWith(status)), lines::toString);
        }
        if (!healed) assertTrue(capture.last().contains("1 of 2 direct probes failed"));
    }

    private static String label(LegioNode node) {
        return node.localMember().uuid() + "@127.0.0.1:" + node.localMember().port();
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, what);
            Thread.sleep(50);
        }
    }

    @Test
    void reportsEveryDirectionAndKeepsMembershipSeparateFromReachability() {
        var local = new Member("local", "::1", 5701, false);
        var peers = List.of(
                status(local, true, MemberInfo.State.ALIVE),
                status(new Member("west", "west", 5702, false), false, MemberInfo.State.ALIVE),
                status(new Member("east", "east", 5703, true), false, MemberInfo.State.SUSPECT),
                status(new Member("gone", "gone", 5704, false), false, MemberInfo.State.LEFT),
                status(new Member("old", "old", 5705, false), false, MemberInfo.State.DEAD),
                status(new Member("other", "other", 5706, false), false, MemberInfo.State.ALIVE),
                status(new Member("wrong", "wrong", 5707, false), false, MemberInfo.State.ALIVE),
                status(new Member("moved", "moved", 5708, false), false, MemberInfo.State.ALIVE));
        var view = new ClusterInfo(
                "test",
                "dev",
                10,
                1,
                local,
                false,
                peers,
                Redundancy.AT_RISK,
                1,
                List.of(new MigrationInfo(2, local)),
                List.of(),
                List.of());
        Captured capture = new Captured();
        List<String> sent = new ArrayList<>();
        NetworkCommand command = new NetworkCommand(
                () -> view,
                target -> {
                    sent.add(target.uuid());
                    return switch (target.uuid()) {
                        case "west" -> CompletableFuture.failedFuture(new TimeoutException());
                        case "other" ->
                            CompletableFuture.failedFuture(new ConnectException("private transport details"));
                        case "wrong" -> CompletableFuture.failedFuture(new LegioException("untrusted response"));
                        case "moved" -> CompletableFuture.failedFuture(new IllegalArgumentException("member left"));
                        default -> CompletableFuture.completedFuture(null);
                    };
                },
                capture.out);
        ConsoleShell shell = new ConsoleShell(List.of(new CommandGroup("Console", command)), "", capture.out);
        assertEquals(2, shell.execute("network 10.1.1.1:8080"));
        assertTrue(sent.isEmpty());
        assertEquals(0, shell.execute("network east"));
        assertEquals(List.of("east"), sent);
        sent.clear();
        capture.clear();
        assertEquals(3, shell.execute("network"));
        assertEquals(List.of("west", "east", "other", "wrong", "moved"), sent);
        List<String> lines = capture.lines();
        assertEquals("local@[::1]:5701 local SYNCING copies: 1 partitions [2]", lines.getFirst());
        for (String line : lines.subList(1, 6)) {
            Instant.parse(line.split(" ")[0]);
            assertTrue(line.contains(" local@[::1]:5701 -> "), line);
        }
        assertTrue(lines.get(1).endsWith("west@west:5702 ALIVE TIMEOUT"));
        assertTrue(lines.get(2).endsWith("east@east:5703 SUSPECT REACHABLE"));
        assertTrue(lines.get(3).endsWith("other@other:5706 ALIVE FAILED (ConnectException)"));
        assertTrue(lines.get(4).endsWith("wrong@wrong:5707 ALIVE NO_ACK"));
        assertTrue(lines.get(5).endsWith("moved@moved:5708 ALIVE MEMBER_CHANGED"));
        assertTrue(capture.last().contains("4 of 5 direct probes failed"));
        assertFalse(lines.toString().contains("private"));
        assertFalse(lines.toString().contains("untrusted"));
    }

    private static MemberInfo status(Member member, boolean local, MemberInfo.State state) {
        return new MemberInfo(member, local, state, 1, 0, 0, 0, Optional.empty(), Map.of());
    }
}
