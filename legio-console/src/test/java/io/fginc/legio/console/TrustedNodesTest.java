package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.cli.Cli;
import io.fginc.legio.cli.ClusterTrust;
import io.fginc.legio.cli.ExitCode;
import io.fginc.legio.cli.TrustObserver;
import io.fginc.legio.reports.MaintenanceTrust;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TrustedNodesTest {
    @TempDir
    Path temp;

    private static final String HOST = "127.0.0.1";
    private final ByteArrayOutputStream output = new ByteArrayOutputStream();

    private ExitCode cli(String... args) {
        var console = new PrintStream(output, true);
        return new Cli(
                        Map.of("LEGIO_AUTHORITY_DIR", temp.resolve("authority").toString()),
                        InputStream.nullInputStream(),
                        console,
                        console)
                .run(java.util.stream.Stream.concat(
                                java.util.stream.Stream.of("cluster"), java.util.Arrays.stream(args))
                        .toArray(String[]::new));
    }

    private static Properties load(Path file) throws IOException {
        var props = new Properties();
        try (var stream = Files.newInputStream(file)) {
            props.load(stream);
        }
        return props;
    }

    @Test
    void invalidProfileNeverFallsBackToPlaintext() {
        assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder()
                        .environment(Map.of("LEGIO_TRUST_DIR", ""))
                        .build());
        assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder().trustedNode(temp).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder().trustedNode(temp).insecure(true).build());
    }

    @Test
    void trustedMembershipLifecycle() throws Exception {
        int[] ports = TestPorts.free(3);
        Path a = temp.resolve("founder"), b = temp.resolve("candidate"), file = temp.resolve("invitation");
        assertEquals(
                ExitCode.OK,
                cli("init", "--host", HOST, "--port", Integer.toString(ports[0]), "--out", a.toString()),
                output::toString);
        var registry = new ClusterTrust(temp.resolve("authority"));
        var observer = new TrustObserver(a, "founder");
        var profile = load(a.resolve("node.properties"));
        assertNull(registry.observations(profile.getProperty("lease"), null));
        assertNull(registry.observations("0".repeat(64), "founder"));
        assertNull(registry.maintenancePeer(profile.getProperty("lease"), null, "founder"));
        assertNull(registry.maintenancePeer(profile.getProperty("lease"), "second", "founder"));
        try (var admin = new TrustAdmin(registry, "founder", "second")) {
            checkAdminAccess(admin);
            assertEquals(ExitCode.OK, cli("invite", "second", "--host", HOST, "--out", file.toString()));
            var invite = load(file);
            var active = observer.snapshot();
            assertEquals(2, active.size());
            assertEquals("APPROVED", active.getFirst().decision());
            assertTrue(active.getFirst().expiresAt() > System.currentTimeMillis());
            assertEquals("INVITED", active.getLast().decision());
            assertEquals(0, active.getLast().expiresAt());
            assertFalse(invite.containsKey("secret"));
            var join = CompletableFuture.supplyAsync(
                    () -> cli("join", "--invite-file", file.toString(), "--out", b.toString()),
                    Thread.ofVirtual()::start);
            await(() -> output.toString().contains("Pending approval"));
            assertFalse(Files.exists(b.resolve("node.properties")));
            assertFalse(registry.submit(
                    invite.getProperty("token"), "a".repeat(64), Files.readAllBytes(b.resolve("node.csr"))));
            assertThrows(IllegalArgumentException.class, () -> registry.decide("approve", "second", "wrong"));
            var hash = registry.nodes()
                    .lines()
                    .filter(r -> r.startsWith("second\t"))
                    .findFirst()
                    .orElseThrow()
                    .split("\t")[5];
            await(() -> output.toString().contains(hash));
            registry.decide("approve", "second", hash);
            assertEquals(ExitCode.OK, join.get(30, TimeUnit.SECONDS), output::toString);
            String token = load(b.resolve("node.properties")).getProperty("lease");
            assertFalse(registry.nodes().contains(token));
            assertEquals(2, registry.lease(token).lines().count());
            var adminTrust = new MaintenanceTrust(b, "second");
            var serverTrust = new MaintenanceTrust(a, "founder");
            var caller = certificate(b);
            URI destination = URI.create("https://127.0.0.1:8080/");
            assertThrows(IOException.class, () -> new MaintenanceTrust(b, "founder"));
            assertThrows(
                    IOException.class,
                    () -> serverTrust.client("second", destination),
                    "observation does not imply administration");
            assertThrows(IOException.class, () -> adminTrust.client("founder", URI.create("https://elsewhere.test/")));
            assertThrows(IOException.class, () -> adminTrust.client("founder", URI.create("http://127.0.0.1:8080/")));
            assertNotNull(adminTrust.client("founder", destination));
            assertEquals("second", serverTrust.administrator(caller));
            assertThrows(IOException.class, () -> serverTrust.administrator(certificate(a)));
            var second = config(b, ports[2], ports[1]);
            assertNull(new TrustObserver(b, "second").snapshot(), "an approved peer has no implicit read access");
            assertEquals("APPROVED", observer.snapshot().getLast().decision());
            try (var first = LegioNode.start(config(a, ports[1], ports[2]));
                    var peer = LegioNode.start(second)) {
                await(() -> first.members().size() == 2 && peer.members().size() == 2 && reachable(first, peer));
                first.memberMap("orders").put("a", "delivered");
                assertEquals("delivered", peer.memberMap("orders").get("a"));
                registry.decide("quarantine", "second", "");
                assertThrows(IOException.class, () -> serverTrust.administrator(caller));
                assertThrows(IOException.class, () -> adminTrust.client("founder", destination));
                assertNull(registry.lease(token));
                assertNull(registry.observations(token, "second"));
                assertEquals("QUARANTINED", observer.snapshot().getLast().decision());
                await(() -> !reachable(first, peer) && !reachable(peer, first));
                registry.decide("resume", "second", "");
                assertEquals("second", serverTrust.administrator(caller));
                await(() -> reachable(first, peer) && reachable(peer, first));
                // An unavailable issuer cannot silently keep authorizing active TLS sessions.
                Path ledger = temp.resolve("authority/registry.properties");
                Path offline = Files.move(ledger, temp.resolve("unavailable"));
                try {
                    assertThrows(IOException.class, () -> serverTrust.administrator(caller));
                    await(() -> !reachable(first, peer) && !reachable(peer, first));
                } finally {
                    Files.move(offline, ledger);
                }
                await(() -> reachable(first, peer) && reachable(peer, first));
                registry.decide("revoke", "second", "");
                assertThrows(IOException.class, () -> serverTrust.administrator(caller));
                assertNull(registry.observations(token, "second"));
                assertEquals("REVOKED", observer.snapshot().getLast().decision());
                await(() -> !reachable(first, peer) && !reachable(peer, first));
                assertThrows(IllegalArgumentException.class, () -> registry.decide("resume", "second", ""));
            }
            assertThrows(LegioException.class, () -> LegioNode.start(second));
            // Even a peer retaining its original TLS key and shared secret cannot reconnect.
            var former = LegioConfig.builder()
                    .tls(second.tls())
                    .clusterSecret(load(b.resolve("node.properties")).getProperty("secret"))
                    .bindAddress(HOST)
                    .publicAddress(HOST)
                    .port(ports[2])
                    .portAutoIncrement(false)
                    .seeds(HOST + ":" + ports[1])
                    .partitionCount(17)
                    .multicast(false)
                    .persistIdentity(false)
                    .joinWait(Duration.ofMillis(500))
                    .build();
            try (var first = LegioNode.start(config(a, ports[1], ports[2]));
                    var removed = LegioNode.start(former)) {
                assertEquals(1, first.members().size());
                assertEquals(1, removed.members().size());
            }
        }
        assertThrows(IOException.class, observer::snapshot);
        assertThrows(LegioException.class, () -> LegioNode.start(config(a, ports[1], ports[2])));
    }

    @Test
    void authorizedWebSessionSeesOnlyPublicDecisionsAndClearsThemWhenUnavailable() throws Exception {
        int[] ports = TestPorts.free(3);
        Path folder = temp.resolve("founder");
        assertEquals(
                ExitCode.OK,
                cli("init", "--host", HOST, "--port", Integer.toString(ports[0]), "--out", folder.toString()));
        var registry = new ClusterTrust(temp.resolve("authority"));
        var profile = load(folder.resolve("node.properties"));
        try (var admin = new TrustAdmin(registry, "founder");
                var node = LegioNode.start(config(folder, ports[1], ports[2]));
                var web = WebConsole.start(
                        node,
                        new InetSocketAddress(HOST, 0),
                        () -> {},
                        folder,
                        io.fginc.legio.reports.WebTheme.DEFAULT,
                        JdbcTables.NONE);
                var client = HttpClient.newHttpClient()) {
            var url = URI.create(web.url()).resolve("/api/trusted-nodes");
            var request = HttpRequest.newBuilder(url);
            var handler = HttpResponse.BodyHandlers.ofString();
            assertEquals(401, client.send(request.build(), handler).statusCode());
            request.header(WebConsole.TOKEN_HEADER, web.token());
            var response = client.send(request.build(), handler);
            assertEquals(200, response.statusCode());
            String report = response.body();
            assertTrue(report.contains(registry.endpoint().toString()));
            assertTrue(report.contains("APPROVED"));
            assertFalse(report.contains(URI.create(admin.link()).getFragment()));
            for (String secret : java.util.List.of("lease", "password", "secret", "fingerprint"))
                assertFalse(report.contains(profile.getProperty(secret)));
            assertEquals(
                    405,
                    client.send(
                                    request.copy()
                                            .POST(HttpRequest.BodyPublishers.noBody())
                                            .build(),
                                    handler)
                            .statusCode());
            var ledger = temp.resolve("authority/registry.properties");
            Path offline = Files.move(ledger, temp.resolve("missing"));
            try {
                String unavailable = client.send(request.build(), handler).body();
                assertTrue(unavailable.contains("UNAVAILABLE"));
                assertFalse(unavailable.contains("nodes"));
            } finally {
                Files.move(offline, ledger);
            }
            registry.decide("quarantine", "founder", "");
            assertTrue(client.send(request.build(), handler).body().contains("DENIED"));
        }
    }

    @Test
    void browserSeparatesDecisionPresenceAndExpiry() throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent(), "requires Chrome or Chromium");
        try (var node = LegioNode.start(LegioConfig.builder()
                        .bindAddress(HOST)
                        .port(TestPorts.one())
                        .nodeId("observer")
                        .multicast(false)
                        .persistIdentity(false)
                        .build());
                var web = WebConsole.start(node, new InetSocketAddress(HOST, 0), () -> {});
                var browser = HeadlessBrowser.start(executable.get(), temp.resolve("browser"))) {
            browser.navigate(web.url());
            browser.eval("location.hash = '#trust'");
            browser.await(
                    "document.querySelector('#trusted-nodes')?.innerText.includes('Aucune autorité')", "true"::equals);
            assertEquals("true", browser.eval("trustedNodesExpiry() === null"));
            String panel = browser.eval("""
                    (() => {
                      const now = Date.now();
                      const original = trustSnapshot;
                      try {
                        trustSnapshot = {status:"OK", source:"issuer", received:performance.now(), time:now, nodes:[
                          { id:"observer", decision:"APPROVED", expiresAt:now + 29 * 86400000 },
                          { id:"former", decision:"REVOKED", expiresAt:now - 1000 },
                          { id:"pending", decision:"PENDING", expiresAt:0 }
                        ]};
                        render();
                        const text = document.getElementById("trusted-nodes").innerText;
                        if (trustedNodesExpiry() !== now + 29 * 86400000) return "unexpected deadline";
                        trustSnapshot.received -= 16000;
                        render();
                        if (trustedNodesExpiry() !== null || document.querySelector("#trusted-nodes tr"))
                          return "stale report";
                        return text;
                      } finally { trustSnapshot = original; render(); }
                    })()
                    """);
            for (String label : java.util.List.of(
                    "issuer",
                    "Approuvé",
                    "Actif",
                    "Échéance ≤ 30 j",
                    "Révoqué",
                    "Expiré",
                    "Non observé",
                    "Non délivré")) assertTrue(panel.contains(label), panel);
        }
    }

    private static void checkAdminAccess(TrustAdmin admin) throws Exception {
        var link = URI.create(admin.link());
        try (var client = HttpClient.newHttpClient()) {
            var list = HttpRequest.newBuilder(link.resolve("/admin/nodes"));
            assertEquals(
                    403,
                    client.send(list.build(), HttpResponse.BodyHandlers.discarding())
                            .statusCode());
            String auth = "Bearer " + link.getFragment();
            assertEquals(
                    200,
                    client.send(list.header("Authorization", auth).build(), HttpResponse.BodyHandlers.discarding())
                            .statusCode());
            var revoke = HttpRequest.newBuilder(link.resolve("/admin/revoke"))
                    .header("Authorization", auth)
                    .header("Origin", "https://example.org")
                    .POST(HttpRequest.BodyPublishers.ofString("founder\t"))
                    .build();
            assertEquals(
                    403,
                    client.send(revoke, HttpResponse.BodyHandlers.discarding()).statusCode());
        }
    }

    private static java.security.cert.X509Certificate certificate(Path profile) throws Exception {
        try (var in = Files.newInputStream(profile.resolve("member.der"))) {
            return (java.security.cert.X509Certificate)
                    java.security.cert.CertificateFactory.getInstance("X.509").generateCertificate(in);
        }
    }

    @Test
    void managedMemberKeepsMaintenanceAcrossRestarts() throws Exception {
        Path profile = temp.resolve("profile"), data = temp.resolve("data");
        int[] ports = TestPorts.free(3);
        assertEquals(
                ExitCode.OK,
                cli("init", "--host", HOST, "--port", Integer.toString(ports[0]), "--out", profile.toString()));
        var registry = new ClusterTrust(temp.resolve("authority"));
        try (var admin = new TrustAdmin(registry)) {
            assertNotNull(admin.link());
            var config = LegioConfig.builder()
                    .trustedNode(profile)
                    .dataDir(data)
                    .port(ports[1])
                    .bindAddress(HOST)
                    .multicast(false)
                    .banner(false)
                    .partitionCount(17)
                    .joinWait(Duration.ofMillis(100))
                    .build();
            Path slot = data.resolve("trusted-founder");
            try (var member = LegioNode.start(config)) {
                assertEquals("founder", member.localMember().uuid());
                assertEquals(
                        "founder", Files.readString(slot.resolve("node.id")).trim());
                assertThrows(LegioException.class, () -> LegioNode.start(config));
                assertFalse(member.inMaintenance());
            }
            Files.writeString(slot.resolve("maintenance"), "requested");
            try (var member = LegioNode.start(config)) {
                assertTrue(member.inMaintenance());
                assertEquals(
                        io.fginc.legio.MaintenanceStatus.Phase.BLOCKED,
                        member.maintenanceStatus().phase());
            }
        }
    }

    private static LegioConfig config(Path profile, int port, int seed) {
        return LegioConfig.builder()
                .environment(Map.of("LEGIO_TRUST_DIR", profile.toString()))
                .bindAddress(HOST)
                .port(port)
                .portAutoIncrement(false)
                .seeds(HOST + ":" + seed)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .partitionCount(17)
                .joinWait(Duration.ofMillis(300))
                .probeTimeout(Duration.ofMillis(500))
                .suspicionTimeout(Duration.ofSeconds(15))
                .build();
    }

    private static boolean reachable(LegioNode from, LegioNode to) {
        try {
            from.probe(to.localMember()).join();
            return true;
        } catch (RuntimeException unavailable) {
            return false;
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long start = System.nanoTime();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - start > Duration.ofSeconds(20).toNanos()) fail("Membership transition timed out");
            Thread.sleep(100);
        }
    }
}
