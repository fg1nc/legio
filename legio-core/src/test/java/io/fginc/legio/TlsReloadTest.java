package io.fginc.legio;

import static io.fginc.legio.TestCertificates.PASSWORD;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.api.LegioException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import javax.net.ssl.SSLSocket;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

/** Members that change certificate and authority while they serve. */
class TlsReloadTest {

    private static final Duration ON_REQUEST = Duration.ZERO;
    private static final Duration OFTEN = Duration.ofMillis(100);

    @TempDir
    static Path certificates;

    @TempDir
    Path stores;

    private static TestAuthority former;
    private static TestAuthority next;

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "reload-" + UUID.randomUUID();

    @BeforeAll
    static void authorities() throws IOException {
        former = new TestAuthority(certificates, "former");
        next = new TestAuthority(certificates, "next");
    }

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void aValidReplacementUnderTrafficLosesAndDuplicatesNothing() throws Exception {
        int[] ports = TestPorts.free(3);
        List<LegioNode> nodes = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            install(i, former.issue("old-" + i), TestAuthority.trust(certificates, former));
            nodes.add(start(i, ports, OFTEN));
        }
        awaitMembers(3, nodes);
        Traffic traffic = new Traffic(nodes);
        for (int round = 0; round < 2; round++) {
            for (int i = 0; i < 3; i++) {
                LegioNode node = nodes.get(i);
                long before = node.tlsStatus().orElseThrow().reloads();
                TestAuthority.install(former.issue("new-" + i + "-" + round), keys(i));
                await("reload", () -> node.tlsStatus().orElseThrow().reloads() > before);
                assertEquals("CN=new-" + i + "-" + round, presented(i, ports[i]));
            }
        }
        traffic.stopAndCheck();
        awaitMembers(3, nodes);
        for (LegioNode node : nodes) {
            assertEquals(0, node.tcpStats().orElseThrow().reconnects(), "renewed, never cut");
        }
    }

    /** Trust both, change the certificates, drop the former: at different times, with a restart on the way. */
    @Test
    void theAuthorityChangesMemberByMemberWithARestartInTheMiddle() throws Exception {
        int[] ports = TestPorts.free(3);
        Path both = TestAuthority.trust(certificates, former, next);
        Path nextOnly = TestAuthority.trust(certificates, next);
        List<LegioNode> nodes = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            install(i, former.issue("former-" + i), TestAuthority.trust(certificates, former));
            nodes.add(start(i, ports, i == 0 ? OFTEN : ON_REQUEST));
        }
        awaitMembers(3, nodes);
        Traffic traffic = new Traffic(nodes.subList(0, 2));

        TestAuthority.install(both, trust(0));
        LegioNode a = nodes.get(0);
        await("trust of both", () -> a.tlsStatus().orElseThrow().reloads() == 1);
        for (int i = 1; i < 3; i++) {
            TestAuthority.install(both, trust(i));
            nodes.get(i).reloadTls();
        }

        // Member 0 has its new certificate, member 1 its former one, member 2 restarts with its new one.
        TestAuthority.install(next.issue("next-0"), keys(0));
        await("new certificate", () -> a.tlsStatus().orElseThrow().reloads() == 2);
        nodes.get(2).shutdown();
        awaitMembers(2, nodes.subList(0, 2));
        TestAuthority.install(next.issue("next-2"), keys(2));
        nodes.set(2, start(2, ports, ON_REQUEST));
        awaitMembers(3, nodes);
        TestAuthority.install(next.issue("next-1"), keys(1));
        nodes.get(1).reloadTls();

        for (int i = 2; i >= 0; i--) {
            TestAuthority.install(nextOnly, trust(i));
            nodes.get(i).reloadTls();
        }
        long[] links = links(nodes);
        // The former authority is gone everywhere: each link opened from now on uses new certificates only.
        nodes.forEach(LegioNode::reloadTls);
        await("renewal of every link", () -> {
            long[] now = links(nodes);
            for (int i = 0; i < now.length; i++) {
                if (now[i] <= links[i]) return false;
            }
            return true;
        });
        traffic.stopAndCheck();
        awaitMembers(3, nodes);
        for (int i = 0; i < 3; i++) {
            assertEquals("CN=next-" + i, presented(i, ports[i]));
            assertNull(nodes.get(i).tlsStatus().orElseThrow().failure());
        }

        // A member that kept its former certificate no longer joins.
        install(3, former.issue("late"), both);
        int[] four = {ports[0], ports[1], ports[2], TestPorts.free(1)[0]};
        LegioNode late = start(3, four, ON_REQUEST);
        sleep(1000);
        assertEquals(1, late.members().size());
        assertEquals(3, a.members().size());
    }

    @Test
    void aRefusedReplacementChangesNothingForTheCluster() throws Exception {
        int[] ports = TestPorts.free(2);
        List<LegioNode> nodes = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            install(i, former.issue("sound-" + i), TestAuthority.trust(certificates, former));
            nodes.add(start(i, ports, OFTEN));
        }
        awaitMembers(2, nodes);
        Traffic traffic = new Traffic(nodes);
        LegioNode a = nodes.get(0);
        for (Path bad : List.of(
                former.issue("expired", "-10d", 5),
                TestAuthority.mismatched(certificates, former.issue("x"), former.issue("y")),
                next.issue("stranger"))) {
            long before = a.tlsStatus().orElseThrow().failures();
            TestAuthority.install(bad, keys(0));
            await("refusal", () -> a.tlsStatus().orElseThrow().failures() > before);
            LegioException e = assertThrows(LegioException.class, a::reloadTls);
            assertEquals(e.getMessage(), a.tlsStatus().orElseThrow().failure());
            assertEquals("CN=sound-0", presented(1, ports[0]));
        }
        traffic.stopAndCheck();
        awaitMembers(2, nodes);
        assertEquals(0, a.tlsStatus().orElseThrow().reloads());
    }

    /** Replacements one after the other while large entries are written and copied. */
    @Test
    void repeatedReloadsOnALoadedClusterKeepEveryEntry() throws Exception {
        int[] ports = TestPorts.free(3);
        List<LegioNode> nodes = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            install(i, former.issue("loaded-" + i), TestAuthority.trust(certificates, former));
            nodes.add(start(i, ports, ON_REQUEST));
        }
        awaitMembers(3, nodes);
        AtomicBoolean stop = new AtomicBoolean();
        List<CompletableFuture<Integer>> writers = new ArrayList<>();
        for (int w = 0; w < 6; w++) {
            LegioMap<String, byte[]> map = nodes.get(w % 3).memberMap("large");
            int writer = w;
            writers.add(CompletableFuture.supplyAsync(
                    () -> {
                        int i = 0;
                        for (; !stop.get(); i++) {
                            byte[] value = new byte[64 << 10];
                            value[0] = (byte) i;
                            map.put(writer + "-" + i % 200, value);
                            assertEquals((byte) i, map.get(writer + "-" + i % 200)[0]);
                        }
                        return i;
                    },
                    task -> Thread.ofPlatform().start(task)));
        }
        Path[] pair = {former.issue("even"), former.issue("odd")};
        for (int round = 0; round < 40; round++) {
            TestAuthority.install(pair[round % 2], keys(round % 3));
            nodes.get(round % 3).reloadTls();
            sleep(25);
        }
        stop.set(true);
        for (int w = 0; w < 6; w++) {
            int written = writers.get(w).get(30, TimeUnit.SECONDS);
            assertTrue(written > 0);
            LegioMap<String, byte[]> elsewhere = nodes.get((w + 1) % 3).memberMap("large");
            for (int i = Math.max(0, written - 200); i < written; i++) {
                assertEquals((byte) i, elsewhere.get(w + "-" + i % 200)[0]);
            }
        }
        for (LegioNode node : nodes) {
            assertTrue(node.tlsStatus().orElseThrow().reloads() > 5);
            assertEquals(0, node.tcpStats().orElseThrow().reconnects());
        }
        awaitMembers(3, nodes);
    }

    @Test
    void anApplicationSuppliesNewStoresAndAMemberWithoutTlsRefusesThem() throws Exception {
        int[] ports = TestPorts.free(1);
        install(0, former.issue("application"), TestAuthority.trust(certificates, former));
        LegioNode node = start(0, ports, ON_REQUEST);
        assertEquals("CN=application", presented(0, ports[0]));
        TlsConfig.Builder supplied =
                TlsConfig.builder().keyStore(former.issue("supplied"), PASSWORD).trustStore(trust(0), PASSWORD);
        node.reloadTls(supplied.build());
        assertEquals("CN=supplied", presented(0, ports[0]));
        assertThrows(
                LegioException.class,
                () -> node.reloadTls(supplied.peerVerification(TlsConfig.PeerVerification.HOSTNAME)
                        .build()));

        LegioNode plain = LegioNode.start(LegioConfig.builder()
                .clusterName("plain-" + cluster)
                .bindAddress("127.0.0.1")
                .port(TestPorts.free(1)[0])
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build());
        started.add(plain);
        assertTrue(plain.tlsStatus().isEmpty());
        assertThrows(LegioException.class, plain::reloadTls);
        assertThrows(LegioException.class, () -> plain.reloadTls(supplied.build()));
    }

    /** One Secret of cert-manager for two members, beside a member that has PKCS12 stores. */
    @Test
    @DisabledOnOs(
            value = OS.WINDOWS,
            disabledReason =
                    "Windows cannot replace a link to a directory in one step, as Kubernetes does for a Secret")
    void aMountedPemSecretIsReplacedUnderTraffic() throws Exception {
        int[] ports = TestPorts.free(3);
        Path secret = Files.createDirectories(stores.resolve("secret"));
        Path trusted = TestAuthority.trust(certificates, former);
        TestPem.Trio.of(former.issue("secret-1", "-0d", 90, "-keyalg RSA -keysize 2048"), trusted)
                .mount(secret);
        install(2, former.issue("store"), trusted);
        TlsConfig pem = TestPem.config(secret).reloadInterval(OFTEN).build();
        List<LegioNode> nodes = List.of(start(0, ports, pem), start(1, ports, pem), start(2, ports, ON_REQUEST));
        awaitMembers(3, nodes);
        Traffic traffic = new Traffic(nodes);
        long[] links = links(nodes.subList(0, 2));

        TestPem.Trio.of(former.issue("secret-2", "-0d", 90, "-keyalg RSA -keysize 2048"), trusted)
                .mount(secret);
        await(
                "new certificate",
                () -> nodes.subList(0, 2).stream()
                        .allMatch(n -> n.tlsStatus().orElseThrow().reloads() == 1));
        await("renewal of the links", () -> {
            long[] now = links(nodes.subList(0, 2));
            return now[0] > links[0] && now[1] > links[1];
        });
        traffic.stopAndCheck();
        awaitMembers(3, nodes);
        assertEquals("CN=secret-2", presented(2, ports[0]));
        assertEquals("CN=secret-2", presented(2, ports[1]));
        assertEquals("CN=store", presented(2, ports[2]));
    }

    @Test
    void theIntervalComesFromTheEnvironment() {
        java.util.Map<String, String> env = java.util.Map.of("LEGIO_TLS_KEYSTORE", "node.p12");
        assertEquals(Duration.ofMinutes(1), TlsConfig.fromEnvironment(env).reloadInterval());
        env = java.util.Map.of("LEGIO_TLS_KEYSTORE", "node.p12", "LEGIO_TLS_RELOAD_INTERVAL_MS", "0");
        assertEquals(Duration.ZERO, TlsConfig.fromEnvironment(env).reloadInterval());
        for (String wrong : List.of("-1", "1m")) {
            var refused = java.util.Map.of("LEGIO_TLS_KEYSTORE", "node.p12", "LEGIO_TLS_RELOAD_INTERVAL_MS", wrong);
            String message = assertThrows(IllegalArgumentException.class, () -> TlsConfig.fromEnvironment(refused))
                    .getMessage();
            assertTrue(message.contains("LEGIO_TLS_RELOAD_INTERVAL_MS"), message);
        }
    }

    /** Increments from every member: a lost one leaves a total too low, a repeated one too high. */
    private static final class Traffic {
        private final AtomicBoolean stop = new AtomicBoolean();
        private final AtomicInteger done = new AtomicInteger();
        private final List<CompletableFuture<Void>> callers = new ArrayList<>();
        private final LegioNode reader;
        private final int before;

        Traffic(List<LegioNode> nodes) {
            reader = nodes.get(0);
            before = total();
            for (int t = 0; t < 6; t++) {
                LegioMap<String, Integer> map = nodes.get(t % nodes.size()).memberMap("counts");
                callers.add(CompletableFuture.runAsync(
                        () -> {
                            for (int i = 0; !stop.get(); i++) {
                                map.merge("k" + i % 50, 1, Integer::sum);
                                done.incrementAndGet();
                            }
                        },
                        task -> Thread.ofPlatform().start(task)));
            }
        }

        void stopAndCheck() throws Exception {
            stop.set(true);
            for (CompletableFuture<Void> caller : callers) caller.get(30, TimeUnit.SECONDS);
            assertTrue(done.get() > 100, "traffic really ran: " + done);
            assertEquals(done.get(), total() - before);
        }

        private int total() {
            LegioMap<String, Integer> map = reader.memberMap("counts");
            int total = 0;
            for (int i = 0; i < 50; i++) total += map.getOrDefault("k" + i, 0);
            return total;
        }
    }

    /** The sequence number of each member's own link to each other one. */
    private static long[] links(List<LegioNode> nodes) {
        List<Long> links = new ArrayList<>();
        for (LegioNode from : nodes) {
            for (LegioNode to : nodes) {
                if (from == to) continue;
                try {
                    links.add(from.tcpLink(
                                    from.localMember().uuid(),
                                    generation(from, from),
                                    to.localMember().uuid(),
                                    generation(from, to))
                            .get(5, TimeUnit.SECONDS)
                            .connection());
                } catch (Exception e) {
                    fail(e);
                }
            }
        }
        return links.stream().mapToLong(Long::longValue).toArray();
    }

    private static long generation(LegioNode view, LegioNode of) {
        return view.info().members().stream()
                .filter(m -> m.member().uuid().equals(of.localMember().uuid()))
                .findFirst()
                .orElseThrow()
                .generation();
    }

    /** The certificate the port shows to a client that trusts both authorities. */
    private String presented(int client, int port) throws IOException {
        TlsConfig config = TlsConfig.builder()
                .keyStore(keys(client), PASSWORD)
                .trustStore(TestAuthority.trust(certificates, former, next), PASSWORD)
                .build();
        try (SSLSocket socket =
                (SSLSocket) config.sslContext().getSocketFactory().createSocket("127.0.0.1", port)) {
            socket.startHandshake();
            return socket.getSession().getPeerPrincipal().getName();
        }
    }

    private Path keys(int member) {
        return stores.resolve(member + "/keystore.p12");
    }

    private Path trust(int member) {
        return stores.resolve(member + "/truststore.p12");
    }

    private void install(int member, Path keys, Path trust) throws IOException {
        Files.createDirectories(stores.resolve("" + member));
        TestAuthority.install(keys, keys(member));
        TestAuthority.install(trust, trust(member));
    }

    private LegioNode start(int member, int[] ports, Duration interval) {
        return start(
                member,
                ports,
                TlsConfig.builder()
                        .keyStore(keys(member), PASSWORD)
                        .trustStore(trust(member), PASSWORD)
                        .reloadInterval(interval)
                        .build());
    }

    private LegioNode start(int member, int[] ports, TlsConfig tls) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(ports[member])
                .portAutoIncrement(false)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .clusterSecret("correct horse battery staple, 32+")
                .tls(tls)
                .syncInterval(Duration.ofMillis(300))
                .joinWait(Duration.ofMillis(200));
        for (int port : ports) {
            if (port != ports[member]) builder.seeds("127.0.0.1:" + port);
        }
        LegioNode node = LegioNode.start(builder.build());
        started.add(node);
        return node;
    }

    private static void awaitMembers(int count, List<LegioNode> nodes) {
        await(
                count + " members",
                () -> nodes.stream().allMatch(n -> n.isReady() && n.members().size() == count));
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) return;
            sleep(20);
        }
        fail("Timed out waiting for " + what);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail("interrupted");
        }
    }
}
