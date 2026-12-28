package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.api.LegioException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Real nodes on 127.0.0.1 with TLS and a cluster secret: a secured cluster forms and replicates,
 * and a node with the wrong certificate, the wrong secret or no TLS stays out of it.
 */
class NodeSecurityTest {

    private static final String SECRET = "correct horse battery staple, 32+";
    private static final TestCertificates CERTS = TestCertificates.get();

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "secure-" + UUID.randomUUID();

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void tlsNodesWithTheSecretFormAClusterReplicateAndSurviveACrash() {
        int[] ports = TestPorts.free(3);
        UnaryOperator<LegioConfig.Builder> secure = b -> b.tls(CERTS.tls()).clusterSecret(SECRET);
        LegioNode a = start(ports[0], secure, ports);
        LegioNode b = start(ports[1], secure, ports);
        LegioNode c = start(ports[2], secure, ports);
        awaitMembers(3, a, b, c);

        Map<String, Integer> onA = a.memberMap("orders");
        IntStream.range(0, 300).forEach(i -> onA.put("k" + i, i));
        Map<String, Integer> onC = c.memberMap("orders");
        IntStream.range(0, 300).forEach(i -> assertEquals(i, onC.get("k" + i)));

        a.node().crash();
        awaitMembers(2, b, c);
        Map<String, Integer> onB = b.memberMap("orders");
        assertEquals(300, onB.size());
        IntStream.range(0, 300).forEach(i -> assertEquals(i, onB.get("k" + i)));
    }

    @Test
    void aNodeWithAnotherSecretStaysOutAndIsLoggedOnce() {
        try (LogCounter log = new LogCounter("io.fginc.legio.internal.net.TcpTransport")) {
            int[] ports = TestPorts.free(3);
            UnaryOperator<LegioConfig.Builder> secure = b -> b.tls(CERTS.tls()).clusterSecret(SECRET);
            LegioNode a = start(ports[0], secure, ports[0], ports[1]);
            LegioNode b = start(ports[1], secure, ports[0], ports[1]);
            awaitMembers(2, a, b);

            LegioNode intruder =
                    start(ports[2], x -> x.tls(CERTS.tls()).clusterSecret("not the secret of this cluster"), ports);
            assertStaysOut(intruder, a, b);
            assertTrue(log.refusals() > log.warnings(), "repeated refusals are not warned again: " + log);
            // Each transport warns once per peer address and direction: here at most 4 pairs.
            assertTrue(log.warnings() >= 1 && log.warnings() <= 4, log.toString());
        }
    }

    @Test
    void aNodeWithACertificateTheClusterAuthorityDidNotSignStaysOut() {
        int[] ports = TestPorts.free(3);
        UnaryOperator<LegioConfig.Builder> secure = b -> b.tls(CERTS.tls()).clusterSecret(SECRET);
        LegioNode a = start(ports[0], secure, ports[0], ports[1]);
        LegioNode b = start(ports[1], secure, ports[0], ports[1]);
        awaitMembers(2, a, b);

        Path rogue = CERTS.rogueNode();
        LegioNode intruder = start(
                ports[2],
                x -> x.tls(CERTS.tls(rogue, TlsConfig.PeerVerification.CERTIFICATE_AUTHORITY))
                        .clusterSecret(SECRET),
                ports);
        assertStaysOut(intruder, a, b);
    }

    @Test
    void aPlaintextNodeStaysOutOfATlsCluster() {
        int[] ports = TestPorts.free(3);
        UnaryOperator<LegioConfig.Builder> secure = b -> b.tls(CERTS.tls());
        LegioNode a = start(ports[0], secure, ports[0], ports[1]);
        LegioNode b = start(ports[1], secure, ports[0], ports[1]);
        awaitMembers(2, a, b);

        LegioNode plaintext = start(ports[2], UnaryOperator.identity(), ports);
        assertStaysOut(plaintext, a, b);
    }

    @Test
    void aSecretWithoutTlsAuthenticatesTheNodes() {
        int[] ports = TestPorts.free(3);
        UnaryOperator<LegioConfig.Builder> secret = b -> b.clusterSecret(SECRET);
        LegioNode a = start(ports[0], secret, ports[0], ports[1]);
        LegioNode b = start(ports[1], secret, ports[0], ports[1]);
        awaitMembers(2, a, b);
        a.<String, String>memberMap("m").put("k", "v");
        assertEquals("v", b.<String, String>memberMap("m").get("k"));

        LegioNode noSecret = start(ports[2], UnaryOperator.identity(), ports);
        assertStaysOut(noSecret, a, b);
    }

    @Test
    void theEnvironmentConfiguresTlsAndTheSecret() {
        LegioConfig config = LegioConfig.builder()
                .environment(Map.of(
                        "LEGIO_TLS_KEYSTORE",
                        CERTS.node().toString(),
                        "LEGIO_TLS_KEYSTORE_PASSWORD",
                        new String(TestCertificates.PASSWORD),
                        "LEGIO_TLS_TRUSTSTORE",
                        CERTS.trustStore().toString(),
                        "LEGIO_TLS_TRUSTSTORE_PASSWORD",
                        new String(TestCertificates.PASSWORD),
                        "LEGIO_TLS_PEER_VERIFICATION",
                        "hostname",
                        "LEGIO_CLUSTER_SECRET",
                        SECRET))
                .build();
        assertEquals(CERTS.node(), config.tls().keyStore());
        assertEquals(CERTS.trustStore(), config.tls().trustStore());
        assertEquals(TlsConfig.PeerVerification.HOSTNAME, config.tls().peerVerification());
        assertEquals("HmacSHA256", config.clusterSecret().getAlgorithm());
        config.tls().sslContext();
        assertTrue(!config.tls().toString().contains(new String(TestCertificates.PASSWORD)));

        LegioConfig plain = LegioConfig.builder().environment(Map.of()).build();
        assertNull(plain.tls());
        assertNull(plain.clusterSecret());

        assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder().environment(Map.of("LEGIO_CLUSTER_SECRET", "short")));
        assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder()
                        .environment(Map.of(
                                "LEGIO_TLS_KEYSTORE", CERTS.node().toString(), "LEGIO_TLS_PEER_VERIFICATION", "none")));
    }

    @Test
    void anUnreadableKeyStoreStopsTheNodeWithAClearMessage() {
        int[] ports = TestPorts.free(1);
        TlsConfig wrongPassword = TlsConfig.builder()
                .keyStore(CERTS.node(), "wrong".toCharArray())
                .build();
        LegioException e = assertThrows(LegioException.class, () -> start(ports[0], b -> b.tls(wrongPassword), ports));
        assertTrue(e.getMessage().contains(CERTS.node().toString()), e.getMessage());
        Path absent = Path.of("/nonexistent/node.p12");
        TlsConfig missing =
                TlsConfig.builder().keyStore(absent, TestCertificates.PASSWORD).build();
        e = assertThrows(LegioException.class, () -> start(ports[0], b -> b.tls(missing), ports));
        // The path as the platform writes it: \nonexistent\node.p12 on Windows.
        assertTrue(e.getMessage().contains(absent.toString()), e.getMessage());
    }

    /** The intruder ends up alone; the cluster keeps its members, during several sync periods. */
    private static void assertStaysOut(LegioNode intruder, LegioNode... cluster) {
        awaitMembers(1, intruder);
        long until = System.nanoTime() + Duration.ofMillis(1500).toNanos();
        while (System.nanoTime() < until) {
            assertEquals(1, intruder.members().size(), "intruder joined: " + intruder.members());
            for (LegioNode n : cluster) {
                assertEquals(cluster.length, n.members().size(), "cluster changed: " + n.members());
            }
            sleep(100);
        }
    }

    private LegioNode start(int port, UnaryOperator<LegioConfig.Builder> security, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .joinWait(Duration.ofMillis(200))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : seedPorts) {
            if (seed != port) {
                builder.seeds("127.0.0.1:" + seed);
            }
        }
        LegioNode legio = LegioNode.start(security.apply(builder).build());
        started.add(legio);
        return legio;
    }

    private static void awaitMembers(int count, LegioNode... nodes) {
        await(count + " members", () -> {
            for (LegioNode n : nodes) {
                if (!n.isReady() || n.members().size() != count) {
                    return false;
                }
            }
            return true;
        });
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            sleep(50);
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

    /** Counts the refusal log records of one logger, debug level included, while open. */
    private static final class LogCounter extends Handler implements AutoCloseable {
        private final Logger logger;
        private final Level previous;
        private final AtomicInteger warnings = new AtomicInteger();
        private final AtomicInteger refusals = new AtomicInteger();

        LogCounter(String name) {
            logger = Logger.getLogger(name);
            previous = logger.getLevel();
            logger.setLevel(Level.FINE);
            logger.addHandler(this);
        }

        int warnings() {
            return warnings.get();
        }

        int refusals() {
            return refusals.get();
        }

        @Override
        public void publish(LogRecord record) {
            if (record.getMessage() != null && record.getMessage().startsWith("Connection refused")) {
                refusals.incrementAndGet();
                if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
                    warnings.incrementAndGet();
                }
            }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
            logger.setLevel(previous);
        }

        @Override
        public String toString() {
            return warnings + " warnings, " + refusals + " refusals";
        }
    }
}
