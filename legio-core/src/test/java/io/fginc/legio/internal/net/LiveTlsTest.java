package io.fginc.legio.internal.net;

import static io.fginc.legio.TestCertificates.PASSWORD;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TestAuthority;
import io.fginc.legio.TestPorts;
import io.fginc.legio.TlsConfig;
import io.fginc.legio.TlsMaterial;
import io.fginc.legio.api.LegioException;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import javax.net.ssl.SSLSocket;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

/** What a replacement must be to be used, and what a refused one leaves behind. */
class LiveTlsTest {

    @TempDir
    static Path certificates;

    @TempDir
    Path live;

    private static TestAuthority authority;
    private static TestAuthority other;
    private static Path first;
    private static Path second;

    private final List<String> warnings = new CopyOnWriteArrayList<>();
    private final Logger logger = Logger.getLogger(LiveTls.class.getName());
    private final Handler handler = new Handler() {
        @Override
        public void publish(LogRecord r) {
            if (r.getLevel().intValue() >= Level.WARNING.intValue()) warnings.add(r.getMessage());
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
    };
    private Path keys;
    private Path trust;

    @BeforeAll
    static void issue() throws IOException {
        authority = new TestAuthority(certificates, "one");
        other = new TestAuthority(certificates, "two");
        first = authority.issue("first");
        second = authority.issue("second");
    }

    @BeforeEach
    void open() throws IOException {
        logger.addHandler(handler);
        keys = live.resolve("keystore.p12");
        trust = live.resolve("truststore.p12");
        TestAuthority.install(first, keys);
        TestAuthority.install(TestAuthority.trust(certificates, authority), trust);
    }

    @AfterEach
    void close() {
        logger.removeHandler(handler);
    }

    private TlsConfig config() {
        return TlsConfig.builder()
                .keyStore(keys, PASSWORD)
                .trustStore(trust, PASSWORD)
                .build();
    }

    private LiveTls tls() {
        return new LiveTls("the test", true, config(), InstantSource.system());
    }

    /** The certificate a new connection to a server using {@code tls} is shown. */
    private static String presented(LiveTls tls) throws Exception {
        try (var server = tls.context()
                .getServerSocketFactory()
                .createServerSocket(TestPorts.one(), 1, InetAddress.getLoopbackAddress())) {
            Thread.ofVirtual().start(() -> {
                try (var accepted = server.accept()) {
                    accepted.getInputStream().read();
                } catch (IOException e) {
                    // the client reports it
                }
            });
            try (var client = (SSLSocket)
                    tls.context().getSocketFactory().createSocket(server.getInetAddress(), server.getLocalPort())) {
                client.startHandshake();
                return client.getSession().getPeerPrincipal().getName();
            }
        }
    }

    @Test
    void aKeyStoreWhoseKeyIsNotTheCertificatesStopsTheStart() throws Exception {
        TestAuthority.install(TestAuthority.mismatched(live, first, second), keys);
        String refusal = assertThrows(LegioException.class, this::tls).getMessage();
        assertTrue(refusal.contains("does not match its private key"), refusal);
    }

    @Test
    void anExpiredCertificateDoesNotStopTheStart() throws Exception {
        TestAuthority.install(authority.issue("late", "-10d", 5), keys);
        assertNotNull(tls().context());
    }

    @Test
    void aValidReplacementServesTheNextSocketsAndUnchangedFilesDoNothing() throws Exception {
        LiveTls tls = tls();
        assertFalse(tls.reload());
        assertEquals("CN=first", presented(tls));
        TestAuthority.install(second, keys);
        assertTrue(tls.reload());
        assertFalse(tls.reload());
        assertEquals("CN=second", presented(tls));
        assertEquals(1, tls.status().reloads());
        assertEquals(List.of(), warnings);
    }

    @Test
    void everyInvalidReplacementKeepsTheMaterialAndIsLoggedOnceWithoutThePassword() throws Exception {
        byte[] whole = Files.readAllBytes(second);
        Path half = certificates.resolve("half.p12");
        Files.write(half, Arrays.copyOf(whole, whole.length / 2));
        Path empty = certificates.resolve("empty.p12");
        Files.write(empty, new byte[0]);
        Path garbage = certificates.resolve("garbage.p12");
        Files.writeString(garbage, "-----BEGIN CERTIFICATE-----");
        refused(half, "Cannot read the TLS key store");
        refused(empty, "Cannot read the TLS key store");
        refused(garbage, "Cannot read the TLS key store");
        refused(TestAuthority.mismatched(certificates, first, second), "does not match its private key");
        refused(authority.issue("past", "-10d", 5), "not now");
        refused(authority.issue("future", "+5d", 90), "not now");
        refused(other.issue("stranger"), "is not accepted by the trust store");
        refused(TestAuthority.trust(certificates, authority), "holds no private key");
    }

    private void refused(Path replacement, String reason) throws Exception {
        TestAuthority.install(first, keys);
        LiveTls tls = tls();
        warnings.clear();
        TestAuthority.install(replacement, keys);
        LegioException e = assertThrows(LegioException.class, tls::reload);
        assertThrows(LegioException.class, tls::reload);
        assertTrue(e.getMessage().contains(reason), e.getMessage());
        assertEquals(1, warnings.size(), warnings.toString());
        assertTrue(warnings.getFirst().contains(reason), warnings.toString());
        assertFalse(warnings.getFirst().contains(new String(PASSWORD)));
        assertEquals(e.getMessage(), tls.status().failure());
        assertEquals(1, tls.status().failures());
        assertEquals(0, tls.status().reloads());
        assertEquals("CN=first", presented(tls));

        TestAuthority.install(second, keys);
        assertTrue(tls.reload(), "good files are used after bad ones");
        assertEquals("CN=second", presented(tls));
        assertNull(tls.status().failure());
    }

    @Test
    void aMissingFileOrAnotherPasswordIsRefusedAndTheOldFilesClearTheFailure() throws Exception {
        LiveTls tls = tls();
        Files.delete(keys);
        assertThrows(LegioException.class, tls::reload);
        assertNotNull(tls.status().failure());
        TestAuthority.install(first, keys);
        assertFalse(tls.reload());
        assertNull(tls.status().failure());

        TlsConfig wrong = TlsConfig.builder()
                .keyStore(second, "not-the-password".toCharArray())
                .trustStore(trust, PASSWORD)
                .build();
        LegioException e = assertThrows(LegioException.class, () -> tls.reload(wrong));
        assertTrue(e.getMessage().contains("password was incorrect"), e.getMessage());
        assertFalse(e.getMessage().contains("not-the-password"));
        assertFalse(tls.reload(), "the configuration in use is still the first one");
        assertNull(tls.status().failure());
    }

    @Test
    void trustAloneCanChange() throws Exception {
        LiveTls tls = tls();
        TestAuthority.install(TestAuthority.trust(certificates, authority, other), trust);
        assertTrue(tls.reload());
        TestAuthority.install(TestAuthority.trust(certificates, other), trust);
        LegioException e = assertThrows(LegioException.class, tls::reload);
        assertTrue(e.getMessage().contains("is not accepted by the trust store"), e.getMessage());
    }

    /** Stores behind a directory link that changes, as Kubernetes mounts a Secret. */
    @Test
    @DisabledOnOs(
            value = OS.WINDOWS,
            disabledReason =
                    "Windows cannot replace a link to a directory in one step, as Kubernetes does for a Secret")
    void filesBehindASymbolicLinkAreNeverReadAsAMixOfTwoVersions() throws Exception {
        Path[][] versions = {
            {first, TestAuthority.trust(certificates, authority)},
            {other.issue("b"), TestAuthority.trust(certificates, other)}
        };
        Path data = live.resolve("..data");
        Files.createSymbolicLink(data, version(versions[0], 0));
        TlsConfig config = TlsConfig.builder()
                .keyStore(data.resolve("keystore.p12"), PASSWORD)
                .trustStore(data.resolve("truststore.p12"), PASSWORD)
                .build();
        AtomicBoolean stop = new AtomicBoolean();
        AtomicReference<Throwable> failed = new AtomicReference<>();
        Thread swaps = Thread.ofPlatform().start(() -> {
            try {
                for (int i = 1; !stop.get(); i++) {
                    Path next = live.resolve("..next");
                    Files.createSymbolicLink(next, version(versions[i % 2], i));
                    Files.move(next, data, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                    Thread.sleep(0, 200_000);
                }
            } catch (IOException | InterruptedException e) {
                failed.set(e);
            }
        });
        int read = 0;
        try {
            for (int i = 0; i < 300; i++) {
                TlsMaterial material;
                try {
                    material = config.load(null);
                } catch (LegioException busy) {
                    assertTrue(busy.getMessage().contains("change while they are read"), busy.getMessage());
                    continue;
                }
                material.check(true); // refuses a key store of one version with the trust store of the other
                read++;
            }
        } finally {
            stop.set(true);
            swaps.join();
        }
        assertNull(failed.get());
        assertTrue(read > 0);
    }

    /** A directory with these two stores; the number after their content, never read, makes each version unique. */
    private Path version(Path[] stores, int number) throws IOException {
        Path dir = Files.createDirectory(live.resolve("version-" + number));
        for (int i = 0; i < 2; i++) {
            Path copy = dir.resolve(i == 0 ? "keystore.p12" : "truststore.p12");
            Files.copy(stores[i], copy);
            Files.writeString(copy, "version " + number, StandardOpenOption.APPEND);
        }
        return dir;
    }

    @Test
    void expiryIsWarnedByStagesAndNotAtEveryCheck() throws Exception {
        AtomicReference<Instant> now = new AtomicReference<>(Instant.now());
        LiveTls tls = new LiveTls("the test", true, config(), now::get);
        Instant end = tls.status().expires();
        assertEquals(List.of(), warnings);
        for (Duration left : List.of(Duration.ofDays(17), Duration.ofDays(4), Duration.ofSeconds(-1))) {
            now.set(end.minus(left));
            for (int i = 0; i < 5; i++) tls.warnBeforeExpiry();
        }
        assertEquals(3, warnings.size(), warnings.toString());
        assertTrue(warnings.get(0).contains("expires on " + end), warnings.toString());
        assertTrue(warnings.get(2).contains("expired on " + end), warnings.toString());
    }
}
