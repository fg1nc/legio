package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TestPem.Trio;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.net.LiveTls;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.InstantSource;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** PEM files instead of the PKCS12 stores: what is read, and what is refused without showing the key. */
class TlsPemTest {

    @TempDir
    static Path certificates;

    @TempDir
    Path live;

    private static TestAuthority authority;
    private static TestAuthority other;
    private static Path trust;
    private static Path first;
    private static Path second;

    @BeforeAll
    static void issue() throws IOException {
        authority = new TestAuthority(certificates, "one");
        other = new TestAuthority(certificates, "two");
        trust = TestAuthority.trust(certificates, authority);
        first = authority.issue("first");
        second = authority.issue("second");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "-keyalg RSA -keysize 2048",
                "-keyalg RSA -keysize 4096",
                "-keyalg EC -groupname secp256r1",
                "-keyalg EC -groupname secp384r1",
                "-keyalg EC -groupname secp521r1"
            })
    void bothKeyFormatsOfRsaAndEcServeMutualTls(String algorithm) throws Exception {
        Path keys = authority.issue("node", "-0d", 90, algorithm);
        for (String key : new String[] {TestPem.pkcs8(keys), TestPem.traditional(keys)}) {
            new Trio(TestPem.certificate(keys), key, TestPem.authorities(trust)).write(live);
            TlsMaterial material = TestPem.config(live).build().load(null);
            material.check(true);
            assertEquals(
                    "CN=node",
                    handshake(material.context(), material.context()),
                    key.lines().findFirst().get());
        }
    }

    @Test
    void anEd25519KeyIsReadAsPkcs8() throws Exception {
        Path keys = authority.issue("node", "-0d", 90, "-keyalg Ed25519");
        new Trio(TestPem.certificate(keys), TestPem.pkcs8(keys), TestPem.authorities(trust)).write(live);
        TlsMaterial material = TestPem.config(live).build().load(null);
        material.check(true);
        assertEquals("CN=node", handshake(material.context(), material.context()));
    }

    @Test
    void aChainIsSentAndSeveralAuthoritiesAreTrusted() throws Exception {
        TestAuthority intermediate = new TestAuthority(certificates, "intermediate", authority);
        Trio chain = Trio.of(intermediate.issue("behind"), TestAuthority.trust(certificates, authority, other));
        assertEquals(2, chain.certificate().split("BEGIN CERTIFICATE").length - 1);
        assertEquals(2, chain.authorities().split("BEGIN CERTIFICATE").length - 1);
        chain.write(live);
        TlsMaterial material = TestPem.config(live).build().load(null);
        material.check(true);

        // A peer with PKCS12 stores, signed by the second root, that never saw the intermediate.
        SSLContext peer = TlsConfig.builder()
                .keyStore(other.issue("peer"), TestCertificates.PASSWORD)
                .trustStore(trust, TestCertificates.PASSWORD)
                .build()
                .sslContext();
        assertEquals("CN=behind", handshake(material.context(), peer));
        assertEquals("CN=peer", handshake(peer, material.context()));
    }

    @Test
    void textAroundTheBlocksAndACombinedFileAreAccepted() throws Exception {
        Trio trio = Trio.of(first, trust);
        String all = "Bag Attributes\r\n  friendlyName: node\r\n"
                + (TestPem.block("EC PARAMETERS", new byte[] {6, 1, 0}) + trio.key() + "\n" + trio.certificate())
                        .replace("\n", "\r\n");
        new Trio(all, all, "# the authority\n" + trio.authorities()).write(live);
        TestPem.config(live).build().load(null).check(true);
    }

    @Test
    void everyInvalidReplacementKeepsTheMaterialAndNeverShowsTheKey() throws Exception {
        Trio good = Trio.of(first, trust);
        Trio next = Trio.of(second, trust);
        Path rsa = authority.issue("rsa", "-0d", 90, "-keyalg RSA -keysize 2048");
        Path curve = authority.issue("curve", "-0d", 90, "-keyalg EC -groupname secp384r1");
        String key = next.key();
        String ca = next.authorities();

        refused(good, new Trio(next.certificate(), good.key(), ca), "does not match its private key");
        refused(good, new Trio(good.certificate(), key, ca), "does not match its private key");
        refused(good, new Trio(next.certificate(), TestPem.pkcs8(rsa), ca), "not a private key for the EC key");
        refused(good, new Trio(next.certificate(), TestPem.traditional(rsa), ca), "not a private key for the EC key");
        refused(good, new Trio(TestPem.certificate(rsa), key, ca), "not a private key for the RSA key");
        for (String wrongCurve : new String[] {TestPem.pkcs8(curve), TestPem.traditional(curve)}) {
            refused(good, new Trio(next.certificate(), wrongCurve, ca), "private key");
        }
        refused(
                good,
                new Trio(next.certificate(), key.substring(0, key.length() / 2), ca),
                "tls.key: a PEM block is cut");
        refused(good, new Trio(next.certificate(), "", ca), "must hold one PEM private key, not 0");
        refused(good, new Trio(next.certificate(), key + good.key(), ca), "must hold one PEM private key, not 2");
        refused(good, new Trio(next.certificate(), key.replaceFirst("M", "*"), ca), "tls.key: a PEM block is damaged");
        String encrypted = key.replace("-----\nM", "-----\nProc-Type: 4,ENCRYPTED\nDEK-Info: AES-256-CBC,00\n\nM");
        refused(good, new Trio(next.certificate(), encrypted, ca), "encrypted PEM keys are not supported");
        encrypted = TestPem.pkcs8(second).replace(" PRIVATE KEY", " ENCRYPTED PRIVATE KEY");
        refused(good, new Trio(next.certificate(), encrypted, ca), "encrypted PEM keys are not supported");
        String unknown = key.replace("EC PRIVATE", "OPENSSH PRIVATE");
        refused(good, new Trio(next.certificate(), unknown, ca), "a OPENSSH PRIVATE KEY is not supported");

        refused(good, new Trio(key, key, ca), "tls.crt: it holds no PEM certificate");
        String half = next.certificate().substring(0, 300);
        refused(good, new Trio(half, key, ca), "tls.crt: a PEM block is cut short");
        refused(
                good,
                new Trio(TestPem.block("CERTIFICATE", new byte[40]), key, ca),
                "certificate 1 is not valid X.509");
        refused(good, new Trio(next.certificate(), key, ""), "ca.crt: it holds no PEM certificate");
        refused(good, new Trio(next.certificate(), key, ca + half), "ca.crt: a PEM block is cut short");

        refused(good, Trio.of(authority.issue("past", "-10d", 5), trust), "not now");
        refused(good, Trio.of(authority.issue("future", "+5d", 90), trust), "not now");
        refused(good, Trio.of(other.issue("stranger"), trust), "is not accepted by the trust store");
    }

    private void refused(Trio good, Trio replacement, String reason) throws Exception {
        good.write(live);
        LiveTls tls = new LiveTls("the test", true, TestPem.config(live).build(), InstantSource.system());
        replacement.write(live);
        LegioException e = assertThrows(LegioException.class, tls::reload);
        assertTrue(e.getMessage().contains(reason), e.getMessage());
        StringWriter trace = new StringWriter();
        e.printStackTrace(new PrintWriter(trace, true));
        for (String line : replacement.key().lines().toList()) {
            if (line.length() > 20 && !line.contains(" ")) {
                assertFalse(trace.toString().contains(line.substring(0, 20)), "the key is shown");
            }
        }
        assertEquals(e.getMessage(), tls.status().failure());
        assertEquals("CN=first", handshake(tls.context(), tls.context()));

        Trio.of(second, trust).write(live);
        assertTrue(tls.reload());
        assertNull(tls.status().failure());
        assertEquals("CN=second", handshake(tls.context(), tls.context()));
    }

    /** Files copied one by one: refused until the last one is there. */
    @Test
    void aTrioReplacedFileByFileIsUsedOnceComplete() throws Exception {
        Trio.of(first, trust).write(live);
        LiveTls tls = new LiveTls("the test", true, TestPem.config(live).build(), InstantSource.system());
        Trio next = Trio.of(other.issue("next"), TestAuthority.trust(certificates, other));
        Files.writeString(live.resolve("tls.crt"), next.certificate());
        assertThrows(LegioException.class, tls::reload);
        Files.writeString(live.resolve("tls.key"), next.key());
        assertThrows(LegioException.class, tls::reload);
        assertEquals("CN=first", handshake(tls.context(), tls.context()));
        Files.writeString(live.resolve("ca.crt"), next.authorities());
        assertTrue(tls.reload());
        assertEquals("CN=next", handshake(tls.context(), tls.context()));
        assertFalse(tls.reload());
    }

    @Test
    @DisabledOnOs(
            value = OS.WINDOWS,
            disabledReason =
                    "Windows cannot replace a link to a directory in one step, as Kubernetes does for a Secret")
    void aSecretThatChangesWhileItIsReadIsNeverAMixOfTwoVersions() throws Exception {
        Trio a = Trio.of(first, trust);
        Trio b = Trio.of(other.issue("b"), TestAuthority.trust(certificates, other));
        a.mount(live);
        TlsConfig config = TestPem.config(live).build();
        AtomicBoolean stop = new AtomicBoolean();
        AtomicReference<Throwable> failed = new AtomicReference<>();
        Thread swaps = Thread.ofPlatform().start(() -> {
            try {
                for (int i = 0; !stop.get(); i++) {
                    // Never the same contents twice, as with real replacements.
                    String version = "version " + i + "\n";
                    Trio next = i % 2 == 0 ? b : a;
                    new Trio(version + next.certificate(), version + next.key(), version + next.authorities())
                            .mount(live);
                }
            } catch (IOException e) {
                failed.set(e);
            }
        });
        int read = 0;
        try {
            for (int i = 0; i < 100; i++) {
                TlsMaterial material;
                try {
                    material = config.load(null);
                } catch (LegioException busy) {
                    assertTrue(busy.getMessage().contains("change while they are read"), busy.getMessage());
                    continue;
                }
                material.check(true);
                read++;
            }
        } finally {
            stop.set(true);
            swaps.join();
        }
        assertNull(failed.get());
        assertTrue(read > 0);
    }

    @Test
    void theVariablesNameOneFormCompletely() throws Exception {
        Trio.of(first, trust).write(live);
        Map<String, String> pem = Map.of(
                "LEGIO_TLS_CERTIFICATE", live.resolve("tls.crt").toString(),
                "LEGIO_TLS_PRIVATE_KEY", live.resolve("tls.key").toString(),
                "LEGIO_TLS_CA", live.resolve("ca.crt").toString(),
                "LEGIO_TLS_PEER_VERIFICATION", "hostname");
        TlsConfig config = LegioConfig.builder().environment(pem).build().tls();
        config.load(null).check(true);
        assertEquals(TlsConfig.PeerVerification.HOSTNAME, config.peerVerification());

        for (String name : pem.keySet()) {
            if (name.equals("LEGIO_TLS_PEER_VERIFICATION")) continue;
            Map<String, String> without = new HashMap<>(pem);
            without.remove(name);
            assertRefused(without, name);
            Map<String, String> content = new HashMap<>(pem);
            content.put(name, TestPem.pkcs8(first));
            String message = assertRefused(content, name + " must be the path");
            assertFalse(message.contains("BEGIN"), message);
        }
        for (String name : new String[] {"KEYSTORE", "KEYSTORE_PASSWORD", "TRUSTSTORE", "TRUSTSTORE_PASSWORD"}) {
            Map<String, String> both = new HashMap<>(pem);
            both.put("LEGIO_TLS_" + name, "test-only");
            assertFalse(assertRefused(both, "LEGIO_TLS_" + name).contains("test-only"));
        }
    }

    private static String assertRefused(Map<String, String> env, String reason) {
        String message = assertThrows(
                        IllegalArgumentException.class,
                        () -> LegioConfig.builder().environment(env))
                .getMessage();
        assertTrue(message.contains(reason), message);
        return message;
    }

    @Test
    void theBuilderTakesOneFormAndMembersNeedAuthorities() {
        Path file = Path.of("x");
        TlsConfig.Builder both = TlsConfig.builder().pem(file, file, file).keyStore(file, new char[0]);
        assertThrows(IllegalArgumentException.class, both::build);
        TlsConfig server = TlsConfig.builder().pem(file, file, null).build();
        assertThrows(IllegalArgumentException.class, () -> LegioConfig.builder().tls(server));
        assertThrows(IllegalArgumentException.class, () -> TlsConfig.builder().build());
    }

    /** Mutual TLS between two members; the name the server shows. */
    private static String handshake(SSLContext server, SSLContext client) throws Exception {
        try (var listener = (SSLServerSocket) server.getServerSocketFactory()
                .createServerSocket(TestPorts.one(), 1, InetAddress.getLoopbackAddress())) {
            listener.setNeedClientAuth(true);
            Thread.ofVirtual().start(() -> {
                try (var socket = listener.accept()) {
                    socket.getOutputStream().write(1);
                } catch (IOException e) {
                    // the client sees it
                }
            });
            try (var socket = (SSLSocket)
                    client.getSocketFactory().createSocket(listener.getInetAddress(), listener.getLocalPort())) {
                assertEquals(1, socket.getInputStream().read());
                return socket.getSession().getPeerPrincipal().getName();
            }
        }
    }
}
