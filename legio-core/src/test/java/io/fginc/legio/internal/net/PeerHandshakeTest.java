package io.fginc.legio.internal.net;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TestCertificates;
import io.fginc.legio.TestPorts;
import io.fginc.legio.TlsConfig;
import io.fginc.legio.TlsConfig.PeerVerification;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.TransportSecurity;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLSocket;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Real sockets on 127.0.0.1: which pairs of transport securities talk, and why the others are refused. */
class PeerHandshakeTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(3);
    private static final TestCertificates CERTS = TestCertificates.get();
    private static final SecretKey SECRET = key("a cluster secret, long enough");
    private static final SecretKey OTHER_SECRET = key("another cluster's secret value");

    private final List<TcpTransport> transports = new ArrayList<>();

    @AfterEach
    void close() {
        transports.forEach(TcpTransport::close);
    }

    @Test
    void mutualTlsWithTheSameSecretCarriesRequests() throws Exception {
        TransportSecurity security = tls(CERTS.node(), false, SECRET);
        assertTalks(security, security);
    }

    @Test
    void tlsWithoutSecretAndSecretWithoutTlsBothWork() throws Exception {
        assertTalks(tls(CERTS.node(), false, null), tls(CERTS.node(), false, null));
        assertTalks(secretOnly(SECRET), secretOnly(SECRET));
        assertTalks(TransportSecurity.NONE, TransportSecurity.NONE);
    }

    @Test
    void aPlaintextPeerIsRefusedByATlsNodeAndToldWhy() {
        assertRefused(TransportSecurity.NONE, tls(CERTS.node(), false, null), "requires TLS");
        assertRefused(secretOnly(SECRET), tls(CERTS.node(), false, SECRET), "requires TLS");
    }

    @Test
    void aTlsPeerIsRefusedByAPlaintextNode() {
        assertRefused(tls(CERTS.node(), false, null), TransportSecurity.NONE, "TLS handshake with");
    }

    @Test
    void aCertificateTheClusterAuthorityDidNotSignIsRefused() {
        // The rogue node trusts the cluster CA, but its own certificate is self-signed.
        assertRefused(tls(CERTS.rogueNode(), false, null), tls(CERTS.node(), false, null), "TLS handshake with");
        assertRefused(tls(CERTS.node(), false, null), tls(CERTS.rogueNode(), false, null), "TLS handshake with");
    }

    @Test
    void hostnameVerificationRefusesACertificateThatDoesNotNameTheDialedAddress() throws Exception {
        assertRefused(tls(CERTS.node(), true, null), tls(CERTS.unnamedNode(), false, null), "TLS handshake with");
        assertTalks(tls(CERTS.node(), true, null), tls(CERTS.node(), false, null));
        // Without hostname verification, the chain is enough.
        assertTalks(tls(CERTS.node(), false, null), tls(CERTS.unnamedNode(), false, null));
    }

    @Test
    void aWrongOrMissingSecretIsRefusedEitherWay() {
        assertRefused(tls(CERTS.node(), false, OTHER_SECRET), tls(CERTS.node(), false, SECRET), "secret");
        assertRefused(secretOnly(OTHER_SECRET), secretOnly(SECRET), "does not hold this cluster's secret");
        assertRefused(TransportSecurity.NONE, secretOnly(SECRET), "requires a cluster secret");
        assertRefused(secretOnly(SECRET), TransportSecurity.NONE, "has no cluster secret");
    }

    @Test
    void aSilentConnectionDoesNotHoldBackOthers() throws Exception {
        TransportSecurity security = tls(CERTS.node(), false, SECRET);
        TcpTransport server = open(security);
        server.start(request -> request);
        try (Socket silent = new Socket("127.0.0.1", server.port())) {
            TcpTransport client = open(security);
            byte[] response =
                    client.request(address(server), new byte[] {7}, TIMEOUT).get(5, TimeUnit.SECONDS);
            assertArrayEquals(new byte[] {7}, response);
            assertTrue(silent.isConnected());
        }
    }

    @Test
    void aDialerThatWritesAfterItsCertificateWasRefusedStillReadsTheRefusal() throws Exception {
        PeerHandshake accepter = new PeerHandshake(tls(CERTS.node(), false, null), TIMEOUT, PeerHandshake.VERSION);
        try (ServerSocket listener = new ServerSocket(TestPorts.one(), 1, InetAddress.getLoopbackAddress());
                Socket raw = new Socket(InetAddress.getLoopbackAddress(), listener.getLocalPort())) {
            CompletableFuture<IOException> refused = new CompletableFuture<>();
            // What TcpTransport does with an incoming connection: handshake, then close if refused.
            Thread accepting = Thread.ofVirtual().start(() -> {
                try (Socket incoming = listener.accept()) {
                    accepter.accept(incoming);
                    refused.complete(null);
                } catch (IOException e) {
                    refused.complete(e);
                }
            });
            SSLSocket dialer = (SSLSocket) tls(CERTS.rogueNode(), false, null)
                    .tls()
                    .getSocketFactory()
                    .createSocket(raw, "127.0.0.1", listener.getLocalPort(), true);
            dialer.setSoTimeout((int) TIMEOUT.toMillis());
            // TLS 1.3: the dialer is done before the accepter has checked its certificate.
            dialer.startHandshake();
            // The accepter has answered with its alert and is no longer working on this connection:
            // the dialer only now sends its Legio hello, as a slow or busy node would.
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (raw.getInputStream().available() == 0 || accepting.getState() == Thread.State.RUNNABLE) {
                assertTrue(System.nanoTime() < deadline, "the accepter never answered");
                Thread.sleep(1);
            }
            SSLException alert = assertThrows(SSLException.class, () -> {
                dialer.getOutputStream().write(new byte[38]);
                dialer.getInputStream().read();
            });
            assertTrue(alert.getMessage().contains("alert"), alert::toString);
            dialer.close();
            assertInstanceOf(HandshakeException.class, refused.get(5, TimeUnit.SECONDS));
        }
    }

    private void assertTalks(TransportSecurity dialer, TransportSecurity accepter) throws Exception {
        TcpTransport server = open(accepter);
        server.start(request ->
                new String(request, StandardCharsets.UTF_8).toUpperCase().getBytes(StandardCharsets.UTF_8));
        TcpTransport client = open(dialer);
        byte[] response = client.request(address(server), "hello".getBytes(StandardCharsets.UTF_8), TIMEOUT)
                .get(5, TimeUnit.SECONDS);
        assertArrayEquals("HELLO".getBytes(StandardCharsets.UTF_8), response);
    }

    private void assertRefused(TransportSecurity dialer, TransportSecurity accepter, String why) {
        TcpTransport server = open(accepter);
        server.start(request -> request);
        TcpTransport client = open(dialer);
        ExecutionException e = assertThrows(
                ExecutionException.class,
                () -> client.request(address(server), new byte[] {1}, TIMEOUT).get(5, TimeUnit.SECONDS));
        HandshakeException refused = assertInstanceOf(HandshakeException.class, e.getCause(), e::toString);
        assertTrue(refused.getMessage().contains(why), refused.getMessage());
    }

    private static TransportSecurity tls(Path keyStore, boolean verifyHostname, SecretKey secret) {
        TlsConfig config = CERTS.tls(
                keyStore, verifyHostname ? PeerVerification.HOSTNAME : PeerVerification.CERTIFICATE_AUTHORITY);
        return new TransportSecurity(config.sslContext(), verifyHostname, secret);
    }

    private static TransportSecurity secretOnly(SecretKey secret) {
        return new TransportSecurity(null, false, secret);
    }

    private static SecretKey key(String secret) {
        return new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256");
    }

    private static Address address(TcpTransport transport) {
        return new Address("127.0.0.1", transport.port());
    }

    private TcpTransport open(TransportSecurity security) {
        try {
            TcpTransport transport = new TcpTransport("127.0.0.1", 0, false, TIMEOUT, security);
            transports.add(transport);
            return transport;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
