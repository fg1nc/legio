package io.fginc.legio.trust;

import io.fginc.legio.spi.PeerDirectoryProvider;
import java.io.IOException;
import java.net.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Set;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;

/// Positive authorization for managed TCP connections, independent of TLS session reuse.
/// The authority's HTTPS certificate is pinned separately from the member CA.
final class PeerDirectory implements PeerDirectoryProvider.Directory {
    private static final long LEASE = Duration.ofSeconds(10).toNanos();
    private static final int LIMIT = 1024 * 65;
    private static final System.Logger LOG = System.getLogger(PeerDirectory.class.getName());
    private final SSLContext context;
    private final URI endpoint;
    private final String token;
    private final String own;
    private volatile View current = new View(0, Set.of());

    private record View(long started, Set<String> approved) {}

    PeerDirectory(Path directory) throws IOException {
        var profile = new ManagedProfile(directory);
        token = profile.lease();
        own = profile.fingerprint();
        endpoint = URI.create(profile.authority() + "/v1/lease");
        if (!"https".equals(endpoint.getScheme())) throw new IOException("Incomplete trust profile: HTTPS required");
        try (var input = Files.newInputStream(profile.keyStore())) {
            var keys = KeyStore.getInstance("PKCS12");
            keys.load(input, profile.password());
            if (!keys.isKeyEntry("member") || !own.equals(fingerprint((X509Certificate) keys.getCertificate("member"))))
                throw new IOException("Member identity does not match the trust profile");
        } catch (GeneralSecurityException ex) {
            throw new IOException("Invalid member key store", ex);
        }
        try (var input = Files.newInputStream(directory.resolve("authority.der"))) {
            var cert = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
            cert.checkValidity();
            var pins = KeyStore.getInstance("PKCS12");
            pins.load(null, null);
            pins.setCertificateEntry("authority", cert);
            var tm = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tm.init(pins);
            context = SSLContext.getInstance("TLSv1.3");
            context.init(null, tm.getTrustManagers(), null);
        } catch (GeneralSecurityException ex) {
            throw new IOException("Invalid trust authority certificate", ex);
        }
        refresh();
        if (!allows(own)) throw new IOException("Local certificate is not approved by the trust authority");
    }

    @Override
    public String fingerprint(SSLSocket socket) throws IOException {
        return fingerprint((X509Certificate) socket.getSession().getPeerCertificates()[0]);
    }

    private static String fingerprint(X509Certificate cert) throws IOException {
        try {
            cert.checkValidity();
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(cert.getEncoded()));
        } catch (GeneralSecurityException ex) {
            throw new IOException("Invalid member certificate", ex);
        }
    }

    @Override
    public boolean allows(String fingerprint) {
        View view = current;
        return System.nanoTime() - view.started < LEASE && view.approved.contains(fingerprint);
    }

    private void refresh() throws IOException {
        long start = System.nanoTime();
        var c = (HttpsURLConnection) endpoint.toURL().openConnection(Proxy.NO_PROXY);
        c.setSSLSocketFactory(context.getSocketFactory());
        c.setConnectTimeout(2000);
        c.setReadTimeout(2000);
        c.setInstanceFollowRedirects(false);
        c.setUseCaches(false);
        c.setRequestProperty("Authorization", "Bearer " + token);
        try {
            int status = c.getResponseCode();
            if (status == 403 || status == 401) {
                current = new View(start, Set.of());
                return;
            }
            if (status != 200) throw new IOException("Trust authority HTTP " + status);
            try (var input = c.getInputStream()) {
                byte[] bytes = input.readNBytes(LIMIT + 1);
                if (bytes.length > LIMIT) throw new IOException("Oversized membership list");
                var ids = new String(bytes, StandardCharsets.US_ASCII).lines().toList();
                if (ids.stream().anyMatch(id -> !id.matches("[0-9a-f]{64}")))
                    throw new IOException("Invalid membership list");
                var approved = Set.copyOf(ids);
                current = new View(start, approved.contains(own) ? approved : Set.of());
            }
        } finally {
            c.disconnect();
        }
    }

    @Override
    public void monitor(Runnable enforce) {
        boolean warned = false;
        while (!Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(1000);
                refresh();
                warned = false;
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                return;
            } catch (IOException | RuntimeException unavailable) {
                if (!warned)
                    LOG.log(
                            System.Logger.Level.WARNING,
                            "Trust authority unavailable. Member links expire after 10 s without renewal.");
                warned = true;
            }
            enforce.run();
        }
    }
}
