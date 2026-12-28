package io.fginc.legio.reports;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.Base64;
import java.util.Properties;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/// Resolves the other end of a maintenance connection through the pinned authority.
/// A lease is sent only to that authority. A fresh decision is required for every command.
public final class MaintenanceTrust {
    private final Properties profile = new Properties();
    private final Path folder;
    private final URI authority;
    private final SSLContext pinned;

    /// Reads the private local profile and checks its member ID.
    public MaintenanceTrust(Path folder, String member) throws IOException {
        this.folder = folder;
        try (var in = Files.newInputStream(folder.resolve("node.properties"))) {
            profile.load(in);
        }
        authority = URI.create(profile.getProperty("authority", ""));
        if (!"https".equals(authority.getScheme())
                || authority.getHost() == null
                || authority.getPort() < 1
                || !authority.toString().equals("https://" + authority.getHost() + ":" + authority.getPort())
                || !member.equals(profile.getProperty("id"))
                || !profile.getProperty("lease", "").matches("[a-f0-9]{64}"))
            throw new IOException("Invalid maintenance profile");
        pinned = context(certificate(Files.readAllBytes(folder.resolve("authority.der"))), null, null);
    }

    private record Peer(String id, String host, X509Certificate cert) {}

    private static X509Certificate certificate(byte[] bytes) throws IOException {
        try {
            var cert = (X509Certificate)
                    CertificateFactory.getInstance("X.509").generateCertificate(new ByteArrayInputStream(bytes));
            cert.checkValidity();
            return cert;
        } catch (GeneralSecurityException ex) {
            throw new IOException("Invalid maintenance certificate", ex);
        }
    }

    private static SSLContext context(X509Certificate peer, Path keys, char[] password) throws IOException {
        try {
            var store = KeyStore.getInstance("PKCS12");
            store.load(null, null);
            store.setCertificateEntry("peer", peer);
            var tm = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tm.init(store);
            var km = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            if (keys != null) {
                var identity = KeyStore.getInstance("PKCS12");
                try (var in = Files.newInputStream(keys)) {
                    identity.load(in, password);
                }
                km.init(identity, password);
            }
            var tls = SSLContext.getInstance("TLSv1.3");
            tls.init(keys == null ? null : km.getKeyManagers(), tm.getTrustManagers(), null);
            return tls;
        } catch (GeneralSecurityException ex) {
            throw new IOException("Cannot configure maintenance TLS", ex);
        }
    }

    private Peer resolve(String target) throws IOException {
        var url = authority
                .resolve(target == null ? "/v1/maintenance-admin" : "/v1/maintenance-target")
                .toURL();
        var c = (HttpsURLConnection) url.openConnection(Proxy.NO_PROXY);
        c.setSSLSocketFactory(pinned.getSocketFactory());
        c.setUseCaches(false);
        c.setConnectTimeout(2000);
        c.setReadTimeout(3000);
        c.setInstanceFollowRedirects(false);
        c.setRequestProperty("Authorization", "Bearer " + profile.getProperty("lease"));
        if (target != null) {
            if (!target.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,62}")) throw new IOException("Invalid maintenance target");
            c.setRequestProperty("X-Legio-Target", target);
        }
        try {
            int code = c.getResponseCode();
            if (code == 403)
                throw new IOException(
                        "Maintenance refusée par l’autorité. Vérifiez le profil LEGIO_MAINTENANCE_ADMIN et les approbations.");
            if (code != 200) throw new IOException("Maintenance authority unavailable");
            try (var in = c.getInputStream()) {
                byte[] bytes = in.readNBytes(16385);
                var fields = new String(bytes, StandardCharsets.US_ASCII).split("\\t", -1);
                if (bytes.length > 16384 || fields.length != 3 || !fields[0].matches("[A-Za-z0-9][A-Za-z0-9_-]{0,62}"))
                    throw new IOException("Invalid maintenance decision");
                return new Peer(
                        fields[0], fields[1], certificate(Base64.getDecoder().decode(fields[2])));
            }
        } catch (IllegalArgumentException ex) {
            throw new IOException("Invalid maintenance response", ex);
        } finally {
            c.disconnect();
        }
    }

    /// Verifies the actual TLS peer against the administrator's current approved certificate.
    public String administrator(X509Certificate client) throws IOException {
        var admin = resolve(null);
        if (!admin.cert().equals(client)) throw new IOException("Administrator certificate required");
        return admin.id();
    }

    /// Pins the authorized target before presenting this member's client certificate.
    public SSLContext client(String target, URI url) throws IOException {
        Peer peer = resolve(target);
        if (!peer.id().equals(target)
                || !peer.host().equalsIgnoreCase(url.getHost())
                || !"https".equals(url.getScheme()))
            throw new IOException("L’adresse du serveur ne correspond pas au profil approuvé.");
        return context(
                peer.cert(),
                folder.resolve("node.p12"),
                profile.getProperty("password").toCharArray());
    }
}
