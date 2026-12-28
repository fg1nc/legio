package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.PemProvider;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.net.ssl.SSLContext;

/**
 * TLS between the nodes of a cluster: every connection is TLS 1.3 and both ends present a
 * certificate the other end trusts (mutual TLS). A node with TLS refuses plaintext peers, and a
 * node without TLS refuses TLS peers: give every node of a cluster the same setting.
 *
 * <p>Two PKCS12 files ({@link Builder#keyStore}, {@link Builder#trustStore}):
 * <ul>
 *   <li>the <b>key store</b>: this node's private key and certificate chain, presented to the
 *       other nodes. Its key password is the store password.</li>
 *   <li>the <b>trust store</b>: the certificate of the authority (CA) that signs the nodes'
 *       certificates. Defaults to the key store, which then must also hold the CA certificate as
 *       a trusted entry.</li>
 * </ul>
 *
 * <p>Or three PEM files ({@link Builder#pem}), as cert-manager writes them: certificate chain, private key,
 * authorities. One form or the other, never both.
 *
 * <p><b>Peer verification.</b> {@link PeerVerification#CERTIFICATE_AUTHORITY} (default) accepts
 * any certificate signed by a trusted authority, whatever names it holds: cluster certificates
 * rarely carry each pod's address. Any holder of such a certificate can then join, so <b>use a CA
 * dedicated to the cluster</b>, never a public CA or a company-wide one. {@link
 * PeerVerification#HOSTNAME} also requires the certificate of a dialed node to name the address it
 * announces ({@code LEGIO_PUBLIC_ADDRESS}) in its subject alternative names (DNS or IP); a node
 * accepting a connection checks the chain only, since the dialer's address names nothing.
 *
 * <p><b>Replacing the files.</b> A running member reads them again every {@link #reloadInterval()} and on
 * {@link LegioNode#reloadTls()}, then uses them for its new connections and gradually renews the open ones.
 * New stores that {@link TlsMaterial#check} refuses leave the previous material in use. The passwords stay
 * those of this configuration; {@link LegioNode#reloadTls(TlsConfig)} changes them.
 */
public final class TlsConfig {

    /** What a node checks in the certificate of a peer it dials. */
    public enum PeerVerification {
        /** The chain leads to a trusted authority; the names are not checked. */
        CERTIFICATE_AUTHORITY,
        /** As above, and the certificate names the dialed host (DNS name or IP address). */
        HOSTNAME
    }

    private static final Duration DEFAULT_INTERVAL = Duration.ofMinutes(1);

    private final Path keyStore;
    private final char[] keyStorePassword;
    private final Path trustStore;
    private final char[] trustStorePassword;
    /** The PEM key; {@code null} with PKCS12 stores. With it, the "stores" are PEM certificates. */
    private final Path privateKey;

    /** PEM files without the authorities that sign the other members. */
    private final boolean serverOnly;

    private final PeerVerification peerVerification;
    private final Duration reloadInterval;

    private TlsConfig(Builder b) {
        this.keyStore = b.keyStore;
        this.keyStorePassword = b.keyStorePassword.clone();
        this.privateKey = b.privateKey;
        this.serverOnly = b.serverOnly;
        this.trustStore = b.trustStore != null ? b.trustStore : b.keyStore;
        this.trustStorePassword = b.trustStore != null ? b.trustStorePassword.clone() : b.keyStorePassword.clone();
        this.peerVerification = b.peerVerification;
        this.reloadInterval = b.reloadInterval;
    }

    /// A TLS configuration; [Builder#keyStore] or [Builder#pem] is required.
    ///
    /// @return a new builder with the default policy
    public static Builder builder() {
        return new Builder();
    }

    /// Reads `LEGIO_TLS_KEYSTORE`, `LEGIO_TLS_KEYSTORE_PASSWORD`, `LEGIO_TLS_TRUSTSTORE`,
    /// `LEGIO_TLS_TRUSTSTORE_PASSWORD`, `LEGIO_TLS_PEER_VERIFICATION` (`ca`, default, or `hostname`) and
    /// `LEGIO_TLS_RELOAD_INTERVAL_MS` (one minute by default, `0`: only on request). For PEM files instead of
    /// the stores: `LEGIO_TLS_CERTIFICATE`, `LEGIO_TLS_PRIVATE_KEY` and `LEGIO_TLS_CA`, three paths.
    ///
    /// @param env source of TLS settings, typically `System.getenv()`
    /// @return `null` when neither `LEGIO_TLS_KEYSTORE` nor a PEM file is set: TLS is off
    /// @throws IllegalArgumentException when the verification is neither `ca` nor `hostname`, the
    ///     interval is not a number of milliseconds, a PEM file is missing, or both forms are set
    public static TlsConfig fromEnvironment(Map<String, String> env) {
        Builder b = files(env, "LEGIO_TLS_", true);
        if (b == null) {
            return null;
        }
        String verification = value(env, "LEGIO_TLS_PEER_VERIFICATION");
        if (verification != null) {
            b.peerVerification(
                    switch (verification.toLowerCase(java.util.Locale.ROOT)) {
                        case "ca" -> PeerVerification.CERTIFICATE_AUTHORITY;
                        case "hostname" -> PeerVerification.HOSTNAME;
                        default ->
                            throw new IllegalArgumentException(
                                    "LEGIO_TLS_PEER_VERIFICATION must be 'ca' or 'hostname': " + verification);
                    });
        }
        return b.reloadInterval(interval(env)).build();
    }

    /// Reads the certificate of a server that runs next to the member, for [LegioNode#followTls]:
    /// `<prefix>KEYSTORE` and `<prefix>KEYSTORE_PASSWORD`, or for PEM files `<prefix>CERTIFICATE` and
    /// `<prefix>PRIVATE_KEY`; with `LEGIO_TLS_RELOAD_INTERVAL_MS`.
    ///
    /// @param env source of TLS settings, typically `System.getenv()`
    /// @param prefix beginning of the names, such as `LEGIO_HTTP_TLS_`
    /// @return `null` when neither form is set
    /// @throws IllegalArgumentException when a PEM file is missing, both forms are set, or the interval is
    ///     not a number of milliseconds
    public static TlsConfig serverFromEnvironment(Map<String, String> env, String prefix) {
        Builder b = files(env, prefix, false);
        return b == null ? null : b.reloadInterval(interval(env)).build();
    }

    /** The files named by the variables: a member also has authorities, a server alone does not. */
    private static Builder files(Map<String, String> env, String prefix, boolean member) {
        String keyStore = value(env, prefix + "KEYSTORE");
        String certificate = pemPath(env, prefix + "CERTIFICATE");
        String key = pemPath(env, prefix + "PRIVATE_KEY");
        String authorities = member ? pemPath(env, prefix + "CA") : null;
        if (certificate == null && key == null && authorities == null) {
            if (keyStore == null) {
                return null;
            }
            Builder b = builder().keyStore(Path.of(keyStore), password(env, prefix + "KEYSTORE_PASSWORD"));
            String trustStore = member ? value(env, prefix + "TRUSTSTORE") : null;
            return trustStore == null
                    ? b
                    : b.trustStore(Path.of(trustStore), password(env, prefix + "TRUSTSTORE_PASSWORD"));
        }
        for (String name : List.of("KEYSTORE", "KEYSTORE_PASSWORD", "TRUSTSTORE", "TRUSTSTORE_PASSWORD")) {
            if (value(env, prefix + name) != null) {
                throw new IllegalArgumentException(prefix + name + " is for PKCS12 stores, " + prefix
                        + "CERTIFICATE, PRIVATE_KEY and CA for PEM files: set one form, not both");
            }
        }
        if (certificate == null || key == null || member && authorities == null) {
            throw new IllegalArgumentException("TLS from PEM files needs " + prefix + "CERTIFICATE and " + prefix
                    + "PRIVATE_KEY" + (member ? ", and " + prefix + "CA for the authorities" : ""));
        }
        return builder().pem(Path.of(certificate), Path.of(key), authorities == null ? null : Path.of(authorities));
    }

    private static Duration interval(Map<String, String> env) {
        String interval = value(env, "LEGIO_TLS_RELOAD_INTERVAL_MS");
        if (interval == null) {
            return DEFAULT_INTERVAL;
        }
        try {
            return Duration.ofMillis(Long.parseUnsignedLong(interval));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "LEGIO_TLS_RELOAD_INTERVAL_MS must be 0 or a number of milliseconds: " + interval, e);
        }
    }

    private static String value(Map<String, String> env, String name) {
        String v = env.get(name);
        return v == null || v.isBlank() ? null : v.trim();
    }

    /** The {@code _FILE} form of these variables would give the content of the file, a key perhaps: not shown. */
    private static String pemPath(Map<String, String> env, String name) {
        String v = value(env, name);
        if (v != null && (v.contains("-----BEGIN") || v.indexOf('\n') >= 0)) {
            throw new IllegalArgumentException(
                    name + " must be the path of a PEM file, not its content; there is no " + name + "_FILE");
        }
        return v;
    }

    private static char[] password(Map<String, String> env, String name) {
        String v = env.get(name);
        return v == null ? new char[0] : v.toCharArray();
    }

    /// {@return the path of the PKCS12 store containing this member's key and certificate, or of its PEM
    /// certificate}
    public Path keyStore() {
        return keyStore;
    }

    /// {@return the PKCS12 store or PEM file of the authorities; [#keyStore()] itself when none was given}
    public Path trustStore() {
        return trustStore;
    }

    /** This, for the links between members; refused when it only identifies a server. */
    TlsConfig between() {
        if (serverOnly) {
            throw new IllegalArgumentException("TLS between members needs the PEM file of the authorities (ca.crt)");
        }
        return this;
    }

    /// {@return the verification policy for the peer certificate on outgoing connections}
    public PeerVerification peerVerification() {
        return peerVerification;
    }

    /// {@return how often a running member looks for new stores; zero when it only does so on request}
    public Duration reloadInterval() {
        return reloadInterval;
    }

    /// {@return A TLS context with this node's key and the trusted authorities, read from the stores now}
    /// It does not follow later changes of the files; [LegioNode#followTls] gives one that does.
    ///
    /// @throws LegioException when a file cannot be read (missing file, wrong password, not PKCS12 or PEM)
    ///                        or holds no private key
    public SSLContext sslContext() {
        return load(null).context();
    }

    /// Reads the files as they are at one moment: a replacement in progress is never read as a mix of the
    /// old and new files. A key that does not go with its certificate is refused here already, so at
    /// start too. Call [TlsMaterial#check] before putting the result to use on a running member.
    ///
    /// @param current material in use, or `null`; returned as is when the files have not changed since
    /// @return the material of the files
    /// @throws LegioException when a file cannot be read (missing file, wrong password, not PKCS12 or PEM),
    ///                        holds no private key or one that does not match its certificate, or keeps
    ///                        changing while it is read
    public TlsMaterial load(TlsMaterial current) {
        byte[][] files = files();
        if (current != null && current.from(this, files)) {
            return current;
        }
        try {
            KeyStore keys;
            KeyStore trusted;
            if (privateKey == null) {
                keys = parse(keyStore, files[0], keyStorePassword, "key store");
                trusted = parse(trustStore, files[1], trustStorePassword, "trust store");
            } else {
                var stores = PemProvider.load()
                        .decode(keyStore, files[0], privateKey, files[2], serverOnly ? null : trustStore, files[1]);
                keys = stores.keys();
                trusted = stores.trusted();
            }
            TlsMaterial read = new TlsMaterial(this, files, keys, keyStorePassword, trusted);
            read.checkKeys();
            return read;
        } catch (GeneralSecurityException | IllegalStateException e) {
            throw new LegioException("Cannot set up TLS from " + keyStore + ": " + e.getMessage(), e);
        }
    }

    private byte[][] readAll() {
        return privateKey == null
                ? new byte[][] {read(keyStore, "key store"), read(trustStore, "trust store")}
                : new byte[][] {
                    read(keyStore, "certificate"), read(trustStore, "authorities"), read(privateKey, "private key")
                };
    }

    /** Two identical readings in a row: no file changed between the first reading of one and of the others. */
    private byte[][] files() {
        byte[][] seen = readAll();
        for (int i = 0; i < 5; i++) {
            byte[][] again = readAll();
            if (Arrays.deepEquals(seen, again)) {
                return seen;
            }
            seen = again;
        }
        throw new LegioException("The TLS files " + keyStore + " and " + trustStore + " change while they are read");
    }

    private static byte[] read(Path path, String what) {
        try {
            return Files.readAllBytes(path);
        } catch (IOException e) {
            throw new LegioException("Cannot read the TLS " + what + " " + path + ": " + e, e);
        }
    }

    private static KeyStore parse(Path path, byte[] content, char[] password, String what) {
        try {
            KeyStore store = KeyStore.getInstance("PKCS12");
            store.load(new ByteArrayInputStream(content), password);
            return store;
        } catch (IOException | GeneralSecurityException | RuntimeException e) {
            throw new LegioException("Cannot read the TLS " + what + " " + path + ": " + e.getMessage(), e);
        }
    }

    /// Names the files and the verification; never the passwords.
    ///
    /// @return a description with store paths and verification policy
    @Override
    public String toString() {
        return "TlsConfig["
                + (privateKey == null
                        ? "keyStore=" + keyStore
                        : "certificate=" + keyStore + ", privateKey=" + privateKey)
                + ", trustStore=" + trustStore + ", peerVerification=" + peerVerification + "]";
    }

    /** Selects the node's key material, trusted authorities and peer verification policy. */
    public static final class Builder {
        private Path keyStore;
        private char[] keyStorePassword;
        private Path trustStore;
        private char[] trustStorePassword;
        private Path certificate;
        private Path privateKey;
        private Path authorities;
        private boolean serverOnly;
        private PeerVerification peerVerification = PeerVerification.CERTIFICATE_AUTHORITY;
        private Duration reloadInterval = DEFAULT_INTERVAL;

        private Builder() {}

        /// This node's PKCS12 key store (private key and certificate chain) and its password.
        ///
        /// @param path path to the PKCS12 store on this machine
        /// @param password password used to open the store
        /// @return this builder for chaining
        public Builder keyStore(Path path, char[] password) {
            keyStore = Objects.requireNonNull(path, "path");
            keyStorePassword = Objects.requireNonNull(password, "password").clone();
            return this;
        }

        /// The PKCS12 store of trusted authorities and its password (default: the key store).
        ///
        /// @param path path to the PKCS12 store on this machine
        /// @param password password used to open the store
        /// @return this builder for chaining
        public Builder trustStore(Path path, char[] password) {
            trustStore = Objects.requireNonNull(path, "path");
            trustStorePassword = Objects.requireNonNull(password, "password").clone();
            return this;
        }

        /// PEM files instead of the PKCS12 stores, such as `tls.crt`, `tls.key` and `ca.crt` of a
        /// cert-manager Secret. Text outside the PEM blocks is ignored.
        /// Reading these files requires `legio-pem` at runtime.
        ///
        /// @param certificate this node's certificate, followed by the intermediate ones if any
        /// @param key its private key, not encrypted: PKCS#8, or PKCS#1 (RSA) or SEC 1 (EC)
        /// @param authorities certificates of the trusted authorities, one or more. `null` for a certificate
        ///     that only identifies a server ([LegioNode#followTls]); the links between members need them
        /// @return this builder for chaining
        public Builder pem(Path certificate, Path key, Path authorities) {
            this.certificate = Objects.requireNonNull(certificate, "certificate");
            this.privateKey = Objects.requireNonNull(key, "key");
            this.authorities = authorities;
            return this;
        }

        /// What is checked in a dialed peer's certificate (default
        /// [PeerVerification#CERTIFICATE_AUTHORITY]).
        ///
        /// @param v certificate validation policy for outgoing connections
        /// @return this builder for chaining
        public Builder peerVerification(PeerVerification v) {
            peerVerification = Objects.requireNonNull(v, "peerVerification");
            return this;
        }

        /// How often a running member looks for new contents in the stores (default one minute). Zero: only
        /// when [LegioNode#reloadTls()] is called.
        ///
        /// @param v time between two readings of the files, zero or more
        /// @return this builder for chaining
        public Builder reloadInterval(Duration v) {
            if (v.isNegative()) {
                throw new IllegalArgumentException("reloadInterval must be >= 0: " + v);
            }
            reloadInterval = v;
            return this;
        }

        /// Creates the TLS settings. The stores are read when the SSL context is created.
        ///
        /// @return a configuration capturing the selected settings
        /// @throws IllegalArgumentException without a key store nor PEM files, or with both forms
        public TlsConfig build() {
            if (privateKey != null) {
                if (keyStorePassword != null || trustStorePassword != null) {
                    throw new IllegalArgumentException("TLS takes PKCS12 stores or PEM files, not both");
                }
                Builder files = new Builder()
                        .keyStore(certificate, new char[0])
                        .trustStore(authorities == null ? certificate : authorities, new char[0])
                        .peerVerification(peerVerification)
                        .reloadInterval(reloadInterval);
                files.privateKey = privateKey;
                files.serverOnly = authorities == null;
                return new TlsConfig(files);
            }
            if (keyStore == null) {
                throw new IllegalArgumentException("TLS needs a key store or PEM files");
            }
            return new TlsConfig(this);
        }
    }
}
