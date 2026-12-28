package io.fginc.legio.spi;

import javax.crypto.SecretKey;
import javax.net.ssl.SSLContext;

/**
 * How a transport protects the links between nodes, handed to every {@link TransportFactory} in
 * {@link TransportFactory.Settings#security()}. Both parts are optional and independent:
 *
 * <ul>
 *   <li>{@code tls}: every connection is TLS 1.3, and both ends present a certificate that the
 *       other end's trust store accepts (mutual TLS). A peer speaking plaintext is refused.</li>
 *   <li>{@code clusterSecret}: when a connection opens, each end proves it holds the secret without
 *       sending it (HMAC challenge-response); a peer that cannot is refused. Without TLS this
 *       authenticates the peer but encrypts nothing: the traffic can still be read, and altered
 *       after the handshake, by anyone on the network path.</li>
 * </ul>
 *
 * <p>A transport that cannot apply a security it is given must refuse to open ({@link
 * TransportFactory#open} throws), never ignore it. In-process transports (the deterministic
 * simulation) have no network to protect and may ignore it.
 *
 * @param tls            TLS 1.3 for every connection, or {@code null} for plaintext. Its certificate and
 *                       authorities can change while the node runs: ask it for a socket factory or an
 *                       engine for each connection, never keep one
 * @param verifyHostname with TLS, whether the certificate of a dialed node must also name the
 *                       address dialed (its announced host); {@code false} accepts any certificate
 *                       chaining to a trusted authority
 * @param clusterSecret  HMAC-SHA256 key every node of the cluster holds, or {@code null}
 */
public record TransportSecurity(SSLContext tls, boolean verifyHostname, SecretKey clusterSecret) {

    /** Plaintext, no peer authentication: the default, fine on a laptop or a trusted network. */
    public static final TransportSecurity NONE = new TransportSecurity(null, false, null);

    /// Captures the authentication and TLS settings used when opening member connections.
    ///
    /// @param tls TLS 1.3 for every connection, or `null` for plaintext
    /// @param verifyHostname with TLS, whether the certificate of a dialed node must also name the address
    ///     dialed (its announced host); `false` accepts any certificate chaining to a trusted authority
    /// @param clusterSecret HMAC-SHA256 key every node of the cluster holds, or `null`
    public TransportSecurity {
        if (verifyHostname && tls == null) {
            throw new IllegalArgumentException("verifyHostname needs TLS");
        }
    }

    /// {@return whether connections are TLS}
    public boolean encrypted() {
        return tls != null;
    }

    /// {@return whether peers must prove they hold the cluster secret}
    public boolean authenticated() {
        return clusterSecret != null;
    }

    /// Names the parts in use; never the secret.
    ///
    /// @return the configured peer protection modes
    @Override
    public String toString() {
        if (tls == null && clusterSecret == null) {
            return "plaintext";
        }
        String transport = tls == null ? "plaintext" : verifyHostname ? "mTLS (hostname checked)" : "mTLS";
        return clusterSecret == null ? transport : transport + " + cluster secret";
    }
}
