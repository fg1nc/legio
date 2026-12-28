package io.fginc.legio.internal.net;

import io.fginc.legio.TlsConfig;
import io.fginc.legio.TlsMaterial;
import io.fginc.legio.TlsStatus;
import io.fginc.legio.api.LegioException;
import java.security.KeyManagementException;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;

/**
 * TLS material that can be replaced while in use. {@link #context()} stays the same object: each
 * socket factory and engine asked of it comes from the material of that moment, and keeps it. A new
 * material starts with no TLS session, so nothing accepted under the previous one is resumed.
 *
 * <p>Material that is refused changes nothing; the reason is logged once, and kept in {@link #status()}
 * until the files are good again.
 */
public final class LiveTls {

    private static final System.Logger LOG = System.getLogger(LiveTls.class.getName());

    private final String use;
    private final boolean member;
    private final InstantSource time;
    private final SSLContext context;
    private volatile TlsMaterial material;
    private volatile long loadedAt = System.nanoTime();
    private volatile TlsStatus status;
    private TlsConfig config;
    private int warned;

    /**
     * Reads the stores now. As at every start, a certificate that is expired or not trusted is not refused;
     * one that does not match its private key is.
     *
     * @param use    what the certificate serves, for the logs
     * @param member whether it is also presented to servers; see {@link TlsMaterial#check}
     * @param time   tells the time left before the certificate expires
     * @throws LegioException when a store cannot be read
     */
    public LiveTls(String use, boolean member, TlsConfig config, InstantSource time) {
        this.use = use;
        this.member = member;
        this.config = config;
        this.time = time;
        this.material = config.load(null);
        this.context = new SSLContext(new Current(), material.context().getProvider(), "TLSv1.3") {};
        this.status = new TlsStatus(expires(), 0, 0, null);
        warnBeforeExpiry();
    }

    public SSLContext context() {
        return context;
    }

    public TlsStatus status() {
        return status;
    }

    /** {@link System#nanoTime()} from which handshakes only use the present material. */
    public long loadedAt() {
        return loadedAt;
    }

    /** Reads the files of the present configuration; see {@link #reload(TlsConfig)}. */
    public synchronized boolean reload() {
        return reload(config);
    }

    /**
     * Reads the files of {@code next}, checks them and puts them to use, with {@code next} as the
     * configuration to read from then on.
     *
     * @return whether the material changed
     * @throws LegioException when the new material is refused: the previous one stays in use
     */
    public synchronized boolean reload(TlsConfig next) {
        TlsMaterial read;
        try {
            read = next.load(material);
            if (read != material) {
                read.check(member);
            }
        } catch (LegioException e) {
            boolean known = e.getMessage().equals(status.failure());
            LOG.log(
                    known ? System.Logger.Level.DEBUG : System.Logger.Level.WARNING,
                    "New TLS certificate for " + use + " refused, the previous one stays in use until " + expires()
                            + (known ? "" : ": " + e.getMessage()));
            status = new TlsStatus(
                    status.expires(), status.reloads(), status.failures() + (known ? 0 : 1), e.getMessage());
            throw e;
        }
        config = next;
        if (read == material) {
            status = new TlsStatus(status.expires(), status.reloads(), status.failures(), null);
            return false;
        }
        material = read;
        loadedAt = System.nanoTime();
        warned = 0;
        status = new TlsStatus(expires(), status.reloads() + 1, status.failures(), null);
        LOG.log(
                System.Logger.Level.INFO,
                "New TLS certificate or authorities in use for " + use + ": "
                        + read.certificate().getSubjectX500Principal() + ", valid until " + expires());
        return true;
    }

    /**
     * Warns when the certificate enters the last fifth of its life (30 days at most), again in the last
     * twentieth (7 days at most), and once expired: three lines at most for one certificate.
     */
    public synchronized void warnBeforeExpiry() {
        X509Certificate certificate = material.certificate();
        Instant end = expires();
        Duration life = Duration.between(certificate.getNotBefore().toInstant(), end);
        Duration left = Duration.between(time.instant(), end);
        int stage = left.isNegative()
                ? 3
                : left.compareTo(least(life.dividedBy(20), Duration.ofDays(7))) < 0
                        ? 2
                        : left.compareTo(least(life.dividedBy(5), Duration.ofDays(30))) < 0 ? 1 : 0;
        if (stage <= warned) {
            return;
        }
        warned = stage;
        LOG.log(
                System.Logger.Level.WARNING,
                "TLS certificate " + certificate.getSubjectX500Principal() + " for " + use
                        + (stage == 3 ? " expired on " : " expires on ") + end
                        + ": replace its files, no restart is needed");
    }

    private static Duration least(Duration a, Duration b) {
        return a.compareTo(b) < 0 ? a : b;
    }

    private Instant expires() {
        return material.certificate().getNotAfter().toInstant();
    }

    /** Hands every request to the context of the present material. */
    private final class Current extends SSLContextSpi {

        @Override
        protected void engineInit(KeyManager[] keys, TrustManager[] trust, SecureRandom random)
                throws KeyManagementException {
            throw new KeyManagementException("This context follows the TLS stores of the node");
        }

        @Override
        protected SSLSocketFactory engineGetSocketFactory() {
            return material.context().getSocketFactory();
        }

        @Override
        protected SSLServerSocketFactory engineGetServerSocketFactory() {
            return material.context().getServerSocketFactory();
        }

        @Override
        protected SSLEngine engineCreateSSLEngine() {
            return material.context().createSSLEngine();
        }

        @Override
        protected SSLEngine engineCreateSSLEngine(String host, int port) {
            return material.context().createSSLEngine(host, port);
        }

        @Override
        protected SSLSessionContext engineGetServerSessionContext() {
            return material.context().getServerSessionContext();
        }

        @Override
        protected SSLSessionContext engineGetClientSessionContext() {
            return material.context().getClientSessionContext();
        }

        @Override
        protected SSLParameters engineGetDefaultSSLParameters() {
            return material.context().getDefaultSSLParameters();
        }

        @Override
        protected SSLParameters engineGetSupportedSSLParameters() {
            return material.context().getSupportedSSLParameters();
        }
    }
}
