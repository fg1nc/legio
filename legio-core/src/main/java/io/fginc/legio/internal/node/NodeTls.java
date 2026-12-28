package io.fginc.legio.internal.node;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.TlsConfig;
import io.fginc.legio.TlsStatus;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.net.LiveTls;
import io.fginc.legio.internal.net.TcpTransport;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.Transport;
import java.time.Duration;
import java.time.InstantSource;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import javax.net.ssl.SSLContext;

/**
 * Follows the TLS stores of a node, those of its links and of the servers next to it. Each has a
 * periodic task: it reads the files again, warns before the certificate expires and, for the links of the
 * TCP transport, renews those opened before the last change or over {@link #LINK_AGE} ago. The age bounds how
 * long a peer that reloaded keeps showing its former certificate here: only the side that opened a link
 * renews it, and it does not know when the other side reloads. Without TLS there is no task.
 */
final class NodeTls {

    /** Oldest a TLS link gets before it is renewed. */
    static final Duration LINK_AGE = Duration.ofHours(1);

    /** Period of the task of stores that are only read on request. */
    private static final Duration IDLE_PERIOD = Duration.ofMinutes(1);

    private final LegioConfig config;
    private final Scheduler scheduler;
    private final LiveTls links;
    private final List<LiveTls> all = new CopyOnWriteArrayList<>();
    private final ReentrantLock renewing = new ReentrantLock();
    private volatile Transport transport;

    /** @throws LegioException when the stores of the links cannot be read */
    NodeTls(LegioConfig config, Scheduler scheduler) {
        this.config = config;
        this.scheduler = scheduler;
        this.links = config.tls() == null
                ? null
                : new LiveTls("the links between members", true, config.tls(), InstantSource.system());
        if (links != null) {
            all.add(links);
        }
    }

    /** The context of the links; {@code null} without TLS. */
    SSLContext context() {
        return links == null ? null : links.context();
    }

    void start(Transport transport) {
        this.transport = transport;
        if (links != null) {
            watch(links, config.tls());
        }
    }

    /** See {@link io.fginc.legio.LegioNode#followTls}. */
    SSLContext follow(TlsConfig stores) {
        Objects.requireNonNull(stores, "stores");
        if (stores == config.tls()) {
            return links.context();
        }
        LiveTls live = new LiveTls("clients of this member", false, stores, InstantSource.system());
        all.add(live);
        watch(live, stores);
        return live.context();
    }

    /** See {@link io.fginc.legio.LegioNode#reloadTls()}. */
    void reload() {
        if (all.isEmpty()) {
            throw new LegioException("This member has no TLS stores to read again");
        }
        LegioException refused = null;
        for (LiveTls live : all) {
            if (live == links && config.trustDirectory() != null) {
                continue; // its certificate is the identity the authority approved
            }
            try {
                live.reload();
            } catch (LegioException e) {
                if (refused == null) {
                    refused = e;
                } else {
                    refused.addSuppressed(e);
                }
            }
        }
        renewAll();
        if (refused != null) {
            throw refused;
        }
    }

    /** See {@link io.fginc.legio.LegioNode#reloadTls(TlsConfig)}. */
    void reload(TlsConfig stores) {
        Objects.requireNonNull(stores, "stores");
        if (links == null || config.trustDirectory() != null) {
            throw new LegioException(
                    links == null
                            ? "TLS is off on this member: turning it on takes a restart"
                            : "The certificate of a trusted node is issued by its authority: invite a new identity");
        }
        if (stores.peerVerification() != config.tls().peerVerification()) {
            throw new LegioException("Changing the peer verification takes a restart");
        }
        links.reload(stores);
        renewAll();
    }

    Optional<TlsStatus> status() {
        return all.stream()
                .map(LiveTls::status)
                .reduce((a, b) -> new TlsStatus(
                        a.expires().isBefore(b.expires()) ? a.expires() : b.expires(),
                        a.reloads() + b.reloads(),
                        a.failures() + b.failures(),
                        a.failure() == null ? b.failure() : a.failure()));
    }

    private void watch(LiveTls live, TlsConfig stores) {
        boolean reads = stores.reloadInterval().isPositive();
        scheduler.repeat(
                reads ? stores.reloadInterval() : IDLE_PERIOD,
                // on its own thread: files and connections must not hold up the timers
                () -> scheduler.execute("tls-reload", Node.guard(() -> tick(live, reads))));
    }

    private void tick(LiveTls live, boolean reads) {
        if (reads) {
            try {
                if (live.reload() && live == links && transport instanceof TcpTransport tcp) {
                    tcp.forgetRefusals();
                }
            } catch (LegioException refused) {
                // logged, and in the status
            }
        }
        live.warnBeforeExpiry();
        if (live == links) {
            long old = System.nanoTime() - LINK_AGE.toNanos();
            renew(live.loadedAt() - old > 0 ? live.loadedAt() : old);
        }
    }

    private void renewAll() {
        long now = System.nanoTime();
        if (transport instanceof TcpTransport tcp) {
            tcp.forgetRefusals();
        }
        scheduler.execute("tls-renew", Node.guard(() -> renew(now)));
    }

    /** One round at a time; a round that finds another one running waits, the links it needs may be done. */
    private void renew(long dialedBefore) {
        if (!(transport instanceof TcpTransport tcp)) {
            return;
        }
        try {
            if (renewing.tryLock(1, TimeUnit.MINUTES)) {
                try {
                    tcp.renewLinks(dialedBefore);
                } finally {
                    renewing.unlock();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
