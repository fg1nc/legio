package io.fginc.legio.internal.cluster;

import io.fginc.legio.Member;
import io.fginc.legio.internal.net.Hmac;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Discovery;
import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.SocketAddress;
import java.net.StandardProtocolFamily;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import javax.crypto.SecretKey;

/**
 * Every node announces {@code cluster name, uuid, host, port} on a multicast group each second and
 * listens to the others. TTL 1: the announcement stays on the local network segment.
 *
 * <p>With a cluster secret, each announcement ends with its HMAC-SHA256 tag (never the secret), and
 * announcements without a valid tag are ignored: a node of another cluster, or with another
 * secret, is never dialed. Each such node is logged once. A copied announcement only makes nodes
 * dial the announced address, where the connection handshake refuses whoever lacks the secret.
 *
 * <p>Without a secret (insecure, or TLS only), announcements cannot be authenticated: a host of
 * the segment keeps at most {@link #MAX_UNSIGNED_PER_HOST} candidates, the table at most
 * {@link #MAX_UNSIGNED_CANDIDATES}, the oldest making room, and TLS still refuses whoever is
 * dialed without a valid certificate.
 *
 * <p>Uses an IPv4 channel on purpose: the JDK's default dual-stack socket cannot send to an IPv4
 * group on macOS ("No route to host"). Multicast is often blocked on corporate Wi-Fi, in clouds,
 * between Docker hosts, and on macOS for processes denied "Local Network" access: use seeds there.
 */
public final class MulticastDiscovery implements Discovery {

    private static final System.Logger LOG = System.getLogger(MulticastDiscovery.class.getName());
    private static final String MAGIC = "LEGIO1";
    private static final long FORGET_AFTER_NANOS = TimeUnit.SECONDS.toNanos(10);

    static final int MAX_UNSIGNED_CANDIDATES = 1024;
    /** Unsigned candidates kept per announcing host, beyond loopback discovery: one host cannot fill the table. */
    static final int MAX_UNSIGNED_PER_HOST = 16;

    private final List<InetAddress> localAddresses;
    private final DatagramChannel channel;
    private final InetSocketAddress group;
    private final String clusterName;
    private final SecretKey secret;
    private final Set<String> ignored = ConcurrentHashMap.newKeySet();
    private final Member self;
    private final Clock clock;
    private final Scheduler scheduler;
    private final long readyAt;
    private final Map<Address, Long> seen = new ConcurrentHashMap<>();
    private final Scheduler.Cancellable announcer;
    /** Announced on loopback: only nodes of this machine can be reached, and only they are candidates. */
    private final boolean loopbackOnly;

    private volatile boolean closed;
    private volatile boolean warnedSend;

    public MulticastDiscovery(
            String groupAddress,
            int port,
            String clusterName,
            SecretKey secret,
            Member self,
            Duration joinWait,
            Clock clock,
            Scheduler scheduler)
            throws IOException {
        this.clusterName = clusterName;
        this.secret = secret;
        this.self = self;
        this.clock = clock;
        this.scheduler = scheduler;
        this.group = new InetSocketAddress(InetAddress.getByName(groupAddress), port);
        this.readyAt = clock.nanos() + joinWait.toNanos();

        this.loopbackOnly = loopback(self.host());
        NetworkInterface nif = chooseInterface(self.host());
        localAddresses = List.copyOf(Collections.list(nif.getInetAddresses()));
        channel = DatagramChannel.open(StandardProtocolFamily.INET);
        try {
            channel.setOption(StandardSocketOptions.SO_REUSEADDR, true);
            if (channel.supportedOptions().contains(StandardSocketOptions.SO_REUSEPORT)) {
                channel.setOption(StandardSocketOptions.SO_REUSEPORT, true);
            }
            channel.bind(new InetSocketAddress(port));
            channel.setOption(StandardSocketOptions.IP_MULTICAST_IF, nif);
            channel.setOption(StandardSocketOptions.IP_MULTICAST_LOOP, true);
            // A node announced on loopback is not reachable from other machines: its announcements stay here.
            channel.setOption(StandardSocketOptions.IP_MULTICAST_TTL, loopbackOnly ? 0 : 1);
            channel.join(group.getAddress(), nif);
        } catch (IOException e) {
            channel.close();
            throw e;
        }

        // Blocking socket reads: a real thread, outside the scheduler. Multicast never runs in a simulation.
        Thread.ofVirtual().name("legio-multicast").start(this::receiveLoop);
        announce();
        announcer = scheduler.repeat(Duration.ofSeconds(1), this::announce);
        LOG.log(
                System.Logger.Level.INFO,
                "Multicast discovery on " + groupAddress + ":" + port + " via " + nif.getName());
        if (secret == null && !loopbackOnly) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "Multicast announcements are not signed without a cluster secret: any host of the network"
                            + " segment can announce candidates (at most " + MAX_UNSIGNED_PER_HOST
                            + " each). Set a cluster secret (LEGIO_CLUSTER_SECRET), or use seeds");
        }
    }

    /** Whether {@code host} is a loopback address literal or name; read without a DNS lookup for literals. */
    private static boolean loopback(String host) {
        try {
            return InetAddress.getByName(host).isLoopbackAddress();
        } catch (IOException e) {
            return false;
        }
    }

    /**
     * The interface holding the announced address, else the first multicast-capable one that is up
     * (a loopback interface without multicast, as on Linux, is skipped for it).
     */
    private static NetworkInterface chooseInterface(String host) throws IOException {
        NetworkInterface own = NetworkInterface.getByInetAddress(InetAddress.getByName(host));
        if (own != null && (!own.isLoopback() || own.supportsMulticast())) {
            return own;
        }
        NetworkInterface fallback = null;
        for (NetworkInterface nif : Collections.list(NetworkInterface.getNetworkInterfaces())) {
            boolean ipv4 = Collections.list(nif.getInetAddresses()).stream().anyMatch(a -> a instanceof Inet4Address);
            if (nif.isUp() && nif.supportsMulticast() && ipv4) {
                if (!nif.isLoopback()) {
                    return nif;
                }
                fallback = nif;
            }
        }
        if (fallback == null) {
            throw new IOException("no network interface supports multicast");
        }
        return fallback;
    }

    @Override
    public List<Address> candidates() {
        long wait = readyAt - clock.nanos();
        if (wait > 0) {
            try {
                scheduler.sleep(Duration.ofNanos(wait));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        long now = clock.nanos();
        seen.values().removeIf(t -> now - t > FORGET_AFTER_NANOS);
        return List.copyOf(seen.keySet());
    }

    private void announce() {
        String text = String.join("\n", MAGIC, clusterName, self.uuid(), self.host(), Integer.toString(self.port()));
        if (secret != null) {
            text += "\n" + tag(text);
        }
        try {
            channel.send(ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8)), group);
        } catch (IOException e) {
            if (!closed && !warnedSend) {
                warnedSend = true;
                LOG.log(
                        System.Logger.Level.WARNING,
                        "Multicast announce failed (" + e
                                + "): other nodes will not find this one by multicast; configure LEGIO_SEEDS");
            }
        }
    }

    private void receiveLoop() {
        ByteBuffer buffer = ByteBuffer.allocate(1024);
        while (!closed) {
            buffer.clear();
            SocketAddress from;
            try {
                from = channel.receive(buffer);
            } catch (IOException e) {
                if (!closed) {
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "Multicast receive failed: " + e.getClass().getSimpleName());
                }
                continue;
            }
            if (from == null) {
                continue;
            }
            buffer.flip();
            String text = StandardCharsets.UTF_8.decode(buffer).toString();
            String[] parts = text.split("\n");
            if (parts.length < 5
                    || parts.length > 6
                    || !MAGIC.equals(parts[0])
                    || !clusterName.equals(parts[1])
                    || self.uuid().equals(parts[2])
                    || !signedAsExpected(text, parts, from)) {
                continue;
            }
            int port;
            try {
                port = Integer.parseInt(parts[4]);
            } catch (NumberFormatException ignored) {
                continue;
            }
            if (port < 1 || port > 65535) {
                continue;
            }
            String host = parts[3];
            if (secret == null) {
                InetAddress source = ((InetSocketAddress) from).getAddress();
                if (!acceptUnsigned(host, source, loopbackOnly, localAddresses)) {
                    continue;
                }
                rememberUnsigned(seen, new Address(host, port), clock.nanos(), loopbackOnly);
            } else if (!loopbackOnly || loopback(host)) {
                seen.put(new Address(host, port), clock.nanos());
            }
        }
    }

    /** Unsigned announcements never trigger name resolution. A TTL-zero local announcement can
     * arrive from the selected physical interface when the OS cannot multicast on loopback. */
    static boolean acceptUnsigned(String host, InetAddress source, boolean localOnly, List<InetAddress> local) {
        if (source == null) {
            return false;
        }
        if (!localOnly) {
            return host.equals(source.getHostAddress());
        }
        if (!source.isLoopbackAddress() && !local.contains(source)) {
            return false;
        }
        if ("localhost".equalsIgnoreCase(host)) {
            return true;
        }
        try {
            return InetAddress.ofLiteral(host).isLoopbackAddress();
        } catch (IllegalArgumentException ignored) {
            return false;
        }
    }

    /**
     * Records an unsigned candidate. Without a secret anyone on the network segment can announce,
     * so the table is bounded twice: {@link #MAX_UNSIGNED_PER_HOST} addresses per host (its
     * oldest one makes room), unless discovery stays on this machine, and
     * {@link #MAX_UNSIGNED_CANDIDATES} in all (the oldest one makes room). A real member announces
     * every second, so it stays among the newest and is never pushed out by a single host.
     *
     * <p>The receiver is the sole writer. candidates() can only remove expired entries.
     */
    static void rememberUnsigned(Map<Address, Long> addresses, Address candidate, long now, boolean localOnly) {
        if (addresses.containsKey(candidate)) {
            addresses.put(candidate, now);
            return;
        }
        if (!localOnly) {
            int sameHost = 0;
            for (Address known : addresses.keySet()) {
                if (known.host().equals(candidate.host())) {
                    sameHost++;
                }
            }
            if (sameHost >= MAX_UNSIGNED_PER_HOST) {
                forgetOldest(addresses, candidate.host());
            }
        }
        if (addresses.size() >= MAX_UNSIGNED_CANDIDATES) {
            forgetOldest(addresses, null);
        }
        addresses.put(candidate, now);
    }

    /** Removes the least recently heard candidate, of {@code host} only when it is not null. */
    private static void forgetOldest(Map<Address, Long> addresses, String host) {
        Address oldest = null;
        long oldestAt = Long.MAX_VALUE;
        for (Map.Entry<Address, Long> e : addresses.entrySet()) {
            if ((host == null || e.getKey().host().equals(host)) && e.getValue() < oldestAt) {
                oldest = e.getKey();
                oldestAt = e.getValue();
            }
        }
        if (oldest != null) {
            addresses.remove(oldest);
        }
    }

    private String tag(String announcement) {
        return Base64.getEncoder().encodeToString(Hmac.sign(secret, announcement.getBytes(StandardCharsets.UTF_8)));
    }

    /** Whether the announcement carries a valid tag when this node has a secret, and none otherwise. */
    private boolean signedAsExpected(String text, String[] parts, SocketAddress from) {
        boolean signed = parts.length == 6;
        if (secret == null) {
            if (signed) {
                ignoreOnce(from, "it has a cluster secret and this node has none");
            }
            return !signed;
        }
        if (!signed) {
            ignoreOnce(from, "it has no cluster secret");
            return false;
        }
        String body = text.substring(0, text.lastIndexOf('\n'));
        byte[] tag;
        try {
            tag = Base64.getDecoder().decode(parts[5]);
        } catch (IllegalArgumentException e) {
            tag = new byte[0];
        }
        if (!Hmac.verify(secret, tag, body.getBytes(StandardCharsets.UTF_8))) {
            ignoreOnce(from, "it holds another cluster secret");
            return false;
        }
        return true;
    }

    private void ignoreOnce(SocketAddress from, String why) {
        if (ignored.size() < 1024 && ignored.add(from + " " + why)) {
            LOG.log(System.Logger.Level.WARNING, "Ignoring multicast announcements of " + from + ": " + why);
        }
    }

    @Override
    public void close() {
        closed = true;
        announcer.cancel();
        try {
            channel.close();
        } catch (IOException ignored) {
            // closing anyway
        }
    }
}
