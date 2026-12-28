package io.fginc.legio.internal.node;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.api.LegioException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;

/**
 * The rule that keeps a node without cluster secret nor TLS off the network: it may listen,
 * announce itself and look for seeds on loopback only, unless {@link LegioConfig#insecure()} says
 * otherwise. Without authentication, any host that reaches the cluster port can join, read and
 * change the maps and run code on the node. Applies to the built-in TCP transport only: a custom
 * {@link io.fginc.legio.spi.TransportFactory} decides where it listens.
 */
final class NetworkExposure {

    private static final System.Logger LOG = System.getLogger(NetworkExposure.class.getName());

    private NetworkExposure() {}

    /**
     * Checks {@code config}, whose node announces {@code publicHost}.
     *
     * @throws LegioException when an unauthenticated node would be reachable beyond loopback
     */
    static void check(LegioConfig config, String publicHost) {
        if (config.transportFactory() != null || config.nodeLinksAuthenticated()) {
            return;
        }
        List<String> exposed = new ArrayList<>();
        if (!loopback(config.bindAddress())) {
            exposed.add("listens on " + config.bindAddress());
        }
        if (!loopback(publicHost)) {
            exposed.add("announces " + publicHost);
        }
        for (String seed : config.seeds()) {
            if (!seedOnLoopback(seed)) {
                exposed.add("looks for seed " + seed);
            }
        }
        if (exposed.isEmpty()) {
            return;
        }
        if (config.insecure()) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "LEGIO_INSECURE=true: this node " + String.join(", ", exposed)
                            + " without cluster secret nor TLS. ANY host that reaches port " + config.port()
                            + " can join the cluster, read and change every map and RUN CODE on this node."
                            + " Set LEGIO_CLUSTER_SECRET and LEGIO_TLS_KEYSTORE instead.");
            return;
        }
        throw new LegioException("Refusing to start: this node " + String.join(", ", exposed)
                + " but has no cluster secret nor TLS, so any host that reaches port " + config.port()
                + " could join the cluster and run code on it. Set LEGIO_CLUSTER_SECRET (openssl rand -base64 32,"
                + " the same on every node) and preferably LEGIO_TLS_KEYSTORE; or keep the node on this machine"
                + " (LEGIO_BIND_ADDRESS=127.0.0.1, no other address); or, on a network where every host is"
                + " trusted, set LEGIO_INSECURE=true.");
    }

    /** The address a node announces by default: its bind address when that is loopback, else the detected one. */
    static String defaultPublicHost(LegioConfig config) {
        return loopback(config.bindAddress())
                ? config.bindAddress()
                : io.fginc.legio.internal.cluster.HostAddress.detect();
    }

    /** Whether every address of {@code host} is a loopback address; an unknown host is not. */
    static boolean loopback(String host) {
        try {
            for (InetAddress address : InetAddress.getAllByName(host)) {
                if (!address.isLoopbackAddress()) return false;
            }
            return true;
        } catch (UnknownHostException e) {
            return false;
        }
    }

    /** {@code host[:port]}; a seed whose name does not resolve may be anywhere, so it is not on loopback. */
    private static boolean seedOnLoopback(String seed) {
        String host = seed.strip();
        int colon = host.lastIndexOf(':');
        if (colon > 0 && host.indexOf(':') == colon) {
            host = host.substring(0, colon);
        }
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        return loopback(host);
    }
}
