package io.fginc.legio.internal.cluster;

import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.Discovery;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;

/**
 * Fixed {@code host[:port]} list, resolved at every call: a DNS name with several records (Docker
 * Compose service, Kubernetes headless service) yields every node behind it. A seed without port
 * yields the default port and the two next ones.
 */
public final class SeedDiscovery implements Discovery {

    private static final System.Logger LOG = System.getLogger(SeedDiscovery.class.getName());

    private final List<String> seeds;
    private final int defaultPort;

    public SeedDiscovery(List<String> seeds, int defaultPort) {
        this.seeds = List.copyOf(seeds);
        this.defaultPort = defaultPort;
    }

    @Override
    public List<Address> candidates() {
        List<Address> result = new ArrayList<>();
        for (String seed : seeds) {
            String host = seed;
            List<Integer> ports = List.of(defaultPort, defaultPort + 1, defaultPort + 2);
            int colon = seed.lastIndexOf(':');
            if (colon > 0 && seed.indexOf(':') == colon) {
                host = seed.substring(0, colon);
                ports = List.of(Integer.parseInt(seed.substring(colon + 1)));
            }
            try {
                for (InetAddress address : InetAddress.getAllByName(host)) {
                    for (int port : ports) {
                        result.add(new Address(address.getHostAddress(), port));
                    }
                }
            } catch (UnknownHostException e) {
                String unresolved = host;
                LOG.log(System.Logger.Level.DEBUG, () -> "Seed " + unresolved + " does not resolve yet");
            }
        }
        return result;
    }
}
