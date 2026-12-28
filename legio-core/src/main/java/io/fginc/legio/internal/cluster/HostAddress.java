package io.fginc.legio.internal.cluster;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.Collections;

/** Picks the address announced to other nodes when none is configured. */
public final class HostAddress {

    private HostAddress() {}

    /**
     * First IPv4 LAN address, preferring physical interfaces ({@code en*}, {@code eth*}, {@code wl*})
     * over VPN tunnels and bridges; loopback when the machine has no network.
     */
    public static String detect() {
        String best = null;
        int bestRank = Integer.MAX_VALUE;
        try {
            for (NetworkInterface nif : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                if (!nif.isUp() || nif.isLoopback() || nif.isVirtual() || nif.isPointToPoint()) {
                    continue;
                }
                String name = nif.getName();
                boolean physical = name.startsWith("en") || name.startsWith("eth") || name.startsWith("wl");
                for (InetAddress address : Collections.list(nif.getInetAddresses())) {
                    if (!(address instanceof Inet4Address)
                            || address.isLoopbackAddress()
                            || address.isLinkLocalAddress()) {
                        continue;
                    }
                    int rank = (physical ? 0 : 2) + (address.isSiteLocalAddress() ? 0 : 1);
                    if (rank < bestRank) {
                        bestRank = rank;
                        best = address.getHostAddress();
                    }
                }
            }
        } catch (SocketException e) {
            return InetAddress.getLoopbackAddress().getHostAddress();
        }
        return best != null ? best : InetAddress.getLoopbackAddress().getHostAddress();
    }
}
