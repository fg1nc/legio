package io.fginc.legio.server;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.UnknownHostException;
import java.util.Map;

/**
 * Where the HTTP API listens. {@code LEGIO_HTTP_BIND_ADDRESS} decides when it is set. Otherwise an API
 * that nothing protects stays on the loopback interface, and one with an authenticator takes every interface.
 */
final class HttpAddress {
    static final String VARIABLE = "LEGIO_HTTP_BIND_ADDRESS";
    static final InetAddress LOOPBACK = InetAddress.ofLiteral("127.0.0.1");

    /** Every IPv4 and IPv6 interface. */
    static final InetAddress ALL = new InetSocketAddress(0).getAddress();

    private HttpAddress() {}

    /**
     * The address in {@code LEGIO_HTTP_BIND_ADDRESS}, or null when it is unset or blank.
     *
     * @throws IllegalArgumentException when it is not an address of this machine, before the member starts
     */
    static InetAddress configured(Map<String, String> env) {
        String host = env.get(VARIABLE);
        return host == null || host.isBlank() ? null : local(host.strip());
    }

    private static InetAddress local(String host) {
        InetAddress address;
        try {
            address = InetAddress.getByName(host);
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException(
                    VARIABLE + ": '" + host + "' is neither an IP address nor a known host name (give no port)", e);
        }
        try {
            probe(new InetSocketAddress(address, 0));
        } catch (IOException | IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    VARIABLE + ": cannot listen on '" + host + "', which is not an address of this machine", e);
        }
        return address;
    }

    /** @param configured the address asked for, or null */
    static InetAddress choose(InetAddress configured, HttpSecurity security) {
        if (configured != null) return configured;
        return security.authenticator() == null ? LOOPBACK : ALL;
    }

    /** Binds and releases {@code address}, without listening. */
    static void probe(InetSocketAddress address) throws IOException {
        try (var socket = new Socket()) {
            // As a listening socket: a connection that has just ended does not hold the port.
            socket.setReuseAddress(true);
            socket.bind(address);
        }
    }
}
