package io.fginc.legio.spi;

import java.util.Objects;

/** Host and port a node is reached on. */
public record Address(String host, int port) {

    /// Pairs a host name or IP address with the port used to reach a peer.
    ///
    /// @param host advertised host name or IP address
    /// @param port port used to reach the member
    public Address {
        Objects.requireNonNull(host, "host");
    }

    @Override
    public String toString() {
        return host + ":" + port;
    }
}
