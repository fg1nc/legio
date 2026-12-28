package io.fginc.legio;

import io.fginc.legio.spi.Address;
import java.io.Serializable;
import java.net.InetAddress;
import java.util.Objects;

/**
 * A node of the cluster, as the other nodes reach it.
 * The uuid is the node's stable identity: kept across restarts (see
 * {@link LegioConfig.Builder#dataDir(java.nio.file.Path)}), so a restarted process is the same member.
 *
 * <p>A {@code lite} member takes part in the cluster (member list, partition table, one-hop routing
 * of operations) but never holds a partition: starting or stopping it moves no data. See
 * {@link LegioConfig.Builder#liteMember(boolean)}.
 *
 * <p>The uuid and host are limited to 253 characters because peers exchange them and write them
 * into the restart baseline. An id or host name uses ASCII letters, digits, dots, underscores
 * and hyphens. The host can also be an IPv6 literal, optionally bracketed or scoped.
 *
 * <p>Serializable, so that a task can return the member it ran on.
 */
public record Member(String uuid, String host, int port, boolean lite) implements Serializable {

    private static final int MAX_LENGTH = 253;

    /// Identifies a cluster member by its node ID and advertised endpoint.
    ///
    /// @param uuid stable identifier shared with the member's peers
    /// @param host advertised host name or IP address
    /// @param port port used to reach the member
    /// @param lite whether this member participates without storing partitions
    public Member {
        checkId(uuid);
        checkHost(host);
    }

    public static void checkId(String uuid) {
        Objects.requireNonNull(uuid, "uuid");
        if (uuid.length() > MAX_LENGTH || !token(uuid)) {
            throw new IllegalArgumentException(
                    "Invalid member nodeId (uuid): expected 1 to 253 ASCII letters, digits, dots, underscores or hyphens");
        }
    }

    static void checkHost(String host) {
        Objects.requireNonNull(host, "host");
        if (host.length() > MAX_LENGTH || !(token(host) || ipv6(host))) {
            throw new IllegalArgumentException(
                    "Invalid member host: expected a host name or IP address of at most 253 characters");
        }
    }

    private static boolean token(String text) {
        if (text.isEmpty()) return false;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (!(c >= 'a' && c <= 'z'
                    || c >= 'A' && c <= 'Z'
                    || c >= '0' && c <= '9'
                    || c == '.'
                    || c == '-'
                    || c == '_')) return false;
        }
        return true;
    }

    // Never resolve a peer's name or look up a scope on this machine's network interfaces.
    private static boolean ipv6(String host) {
        String literal = host.startsWith("[") && host.endsWith("]") ? host.substring(1, host.length() - 1) : host;
        int scope = literal.indexOf('%');
        if (scope >= 0) {
            if (!token(literal.substring(scope + 1))) return false;
            literal = literal.substring(0, scope);
        }
        if (literal.indexOf(':') < 0 || literal.indexOf('[') >= 0 || literal.indexOf(']') >= 0) return false;
        try {
            InetAddress.ofLiteral(literal);
            return true;
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    /// {@return where the other nodes reach this member}
    public Address address() {
        return new Address(host, port);
    }

    @Override
    public String toString() {
        return host + ":" + port + " (" + uuid.substring(0, Math.min(8, uuid.length())) + ")" + (lite ? " lite" : "");
    }
}
