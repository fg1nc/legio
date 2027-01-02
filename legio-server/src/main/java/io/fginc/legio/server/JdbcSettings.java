package io.fginc.legio.server;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.jdbc.server.JdbcServer;
import io.fginc.legio.jdbc.server.internal.AccountNames;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.Predicate;

/** Validated before joining. No credentials in diagnostics or generated toString methods. */
record JdbcSettings(
        InetSocketAddress address,
        int maxRows,
        List<String> tables,
        List<String> writes,
        List<String> destructive,
        boolean discover,
        Map<String, Reader> readers) {
    record Reader(Predicate<String> verify, List<String> tables, List<String> writes, List<String> destructive) {}

    static JdbcSettings fromEnvironment(Map<String, String> env, HttpSecurity security) {
        if (!LegioConfig.Builder.booleanOf("LEGIO_JDBC", env.getOrDefault("LEGIO_JDBC", "false"))) return null;
        var host = env.getOrDefault("LEGIO_JDBC_BIND_ADDRESS", "127.0.0.1").strip();
        var address = new InetSocketAddress(host, number(env, "LEGIO_JDBC_PORT", 8765, 0, 65535));
        if (host.isEmpty() || address.isUnresolved())
            throw new IllegalArgumentException("Invalid LEGIO_JDBC_BIND_ADDRESS");
        int limit = number(env, "LEGIO_JDBC_MAX_ROWS", 100_000, 1, Integer.MAX_VALUE);
        var tables = env.containsKey("LEGIO_JDBC_TABLES") ? tables(env.get("LEGIO_JDBC_TABLES")) : List.<String>of();
        var writes = env.containsKey("LEGIO_JDBC_WRITABLE_TABLES")
                ? tables(env.get("LEGIO_JDBC_WRITABLE_TABLES"))
                : List.<String>of();
        var destructive = destructive(writes, env.get("LEGIO_JDBC_DESTRUCTIVE_TABLES"));
        boolean discover =
                LegioConfig.Builder.booleanOf("LEGIO_JDBC_DISCOVER", env.getOrDefault("LEGIO_JDBC_DISCOVER", "false"));
        var readers = new HashMap<String, Reader>();
        if (env.containsKey("LEGIO_JDBC_READERS") || env.containsKey("LEGIO_JDBC_READERS_FILE")) {
            if (!tables.isEmpty() || !writes.isEmpty())
                throw new IllegalArgumentException("Choose local JDBC tables or LEGIO_JDBC_READERS");
            for (String line :
                    env.getOrDefault("LEGIO_JDBC_READERS", "").lines().toList()) {
                if (line.isBlank()) continue;
                var parts = line.split(":", -1);
                if (parts.length < 3
                        || parts.length > 5
                        || (parts.length >= 4 && !parts[3].startsWith("write="))
                        || (parts.length == 5 && !parts[4].startsWith("destroy="))
                        || !parts[0].matches("[a-zA-Z0-9._-]+")
                        || AccountNames.reserved(parts[0])
                        || readers.containsKey(parts[0])
                        || parts[1].isBlank()
                        || parts[1].length() < HttpSecurity.MIN_TOKEN_LENGTH) {
                    throw new IllegalArgumentException(
                            "Invalid LEGIO_JDBC_READERS entry, expected user:password:tables with a unique user and at least 16 password characters");
                }
                var allowed = parts.length >= 4 ? tables(parts[3].substring(6)) : List.<String>of();
                byte[] secret = parts[1].getBytes(StandardCharsets.UTF_8);
                readers.put(
                        parts[0],
                        new Reader(
                                candidate -> MessageDigest.isEqual(secret, candidate.getBytes(StandardCharsets.UTF_8)),
                                tables(parts[2]),
                                allowed,
                                destructive(allowed, parts.length == 5 ? parts[4].substring(8) : null)));
            }
            if (readers.isEmpty()) throw new IllegalArgumentException("Empty LEGIO_JDBC_READERS");
        }
        // Only the started extensions tell whether one signs callers in: start() checks again.
        boolean extended = !env.getOrDefault(Extensions.VARIABLE, "").isBlank();
        boolean nobody = readers.isEmpty() && !extended;
        if (!address.getAddress().isLoopbackAddress() && (security.tls() == null || nobody)) {
            throw new IllegalArgumentException("Remote JDBC requires HTTPS and LEGIO_JDBC_READERS");
        }
        if (security.authenticator() != null && nobody)
            throw new IllegalArgumentException("Authenticated HTTP requires LEGIO_JDBC_READERS for JDBC");
        return new JdbcSettings(address, limit, tables, writes, destructive, discover, Map.copyOf(readers));
    }

    private static int number(Map<String, String> env, String key, int fallback, int min, int max) {
        try {
            int value = Integer.parseInt(env.getOrDefault(key, Integer.toString(fallback)));
            if (value >= min && value <= max) return value;
        } catch (NumberFormatException ignored) {
            // Report the option, never the supplied value.
        }
        throw new IllegalArgumentException(key + " must be between " + min + " and " + max);
    }

    private static List<String> destructive(List<String> writes, String raw) {
        if (raw == null) return List.of();
        var names = tables(raw);
        if (!writes.containsAll(names))
            throw new IllegalArgumentException("DROP and TRUNCATE require explicit write access to the same tables");
        return names;
    }

    private static List<String> tables(String names) {
        var list = Arrays.stream(names.split(",", -1)).map(String::strip).toList();
        var unique = new TreeSet<String>(String.CASE_INSENSITIVE_ORDER);
        for (String name : list) {
            if (name.isBlank()
                    || name.contains("*")
                    || name.startsWith(LegioConfig.RESERVED_MAP_PREFIX)
                    || !unique.add(name)) {
                throw new IllegalArgumentException("Expected distinct application map names in JDBC table list");
            }
        }
        return list;
    }

    /** Recognizes callers as the HTTP API does: the accounts of this service, then the sign-in of the extensions. */
    JdbcServer start(LegioNode node, HttpSecurity security, Extensions extensions, AdminAudit audit)
            throws IOException {
        var builder = JdbcServer.on(node)
                .bind(address)
                .maxRows(maxRows)
                .discoverMaps(discover)
                .audit(audit::jdbc);
        if (security.tls() != null) builder.tls(node.followTls(security.tls()));
        var signIn = extensions.jdbcSignIn();
        signIn.ifPresent(authenticator -> builder.signIn(authenticator, principal -> ((MapAccess) principal).jdbc()));
        if (readers.isEmpty() && signIn.isPresent()) {
            // The local lists are for anonymous callers, which a sign-in excludes. An extension left out must not
            // stop the member: the service then refuses everyone.
            if (extensions.signsIn() && !(tables.isEmpty() && writes.isEmpty()))
                throw new IllegalArgumentException(
                        "Choose local JDBC tables or an extension that signs callers in: " + Extensions.VARIABLE);
        } else if (readers.isEmpty()) {
            if (security.authenticator() != null)
                throw new IllegalArgumentException("Authenticated HTTP requires LEGIO_JDBC_READERS for JDBC");
            builder.localTables(tables.toArray(String[]::new))
                    .writableTables("", writes.toArray(String[]::new))
                    .destructiveTables("", destructive.toArray(String[]::new));
        } else {
            readers.forEach((name, reader) -> builder.reader(
                            name, reader.verify(), reader.tables().toArray(String[]::new))
                    .writableTables(name, reader.writes().toArray(String[]::new))
                    .destructiveTables(name, reader.destructive().toArray(String[]::new)));
        }
        return builder.start();
    }
}
