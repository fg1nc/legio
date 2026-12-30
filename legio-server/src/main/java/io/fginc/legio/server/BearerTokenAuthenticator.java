package io.fginc.legio.server;

import com.sun.net.httpserver.Authenticator;
import com.sun.net.httpserver.HttpExchange;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/** Bearer credentials are matched against every configured token, never logged or returned. */
final class BearerTokenAuthenticator extends Authenticator {
    static final String CHALLENGE = "Bearer realm=\"legio\"";
    private static final String PREFIX = "Bearer ";

    private record Credential(byte[] token, MapAccess identity) {}

    private final List<Credential> credentials;

    BearerTokenAuthenticator(String operator, String clients) {
        var entries = new ArrayList<Credential>();
        if (operator != null) {
            if (operator.length() < HttpSecurity.MIN_TOKEN_LENGTH) {
                throw new IllegalArgumentException(
                        "LEGIO_HTTP_TOKEN must have at least " + HttpSecurity.MIN_TOKEN_LENGTH + " characters");
            }
            entries.add(new Credential(bytes(operator), MapAccess.operator()));
        }
        if (clients != null) {
            var names = new HashSet<String>();
            int number = 0;
            for (String line : clients.lines().toList()) {
                number++;
                String[] parts = line.split(":", 3);
                if (parts.length != 3 || !names.add(parts[0]) || !parts[1].matches("[!-9;-~]+"))
                    throw MapAccess.invalid();
                if (parts[1].length() < HttpSecurity.MIN_TOKEN_LENGTH) {
                    throw new IllegalArgumentException("Invalid LEGIO_HTTP_CLIENTS: the token of line " + number
                            + " must have at least " + HttpSecurity.MIN_TOKEN_LENGTH + " characters");
                }
                byte[] token = bytes(parts[1]);
                if (entries.stream().anyMatch(c -> MessageDigest.isEqual(c.token(), token))) throw MapAccess.invalid();
                entries.add(new Credential(token, MapAccess.client(parts[0], parts[2])));
            }
        }
        if (entries.isEmpty() || clients != null && clients.isBlank()) throw MapAccess.invalid();
        credentials = List.copyOf(entries);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public Result authenticate(HttpExchange exchange) {
        var headers = exchange.getRequestHeaders().get("Authorization");
        if (headers != null && headers.size() == 1) {
            String header = headers.getFirst();
            if (header.regionMatches(true, 0, PREFIX, 0, PREFIX.length())) {
                byte[] supplied = bytes(header.substring(PREFIX.length()).trim());
                MapAccess identity = null;
                for (Credential c : credentials) {
                    if (MessageDigest.isEqual(c.token(), supplied)) identity = c.identity();
                }
                if (identity != null) return new Success(identity);
            }
        }
        exchange.getResponseHeaders().set("WWW-Authenticate", CHALLENGE);
        return new Failure(401);
    }
}
