package io.fginc.legio.nuntius;

import java.net.URI;
import java.util.Arrays;
import java.util.function.Function;

/** Common configuration for dependency injection integrations. */
public final class NuntiusConfig {
    public static final String SERVERS = "legio.client.servers";
    public static final String TOKEN = "legio.client.token";

    private NuntiusConfig() {}

    /** Read comma-separated origins and an optional bearer token. Absent properties return null.
     * The caller owns the client and must close it when the application stops. */
    public static Nuntius connect(Function<String, String> property) {
        String servers = property.apply(SERVERS);
        if (servers == null || servers.isBlank()) throw new IllegalArgumentException("Missing " + SERVERS);
        String token = property.apply(TOKEN);
        if (token != null && (token.isBlank() || token.chars().anyMatch(c -> c < 32 || c > 126)))
            throw new IllegalArgumentException("Invalid " + TOKEN);
        return Nuntius.connect(
                Arrays.stream(servers.split(",", -1))
                        .map(String::strip)
                        .map(URI::create)
                        .toList(),
                token);
    }
}
