package io.fginc.legio.nuntius;

import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import javax.net.ssl.SSLContext;

/** Immutable HTTP settings for one or more independent clients. */
public final class NuntiusConfig {
    public static final String SERVERS = "legio.client.servers";
    public static final String TOKEN = "legio.client.token";
    public static final String REQUEST_TIMEOUT = "legio.client.request-timeout";
    public static final String CONNECT_TIMEOUT = "legio.client.connect-timeout";
    public static final String SSL_CONTEXT_BEAN = "legioClientSslContext";

    private final Duration requestTimeout;
    private final Duration connectTimeout;
    private final SSLContext sslContext;

    /** Uses the timeout of each operation, a five-second connection timeout and the JDK TLS defaults. */
    public NuntiusConfig() {
        this(null, Duration.ofSeconds(5), null);
    }

    private NuntiusConfig(Duration requestTimeout, Duration connectTimeout, SSLContext sslContext) {
        this.requestTimeout = requestTimeout;
        this.connectTimeout = connectTimeout;
        this.sslContext = sslContext;
    }

    /** Returns a copy with this positive base timeout per HTTP request. Explicit server waits
     * are added to it. Readiness probes and session close retain their shorter upper bounds. */
    public NuntiusConfig requestTimeout(Duration timeout) {
        return new NuntiusConfig(positive(REQUEST_TIMEOUT, timeout), connectTimeout, sslContext);
    }

    /** Returns a copy with this positive timeout for establishing a new connection. */
    public NuntiusConfig connectTimeout(Duration timeout) {
        return new NuntiusConfig(requestTimeout, positive(CONNECT_TIMEOUT, timeout), sslContext);
    }

    /** Returns a copy with an initialized TLS context for this client's HTTPS calls, including probes. */
    public NuntiusConfig sslContext(SSLContext context) {
        return new NuntiusConfig(requestTimeout, connectTimeout, Objects.requireNonNull(context, "context"));
    }

    /** Connects directly without a readiness probe. Use a null token for anonymous access. */
    public Nuntius connect(URI server, String token) {
        return new Nuntius(server, token, null, this);
    }

    /** Selects a ready server before each operation, as in {@link Nuntius#connect(List, String)}. */
    public Nuntius connect(List<URI> servers, String token) {
        return new Nuntius(null, token, new ServerPool(servers, atMost(Duration.ofSeconds(2))), this);
    }

    /** Read comma-separated origins, an optional bearer token and optional ISO-8601 durations.
     * Absent properties return null. The caller owns the client and must close it when the application stops. */
    public static Nuntius connect(Function<String, String> property) {
        return connect(property, null);
    }

    /** As in {@link #connect(Function)}, with the application's optional client TLS context. */
    public static Nuntius connect(Function<String, String> property, SSLContext context) {
        String servers = property.apply(SERVERS);
        if (servers == null || servers.isBlank()) throw new IllegalArgumentException("Missing " + SERVERS);
        String token = property.apply(TOKEN);
        if (token != null && (token.isBlank() || token.chars().anyMatch(c -> c < 32 || c > 126)))
            throw new IllegalArgumentException("Invalid " + TOKEN);
        var config = new NuntiusConfig();
        String request = property.apply(REQUEST_TIMEOUT);
        if (request != null) config = config.requestTimeout(parse(REQUEST_TIMEOUT, request));
        String connect = property.apply(CONNECT_TIMEOUT);
        if (connect != null) config = config.connectTimeout(parse(CONNECT_TIMEOUT, connect));
        if (context != null) config = config.sslContext(context);
        return config.connect(
                Arrays.stream(servers.split(",", -1))
                        .map(String::strip)
                        .map(URI::create)
                        .toList(),
                token);
    }

    private static Duration parse(String name, String value) {
        try {
            return Duration.parse(value.strip());
        } catch (DateTimeParseException | ArithmeticException invalid) {
            throw new IllegalArgumentException("Expected an ISO-8601 duration for " + name);
        }
    }

    private static Duration positive(String name, Duration timeout) {
        if (timeout.isNegative() || timeout.isZero()) throw new IllegalArgumentException("Expected a positive " + name);
        return timeout;
    }

    Duration timeoutOr(Duration fallback) {
        return requestTimeout == null ? fallback : requestTimeout;
    }

    /** The historical one-hour limit already includes any wait for a lock or permits. */
    Duration longTimeout(int wait) {
        return requestTimeout == null ? Duration.ofHours(1) : requestTimeout.plusMillis(wait);
    }

    Duration atMost(Duration limit) {
        return requestTimeout != null && requestTimeout.compareTo(limit) < 0 ? requestTimeout : limit;
    }

    HttpClient httpClient() {
        var builder = HttpClient.newBuilder().connectTimeout(connectTimeout);
        if (sslContext != null) builder.sslContext(sslContext);
        return builder.build();
    }
}
