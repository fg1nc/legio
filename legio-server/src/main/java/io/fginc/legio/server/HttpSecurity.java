package io.fginc.legio.server;

import com.sun.net.httpserver.Authenticator;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.TlsConfig;
import io.fginc.legio.jdbc.server.internal.SignInLimit;
import io.fginc.legio.server.spi.AuditSink;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * How the HTTP API is protected: HTTPS, and who may call it. Both are optional; the health
 * endpoints ({@code /health/live}, {@code /health/ready}) are always open, for the probes.
 *
 * @param tls           HTTPS with these stores, or {@code null} for plain HTTP
 * @param authenticator checks every request outside {@code /health}, or {@code null} for none
 * @param allowedHosts  the extra host names a request may address without a token, lower case
 *                      ({@code *}: any; see {@link BrowserGuard})
 * @param audit         also told of each administration change, besides {@link AdminAudit}
 * @param logOperations copy data and compute actions to the local log without their targets
 * @param operations    optional data and compute audit, separate from the administration history
 */
record HttpSecurity(
        TlsConfig tls,
        Authenticator authenticator,
        Set<String> allowedHosts,
        AuditSink audit,
        Optional<AuditSink> operations,
        boolean logOperations) {

    /** The shortest token accepted: rate limits cannot protect a short token. */
    static final int MIN_TOKEN_LENGTH = 16;

    /** Plain HTTP, no authentication: the default on a laptop. */
    static final HttpSecurity NONE = new HttpSecurity(null, null, Set.of(), action -> {}, Optional.empty(), false);

    HttpSecurity {
        allowedHosts = Set.copyOf(allowedHosts);
    }

    /**
     * From the variables:
     * <ul>
     *   <li>{@code LEGIO_HTTP_TLS}: {@code true} serves HTTPS; default {@code true} when the nodes use
     *       TLS. A managed member requires HTTPS and an HTTP credential.</li>
     *   <li>{@code LEGIO_HTTP_TLS_KEYSTORE}, {@code LEGIO_HTTP_TLS_KEYSTORE_PASSWORD}: the PKCS12
     *       key store of the HTTPS certificate, for one signed by an authority the API's clients
     *       trust; default the node's certificate</li>
     *   <li>{@code LEGIO_HTTP_TLS_CERTIFICATE}, {@code LEGIO_HTTP_TLS_PRIVATE_KEY}: the same as two PEM
     *       files, instead of the key store</li>
     *   <li>{@code LEGIO_HTTP_TOKEN}: optional operator token with unrestricted access, at least
     *       {@value #MIN_TOKEN_LENGTH} characters</li>
     *   <li>{@code LEGIO_HTTP_CLIENTS}: optional clients, one per line, for example
     *       {@code desk:token:read=prices,rw=orders} or {@code prometheus:token:metrics}, which only
     *       reads {@code GET /metrics}. May coexist with the operator. Same minimum length for each
     *       token.</li>
     *   <li>{@code LEGIO_HTTP_ALLOWED_HOSTS}: without a token, the host names a request may address
     *       besides IP addresses, {@code localhost} and the server's own names, separated by commas;
     *       {@code *} for any ({@link BrowserGuard})</li>
     * </ul>
     *
     * Setting either credential variable requires {@code Authorization: Bearer <token>}
     * on every request outside {@code /health}. A credential variable, or its {@code _FILE} form, set
     * but empty is refused rather than read as "no token".
     *
     * @throws IllegalArgumentException if HTTPS lacks a key store, or a credential is empty or invalid
     */
    static HttpSecurity fromEnvironment(Map<String, String> env) {
        return fromEnvironment(
                env,
                env.containsKey("LEGIO_TRUST_DIR")
                        ? LegioConfig.builder().environment(env).build().tls()
                        : TlsConfig.fromEnvironment(env));
    }

    static HttpSecurity fromEnvironment(Map<String, String> env, TlsConfig nodeTls) {
        boolean managed = env.containsKey("LEGIO_TRUST_DIR");
        String httpTls = value(env, "LEGIO_HTTP_TLS");
        boolean https = httpTls != null ? LegioConfig.Builder.booleanOf("LEGIO_HTTP_TLS", httpTls) : nodeTls != null;
        TlsConfig config = null;
        if (https) {
            config = TlsConfig.serverFromEnvironment(env, "LEGIO_HTTP_TLS_");
            if (config == null) config = nodeTls;
            if (config == null) {
                throw new IllegalArgumentException("LEGIO_HTTP_TLS=true needs a certificate: LEGIO_HTTP_TLS_KEYSTORE,"
                        + " LEGIO_HTTP_TLS_CERTIFICATE, LEGIO_TLS_KEYSTORE or LEGIO_TLS_CERTIFICATE");
            }
            config.load(null); // an unreadable store stops the server before the member starts
        }
        String token = credential(env, "LEGIO_HTTP_TOKEN");
        String clients = credential(env, "LEGIO_HTTP_CLIENTS");
        if (managed && (!https || token == null && clients == null))
            throw new IllegalArgumentException(
                    "Managed nodes require HTTPS and LEGIO_HTTP_TOKEN or LEGIO_HTTP_CLIENTS");
        String hosts = value(env, "LEGIO_HTTP_ALLOWED_HOSTS");
        Set<String> allowed = hosts == null
                ? Set.of()
                : Arrays.stream(hosts.split(","))
                        .map(h -> h.strip().toLowerCase(Locale.ROOT))
                        .filter(h -> !h.isEmpty())
                        .collect(Collectors.toUnmodifiableSet());
        return new HttpSecurity(
                config,
                token != null || clients != null ? new BearerTokenAuthenticator(token, clients) : null,
                allowed,
                NONE.audit(),
                NONE.operations(),
                LegioConfig.Builder.booleanOf(
                        "LEGIO_LOG_OPERATIONS", env.getOrDefault("LEGIO_LOG_OPERATIONS", "false")));
    }

    /**
     * A credential variable: {@code null} when neither it nor its {@code _FILE} form is set. Set but
     * empty is refused: an unfilled Secret must stop the server, never leave its API open.
     */
    private static String credential(Map<String, String> env, String name) {
        String v = env.get(name);
        if (v != null && !v.isBlank()) return name.equals("LEGIO_HTTP_TOKEN") ? v.trim() : v;
        if (v != null || env.containsKey(name + "_FILE")) {
            throw new IllegalArgumentException(name + " is set but empty: give the credential, or unset " + name
                    + " and " + name + "_FILE to serve the API without a token");
        }
        return null;
    }

    private static String value(Map<String, String> env, String name) {
        String v = env.get(name);
        return v == null || v.isBlank() ? null : v.trim();
    }

    HttpSecurity withSignInLimit() {
        return authenticator == null
                ? this
                : new HttpSecurity(tls, new SignInLimit(authenticator), allowedHosts, audit, operations, logOperations);
    }

    /** For the start log line: never the token. */
    String describe() {
        return (tls != null ? "HTTPS" : "HTTP") + (authenticator != null ? " with token" : "");
    }
}
