package io.fginc.legio.server;

import com.sun.net.httpserver.Filter;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * Keeps the pages of other web sites away from an HTTP API that asks for no token. Without a token,
 * the browser of anyone who can reach the API is a way in: a page of another site may send it a
 * form, and a page whose name it re-points to this address (DNS rebinding) may read it.
 * <ul>
 *   <li>{@code Host} must name this server: an IP address, {@code localhost}, the host of its
 *       published URL or of its member, or a name of {@code LEGIO_HTTP_ALLOWED_HOSTS}
 *       ({@code *}: any). Otherwise 403.</li>
 *   <li>A request that may write (any method but {@code GET}, {@code HEAD} and {@code OPTIONS})
 *       and carries an {@code Origin} must come from this server's own pages: an origin of the
 *       same host and port as {@code Host}, or whose host is in {@code LEGIO_HTTP_ALLOWED_HOSTS}.
 *       Otherwise 403. Browsers always send {@code Origin} on such requests; other clients
 *       usually send none.</li>
 * </ul>
 * With a token, neither check applies: another site's page cannot add the token to its requests.
 */
final class BrowserGuard extends Filter {

    private final Set<String> hosts;
    private final Set<String> configured;
    private final boolean anyHost;

    /**
     * @param configured the names of {@code LEGIO_HTTP_ALLOWED_HOSTS}, lower case; {@code *} for any
     * @param own        the host names this server is known by (its published URL's, its member's)
     */
    BrowserGuard(Set<String> configured, java.util.Collection<String> own) {
        this.configured = Set.copyOf(configured);
        this.anyHost = configured.contains("*");
        Set<String> all = new HashSet<>(configured);
        all.add("localhost");
        for (String host : own) {
            if (host != null && !host.isBlank()) all.add(normalize(host));
        }
        this.hosts = Set.copyOf(all);
    }

    @Override
    public void doFilter(HttpExchange ex, Chain chain) throws IOException {
        String hostHeader = ex.getRequestHeaders().getFirst("Host");
        String host = hostHeader == null ? null : hostName(hostHeader);
        if (host == null || !allowedHost(host)) {
            Http.sendError(
                    ex, 403, "Host not allowed: use this server's address, set LEGIO_HTTP_ALLOWED_HOSTS or a token");
            return;
        }
        if (writes(ex.getRequestMethod())) {
            String origin = ex.getRequestHeaders().getFirst("Origin");
            if (origin != null && !sameOrigin(origin, hostHeader)) {
                Http.sendError(ex, 403, "Cross-site request refused: set a token to call this API from another site");
                return;
            }
        }
        chain.doFilter(ex);
    }

    @Override
    public String description() {
        return "Refuses other sites' requests when no token is required";
    }

    private static boolean writes(String method) {
        return !(method.equals("GET") || method.equals("HEAD") || method.equals("OPTIONS"));
    }

    boolean allowedHost(String host) {
        return anyHost || hosts.contains(host) || ipLiteral(host);
    }

    /** Same host and port as {@code Host}, or a configured host: {@code null} and other schemes are not. */
    private boolean sameOrigin(String origin, String hostHeader) {
        try {
            URI uri = new URI(origin.strip());
            if (uri.getRawAuthority() == null || !("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()))) {
                return false;
            }
            String authority = uri.getRawAuthority().toLowerCase(Locale.ROOT);
            if (authority.equals(hostHeader.strip().toLowerCase(Locale.ROOT))) return true;
            String host = hostName(authority);
            return host != null && (anyHost || configured.contains(host));
        } catch (URISyntaxException e) {
            return false;
        }
    }

    /** The host of a {@code Host} header or an authority, lower case, without port or brackets; null if malformed. */
    static String hostName(String authority) {
        String value = authority.strip();
        if (value.contains("@")) return null;
        String host;
        if (value.startsWith("[")) {
            int end = value.indexOf(']');
            if (end < 0) return null;
            host = value.substring(1, end);
            String rest = value.substring(end + 1);
            if (!rest.isEmpty() && !rest.matches(":[0-9]{1,5}")) return null;
        } else {
            int colon = value.lastIndexOf(':');
            if (colon >= 0 && value.indexOf(':') != colon) return null;
            host = colon < 0 ? value : value.substring(0, colon);
            if (colon >= 0 && !value.substring(colon + 1).matches("[0-9]{1,5}")) return null;
        }
        return host.isEmpty() ? null : normalize(host);
    }

    private static String normalize(String host) {
        String h = host.strip().toLowerCase(Locale.ROOT);
        if (h.startsWith("[") && h.endsWith("]")) h = h.substring(1, h.length() - 1);
        return h.endsWith(".") ? h.substring(0, h.length() - 1) : h;
    }

    /** A page cannot re-point an address to this server: only a name can be. */
    private static boolean ipLiteral(String host) {
        if (!host.matches("[0-9.]+") && !host.contains(":")) return false;
        try {
            InetAddress.ofLiteral(host);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
}
