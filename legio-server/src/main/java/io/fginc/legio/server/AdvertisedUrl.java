package io.fginc.legio.server;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Locale;

/**
 * The base URL under which the other members, and the people browsing their consoles, reach this
 * node's HTTP API. {@link HttpApi} publishes it as the member attribute {@link HttpApi#URL_ATTRIBUTE}.
 *
 * <p>Without an override, the host is the address the API is bound to when it is bound to one
 * address, else the address this member advertises to the cluster ({@code LEGIO_PUBLIC_ADDRESS} or
 * the detected one), and the port is the port actually bound. Behind a proxy, a NAT, an ingress
 * or a Kubernetes service, set {@code LEGIO_HTTP_ADVERTISE}:
 * <ul>
 *   <li>a whole URL, kept as given: {@code https://legio-0.example.com/}</li>
 *   <li>a host, or a host and a port: {@code legio-0.legio}, {@code 10.1.2.3:30080}; the scheme is
 *       the API's ({@code https} when it serves TLS) and the port, when missing, the bound one</li>
 * </ul>
 */
final class AdvertisedUrl {

    private AdvertisedUrl() {}

    /**
     * @param advertise  the {@code LEGIO_HTTP_ADVERTISE} override; null or blank for none
     * @param scheme     {@code http} or {@code https}, as the API serves
     * @param bound      where the API listens
     * @param memberHost the host this member advertises to the cluster
     * @return a URL ending with {@code /}
     * @throws IllegalArgumentException when {@code advertise} is neither a URL nor a host[:port]
     */
    static String of(String advertise, String scheme, InetSocketAddress bound, String memberHost) {
        if (advertise != null && !advertise.isBlank()) {
            return override(advertise.strip(), scheme, bound.getPort());
        }
        InetAddress address = bound.getAddress();
        String host = address == null || address.isAnyLocalAddress() ? memberHost : address.getHostAddress();
        return url(scheme, host, bound.getPort());
    }

    /**
     * Whether another member can use the URL. An API bound to the loopback interface is for its own machine:
     * told to the other machines, its URL would lead them to themselves.
     */
    static boolean reachable(String advertise, InetSocketAddress bound, String memberHost) {
        return advertise != null && !advertise.isBlank()
                || !bound.getAddress().isLoopbackAddress()
                || loopback(memberHost);
    }

    private static boolean loopback(String host) {
        if (host.equalsIgnoreCase("localhost")) return true;
        try {
            return InetAddress.ofLiteral(host).isLoopbackAddress();
        } catch (IllegalArgumentException name) {
            return false;
        }
    }

    private static String override(String advertise, String scheme, int boundPort) {
        if (advertise.contains("://")) {
            try {
                URI uri = new URI(advertise);
                String given = uri.getScheme().toLowerCase(Locale.ROOT);
                if (uri.getHost() == null || !(given.equals("http") || given.equals("https"))) {
                    throw new IllegalArgumentException("LEGIO_HTTP_ADVERTISE must be an http(s) URL: " + advertise);
                }
                return advertise.endsWith("/") ? advertise : advertise + "/";
            } catch (URISyntaxException e) {
                throw new IllegalArgumentException("LEGIO_HTTP_ADVERTISE is not a URL: " + advertise, e);
            }
        }
        try {
            URI uri = new URI("http://" + advertise);
            if (uri.getHost() == null
                    || (uri.getPath() != null && !uri.getPath().isEmpty())) {
                throw new IllegalArgumentException("LEGIO_HTTP_ADVERTISE must be host or host:port: " + advertise);
            }
            return url(scheme, uri.getHost(), uri.getPort() < 0 ? boundPort : uri.getPort());
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("LEGIO_HTTP_ADVERTISE must be host or host:port: " + advertise, e);
        }
    }

    private static String url(String scheme, String host, int port) {
        boolean ipv6 = host.indexOf(':') >= 0 && !host.startsWith("[");
        return scheme + "://" + (ipv6 ? "[" + host + "]" : host) + ":" + port + "/";
    }
}
