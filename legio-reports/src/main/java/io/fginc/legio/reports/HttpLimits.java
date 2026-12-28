package io.fginc.legio.reports;

import java.util.Map;

/**
 * Connection limits of the JDK's HTTP servers ({@code legio-server}'s API, {@code legio-console
 * --ui}). Without them a client that opens connections and never finishes its request headers keeps
 * each one forever, before any authentication, until the process runs out of file descriptors, which
 * it shares with the cluster port.
 * <ul>
 *   <li>{@code LEGIO_HTTP_MAX_CONNECTIONS} (default {@value #DEFAULT_MAX_CONNECTIONS}): open
 *       connections per server; a new one beyond is closed at once;</li>
 *   <li>{@code LEGIO_HTTP_REQUEST_TIMEOUT} (seconds, default {@value #DEFAULT_REQUEST_TIMEOUT}): a
 *       request, headers and body, must arrive within this time, or its connection is closed; an
 *       upload must fit in it. The answer is not limited: an event stream lasts as long as its
 *       reader.</li>
 * </ul>
 * The JDK reads them once, when the first HTTP server of the process starts, from the system
 * properties {@code jdk.httpserver.maxConnections} and {@code sun.net.httpserver.maxReqTime}: a
 * property given on the command line ({@code -D}) wins over the variable. Connections that send
 * nothing are closed after {@code sun.net.httpserver.idleInterval} (30 s by default).
 */
public final class HttpLimits {

    /** Open connections per server, by default. */
    public static final int DEFAULT_MAX_CONNECTIONS = 512;

    /** Seconds a request may take to arrive, by default. */
    public static final int DEFAULT_REQUEST_TIMEOUT = 60;

    static final String MAX_CONNECTIONS = "jdk.httpserver.maxConnections";
    static final String REQUEST_TIMEOUT = "sun.net.httpserver.maxReqTime";

    private HttpLimits() {}

    /**
     * Sets the limits from {@code env} unless the system properties already hold them. Call it before
     * the process's first HTTP server; later calls change nothing the JDK has read.
     *
     * @throws IllegalArgumentException when a variable is not a positive number; the message names it
     */
    public static synchronized void install(Map<String, String> env) {
        int connections = positive(env, "LEGIO_HTTP_MAX_CONNECTIONS", DEFAULT_MAX_CONNECTIONS);
        int timeout = positive(env, "LEGIO_HTTP_REQUEST_TIMEOUT", DEFAULT_REQUEST_TIMEOUT);
        if (System.getProperty(MAX_CONNECTIONS) == null)
            System.setProperty(MAX_CONNECTIONS, Integer.toString(connections));
        if (System.getProperty(REQUEST_TIMEOUT) == null) System.setProperty(REQUEST_TIMEOUT, Integer.toString(timeout));
    }

    /** The open connections a server of this process accepts. */
    public static int maxConnections() {
        return Integer.getInteger(MAX_CONNECTIONS, DEFAULT_MAX_CONNECTIONS);
    }

    private static int positive(Map<String, String> env, String name, int fallback) {
        String value = env.get(name);
        if (value == null || value.isBlank()) return fallback;
        try {
            int n = Integer.parseInt(value.strip());
            if (n > 0) return n;
        } catch (NumberFormatException e) {
            // reported below
        }
        throw new IllegalArgumentException(name + ": expected a positive number, not '" + value + "'");
    }
}
