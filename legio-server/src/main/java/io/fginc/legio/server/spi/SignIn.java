package io.fginc.legio.server.spi;

import java.net.InetAddress;
import java.util.Optional;

/**
 * Recognizes the caller of an HTTP or JDBC request. Asked for each request that carries no valid token or
 * JDBC account of the server, by several threads at once: answer from memory whenever possible. An exception
 * counts as a refusal.
 *
 * <p>JDBC speaks HTTP. The Legio driver sends its {@code user} and {@code password} as
 * {@code Authorization: Basic}, page fetches included: only a sign-in that knows this form lets its callers use SQL.
 */
@FunctionalInterface
public interface SignIn {

    /** Who the caller is and what they may do, or empty when this request does not prove it. */
    Optional<Access> signIn(Request request);

    /** What a sign-in may read. */
    interface Request {

        /**
         * A header, by its name in any case. Empty when it is absent or repeated, and always for
         * {@code Cookie}: browsers add it to the requests other sites make them send.
         */
        Optional<String> header(String name);

        /** The other end of the connection: the proxy, when there is one. */
        InetAddress source();

        /** Whether the request came over HTTPS. */
        boolean secure();
    }
}
