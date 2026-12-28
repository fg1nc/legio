package io.fginc.legio.server.spi;

import java.time.Instant;

/**
 * An administration, data or compute request, accepted or not. It never holds a URL, a header, an argument or an
 * error message, which could carry a secret.
 *
 * @param time       when the request arrived
 * @param member     the UUID of the member that answered
 * @param generation the start of that member
 * @param source     the IP address of the caller, or of its proxy
 * @param actor      who asked: {@code operator}, the name of a client, {@code <extension>:<name>},
 *                   {@code anonymous} on a server without access control, {@code unauthenticated} when refused
 * @param action     such as {@code state.frozen} or {@code persistence.backup}
 * @param result     {@code accepted}, {@code refused} or {@code error}
 * @param status     the HTTP status answered
 */
public record AdminAction(
        Instant time,
        String member,
        long generation,
        String source,
        String actor,
        String action,
        String result,
        int status) {}
