package io.fginc.legio.server.spi;

import java.time.Instant;

/**
 * An administration, data or compute request, or an observed execution event. It never holds a URL, a header, an argument,
 * an SQL text or an error message, which could carry a secret.
 *
 * @param time       when the request arrived or the event was observed
 * @param member     the UUID of the member that answered or reported the event
 * @param generation the start of that member
 * @param source     the IP address of the caller or proxy, empty for an execution event
 * @param actor      who asked: {@code operator}, the name of a client or of a JDBC account, {@code <extension>:<name>},
 *                   {@code anonymous} on a server without access control, {@code unauthenticated} when refused,
 *                   {@code cluster} for an execution event
 * @param action     such as {@code state.frozen} or {@code persistence.backup}
 * @param result     {@code accepted}, {@code refused} or {@code error} for HTTP and JDBC, otherwise the event from
 *                   {@link ServerExtension#executionAudit()}
 * @param status     the HTTP status answered, zero for an execution event. JDBC answers 500 for every statement that
 *                   fails: read {@code result} to tell a refusal from an error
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
