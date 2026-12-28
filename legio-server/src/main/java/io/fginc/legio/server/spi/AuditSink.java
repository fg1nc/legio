package io.fginc.legio.server.spi;

/**
 * Receives each subscribed HTTP action once it is done and before it is answered, refusals included, besides
 * the server's own audit. An unknown caller is refused first, then recorded. Called on the thread of the
 * request, by several at once: the caller waits for this method, so limit how long it can take. An exception
 * is logged and changes nothing for the caller.
 */
@FunctionalInterface
public interface AuditSink {
    void record(AdminAction action);
}
