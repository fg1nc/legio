package io.fginc.legio.server.spi;

/**
 * Receives each administration change once it is answered, refusals included, besides the server's own
 * audit. Called on the thread of the request, by several at once: hand slow work to another thread. An
 * exception is logged and changes nothing for the caller.
 */
@FunctionalInterface
public interface AuditSink {
    void record(AdminAction action);
}
