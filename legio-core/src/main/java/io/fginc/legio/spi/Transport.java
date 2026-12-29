package io.fginc.legio.spi;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/**
 * Carries opaque request and response payloads between nodes. Legio encodes its messages itself;
 * a transport only moves bytes.
 *
 * <p>Contract: every request gets exactly one response or a failed future (timeout, broken
 * connection, unreachable peer). Requests may be served concurrently and answered out of order.
 */
public interface Transport extends AutoCloseable {

    /// {@return port the transport listens on, announced to the other nodes}
    int port();

    /// Starts serving incoming requests with `handler`. Called once.
    ///
    /// @param handler callback for processing incoming requests
    void start(RequestHandler handler);

    /// Sends `payload` to `to`; completes with the response payload. Fails with a
    /// [java.net.ConnectException] only when the payload certainly never reached the peer (no connection
    /// could be opened in time): Legio then sends again a write it would otherwise report as of unknown
    /// outcome. When the host answers that nobody listens there, that failure is a
    /// [ConnectionRefusedException], which speeds up the detection of a dead member.
    /// Any other failure means the peer may have received it. The payload may still be waiting to
    /// leave when this returns: it must not change afterwards.
    ///
    /// @param to remote endpoint to contact
    /// @param payload request bytes to transmit
    /// @param timeout time budget for receiving a reply
    /// @return a future containing the encoded response
    CompletableFuture<byte[]> request(Address to, byte[] payload, Duration timeout);

    /** Stops listening and fails pending requests. Idempotent. */
    @Override
    void close();
}
