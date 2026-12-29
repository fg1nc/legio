package io.fginc.legio.spi;

import java.net.ConnectException;

/**
 * The host of a peer answered that nobody listens at its address: the peer's process is gone, or not
 * started yet. A {@link Transport} fails a request with it only in that case, never because an
 * answer is late or a host cannot be reached: Legio takes it as a sign that a member died, and
 * confirms it with other members instead of waiting for the suspicion timeout. A transport that
 * cannot tell throws a plain {@link ConnectException}.
 */
public final class ConnectionRefusedException extends ConnectException {

    private static final long serialVersionUID = 1L;

    /// Describes the refused connection.
    ///
    /// @param peer address nobody listens at
    public ConnectionRefusedException(Address peer) {
        super("Connection refused: nobody listens at " + peer);
    }
}
