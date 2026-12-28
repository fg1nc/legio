package io.fginc.legio.internal.net;

import java.io.IOException;

/**
 * A request the peer never ran: no connection reached it, or it was stopping and refused to serve.
 * Sending the request again cannot apply it twice, unlike after any other {@link IOException} of
 * {@link Messenger#call}, where the peer may have run it and only the answer was lost.
 */
public final class Undelivered extends IOException {

    Undelivered(String message, Throwable cause) {
        super(message, cause);
    }
}
