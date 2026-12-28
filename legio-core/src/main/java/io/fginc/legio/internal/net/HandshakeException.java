package io.fginc.legio.internal.net;

import java.net.ConnectException;

/**
 * A connection refused while it opened: wrong or missing certificate, TLS on one side only, wrong
 * cluster secret, another protocol. The message says which, in words an operator can act on. A
 * {@link ConnectException}: no request went through the refused connection.
 */
public final class HandshakeException extends ConnectException {

    private static final long serialVersionUID = 1L;

    /** What went wrong, so that a transport can log each kind of refusal once per peer. */
    public enum Reason {
        TLS_FAILED,
        TLS_REQUIRED,
        TLS_UNEXPECTED,
        SECRET_MISSING,
        SECRET_UNEXPECTED,
        SECRET_WRONG,
        NOT_LEGIO,
        VERSION
    }

    private final Reason reason;

    HandshakeException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    HandshakeException(Reason reason, String message, Throwable cause) {
        super(message);
        initCause(cause);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
