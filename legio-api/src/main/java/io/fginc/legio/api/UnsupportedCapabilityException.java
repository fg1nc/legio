package io.fginc.legio.api;

/**
 * The server does not know the operation, usually because it is older than the client. Nothing was
 * changed: update the server, or use another operation.
 */
public final class UnsupportedCapabilityException extends LegioException {
    private static final long serialVersionUID = 1L;

    private final String capability;

    /**
     * @param capability what is missing, one of {@link Capabilities}
     * @param cause      the server's refusal, or {@code null}
     */
    public UnsupportedCapabilityException(String capability, Throwable cause) {
        super("The server does not offer " + capability + ": update it. Nothing was changed", cause);
        this.capability = capability;
    }

    /// {@return the missing capability, one of the names in [Capabilities]}
    public String capability() {
        return capability;
    }
}
