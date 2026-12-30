package io.fginc.legio.api;

/**
 * No copy of the counter within reach holds everything a {@link CounterSession} has seen. The operation was
 * refused before it changed anything.
 *
 * <p>Usually the copies are only a little late: the same session works again once they have caught up. When
 * the member that held the missing changes is gone for good, they never come back: {@link CounterSession#restart()}
 * accepts the total as it is now.
 */
public final class StaleReplicaException extends LegioException {
    private static final long serialVersionUID = 1L;

    private final String counter;

    /**
     * @param counter the name of the counter
     * @param cause   the last refusal of a server, or {@code null}
     */
    public StaleReplicaException(String counter, Throwable cause) {
        super(
                "No copy of the counter " + counter
                        + " within reach holds everything this session has seen. Nothing was"
                        + " changed: try again later, or restart the session",
                cause);
        this.counter = counter;
    }

    /// {@return the name of the counter}
    public String counter() {
        return counter;
    }
}
