package io.fginc.legio.api;

/**
 * A write whose answer was lost: the request reached the entry's primary, or may have, but no answer
 * came back within {@code callTimeout} (the primary crashed or froze, the connection broke). The
 * write may have been applied, once, or not at all; Legio does not send it again, since a second
 * attempt would answer from the entry the first one may have written. Read the entry before deciding
 * whether to try again. A default {@code set} or {@code putAll} is sent again: every copy of the
 * partition keeps a receipt of it, so the attempt sent again is answered as the first one was. It
 * ends this way only when no copy can tell any more whether the lost attempt ran (receipt
 * forgotten, copy back from disk alone). Reads can always be sent again.
 *
 * <p>A write of a persistent map synced before its answer ends this way too when the disk of its primary fails
 * that sync: the primary has the write in memory, and a restart may bring back what was there before. It refuses
 * to read the entry until then.
 *
 * <p>A task ends this way when its caller lost track of it while the member running it stays in the
 * cluster: that member no longer knows the task (it restarted or dropped it) and its result never
 * came, or it has not answered for {@code operationTimeout}. The task may have run, once, or not at
 * all; {@link #map()} is then {@code null}.
 *
 * <p>So does a change of a consensus-backed counter, reference or latch that got no answer from a majority
 * in time, whose caller was interrupted or whose member stopped meanwhile: it is applied once or not at
 * all, possibly shortly after this failure. {@link #map()} is {@code null} there too.
 *
 * <p>An unlock or a semaphore release whose answer is lost may have returned a hold or permits.
 * A new call could release a second hold or more permits.
 *
 * <p>A write of a consensus-backed map or a transaction ends this way in the same cases.
 */
public final class UnknownOutcomeException extends LegioException {

    private static final long serialVersionUID = 1L;

    private final String map;

    /**
     * @param map       the map written to
     * @param operation what was written ({@code put}, {@code putIfAbsent}...)
     * @param cause     why the answer was lost
     */
    public UnknownOutcomeException(String map, String operation, Throwable cause) {
        super(
                "Unknown outcome of " + operation + " on " + map + ": its answer was lost ("
                        + (cause == null ? "no answer" : cause.getMessage())
                        + ") and it may have been applied; read the entry before trying again",
                cause);
        this.map = map;
    }

    /**
     * An operation other than a map write, a task for instance, whose outcome is unknown.
     *
     * @param message what was lost, and that the operation may have taken effect
     * @param cause   why, or {@code null}
     */
    public UnknownOutcomeException(String message, Throwable cause) {
        super(message, cause);
        this.map = null;
    }

    /// {@return the map written to, or `null` when the operation was not a map write}
    public String map() {
        return map;
    }
}
