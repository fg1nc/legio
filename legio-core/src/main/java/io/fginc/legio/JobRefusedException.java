package io.fginc.legio;

import io.fginc.legio.api.LegioException;

/**
 * The cluster did not carry out a request about a detached job: a submission, a cancellation or a
 * removal. It recorded nothing. A request whose
 * outcome is not known ends with an {@link io.fginc.legio.api.UnknownOutcomeException} instead.
 */
public final class JobRefusedException extends LegioException {

    private static final long serialVersionUID = 1L;

    /** Why the job was refused. */
    public enum Reason {
        /** The identifier belongs to another definition, or to a job, schedule or service that is not detached. */
        CONFLICT,
        /**
         * The cluster cannot keep the job without its submitter: no member or not enough copies, a member in
         * maintenance, a read-only cluster, a side of a network cut that may not run detached jobs. The same request can succeed later.
         */
        UNAVAILABLE
    }

    private final String id;
    private final Reason reason;

    public JobRefusedException(String id, Reason reason, String message, Throwable cause) {
        super("Detached job " + id + " refused: " + message, cause);
        this.id = id;
        this.reason = reason;
    }

    /// {@return the identifier of the refused request}
    public String id() {
        return id;
    }

    /// {@return why the job was refused}
    public Reason reason() {
        return reason;
    }
}
