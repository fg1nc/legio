package io.fginc.legio.api;

/** An operation could not complete: no owner answered in time, or a value could not be (de)serialized. */
public class LegioException extends RuntimeException {

    /// Describes a failed Legio operation to the caller.
    ///
    /// @param message explanation of the failure
    public LegioException(String message) {
        super(message);
    }

    /// Describes a failed Legio operation while retaining its underlying cause.
    ///
    /// @param message explanation of the failure
    /// @param cause underlying exception preserved for diagnosis
    public LegioException(String message, Throwable cause) {
        super(message, cause);
    }
}
