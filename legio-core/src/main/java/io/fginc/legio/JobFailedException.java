package io.fginc.legio;

import io.fginc.legio.api.LegioException;

/// A job finished in the FAILED state. Its error belongs to the execution read by
/// [ClusterJobs#result], even if the name has since been reused.
public final class JobFailedException extends LegioException {
    private static final long serialVersionUID = 1L;

    /// @param error the error recorded by the job, or null if none was recorded
    public JobFailedException(String error) {
        super(error);
    }
}
