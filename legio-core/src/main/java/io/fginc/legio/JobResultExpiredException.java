package io.fginc.legio;

import io.fginc.legio.api.LegioException;

/**
 * The detached job succeeded, but its result is no longer available.
 * The job identifier remains reserved until {@link ClusterJobs#remove}.
 */
public final class JobResultExpiredException extends LegioException {
    private static final long serialVersionUID = 1L;

    public JobResultExpiredException(String id) {
        super("Job result expired: " + id);
    }
}
