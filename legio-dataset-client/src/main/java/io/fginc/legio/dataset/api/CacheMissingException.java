package io.fginc.legio.dataset.api;

import io.fginc.legio.api.LegioException;

/**
 * A task found a partition of a cached dataset missing from the cluster (lost with the members that
 * held it, or unpersisted meanwhile). The member that submitted the action runs the job again,
 * computing that dataset from its lineage; the application sees this exception only when that is
 * not possible.
 */
public final class CacheMissingException extends LegioException {

    private static final long serialVersionUID = 1L;

    private final String cache;

    CacheMissingException(String cache, String why) {
        super("Cached dataset " + cache + " is incomplete: " + why);
        this.cache = cache;
    }

    /// {@return the id of the cache that is incomplete}
    public String cache() {
        return cache;
    }
}
