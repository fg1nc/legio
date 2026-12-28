package io.fginc.legio.batch;

import io.fginc.legio.api.LegioException;

/// Something a durable batch froze is absent, or its bytes changed. The batch stops instead of using
/// another version. Restore the objects map from a backup, or submit a new batch.
public final class MissingArtifactException extends LegioException {
    private static final long serialVersionUID = 1L;

    private final String artifact;

    MissingArtifactException(String artifact, String problem) {
        super("Frozen " + artifact + " " + problem, null);
        this.artifact = artifact;
    }

    /// {@return what is missing: its kind, then its name or SHA-256}
    public String artifact() {
        return artifact;
    }
}
