package io.fginc.legio.internal.partition;

import io.fginc.legio.ReplicaState;
import java.util.Objects;

/** One partition copy a node holds: its state and the highest epoch the node knows for the partition. */
public record CopyStatus(int partition, ReplicaState state, long epoch) {

    public CopyStatus {
        Objects.requireNonNull(state, "state");
    }
}
