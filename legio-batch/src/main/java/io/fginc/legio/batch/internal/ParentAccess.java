package io.fginc.legio.batch.internal;

import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.protocol.ParentBatches;
import java.util.List;

/// Lets [ParentBatches] reach the durable batches without adding anything to their public API. Get a
/// [DurableBatches] first: its class serves this access when it loads.
public interface ParentAccess {
    /// @param packages as in [ParentBatches#on]
    ParentBatches of(DurableBatches batches, String parent, List<String> packages);

    /// As [ParentBatches#parents].
    List<String> parents(DurableBatches batches);

    static void serve(ParentAccess access) {
        Holder.access = access;
    }

    static ParentAccess get() {
        return Holder.access;
    }

    final class Holder {
        private static volatile ParentAccess access;

        private Holder() {}
    }
}
