package io.fginc.legio.compute.protocol;

import io.fginc.legio.spi.ServiceDirectory;
import java.util.concurrent.CompletableFuture;

/// A point-in-time admission hint. Concurrent submissions still compete for the worker's slots.
public final class WorkerCapacity {
    /// Read-only operation on an advertised compute worker.
    public static final String OPERATION = "available-slot-v1";

    private WorkerCapacity() {}

    /// Checks the advertised process generation before asking whether another task can start.
    public static CompletableFuture<Boolean> available(ServiceDirectory directory, ServiceDirectory.Target target) {
        return directory.request(target, OPERATION, new byte[0]).thenApply(reply -> {
            if (reply.length != 1 || (reply[0] != 0 && reply[0] != 1)) {
                throw new IllegalStateException("Invalid worker capacity response");
            }
            return reply[0] == 1;
        });
    }
}
