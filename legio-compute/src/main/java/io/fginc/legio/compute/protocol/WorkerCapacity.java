package io.fginc.legio.compute.protocol;

import io.fginc.legio.compute.PayerCapability;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.spi.ServiceDirectory;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/// A point-in-time admission hint. Concurrent submissions still compete for the worker's slots.
public final class WorkerCapacity {
    /// Read-only operation on an advertised compute worker. The payload is the id of the member that pays.
    public static final String OPERATION = "available-slot-v2";

    public static final String LEGACY_OPERATION = "available-slot-v1";

    private WorkerCapacity() {}

    /// Checks the advertised process generation before asking whether another task paid by `payer`
    /// can start: a slot is free and the quota of its application is not used up.
    ///
    /// @param payer member id, as given by [PaidCompute#payer()]
    public static CompletableFuture<Boolean> available(
            ServiceDirectory directory, ServiceDirectory.Target target, String payer) {
        boolean quotas = directory
                .targets(target.capability(), Set.of(PayerCapability.PAYER))
                .contains(target);
        byte[] request = quotas ? Codec.encode(out -> out.writeUTF(payer)) : new byte[0];
        return directory
                .request(target, quotas ? OPERATION : LEGACY_OPERATION, request)
                .thenApply(reply -> {
                    if (reply.length != 1 || (reply[0] != 0 && reply[0] != 1)) {
                        throw new IllegalStateException("Invalid worker capacity response");
                    }
                    return reply[0] == 1;
                });
    }
}
