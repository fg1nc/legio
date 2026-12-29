package io.fginc.legio.compute.protocol;

import io.fginc.legio.Member;
import io.fginc.legio.engine.Compute;
import java.util.concurrent.CompletableFuture;

/// Compute for engines that say whose [quota][ComputeScheduling] their tasks count for. The payer is
/// a member id.
public interface PaidCompute extends Compute {
    /// Pays for what this thread submits: inside a task, the member that pays for the task, wherever
    /// it runs. Elsewhere, this member. Read it before moving to another thread.
    String payer();

    /// Submits for `payer`. The other `submit` does it for [#payer()].
    CompletableFuture<byte[]> submit(Member member, byte[] task, Context context, String payer);
}
