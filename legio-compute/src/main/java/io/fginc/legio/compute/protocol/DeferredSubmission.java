package io.fginc.legio.compute.protocol;

import io.fginc.legio.Mandatum;
import java.util.concurrent.CompletableFuture;

/// What [SubmissionQueue] needs to send a task from its own thread as if the thread that enqueued it
/// had sent it: the same payer, and a future that gives the slot back while a task waits for it.
/// The executor of a member implements it. With any other [io.fginc.legio.ClusterExecutor], the queue sends with
/// `submit` alone, as seen from its own thread.
public interface DeferredSubmission {
    /// Who pays for the tasks this thread sends, as [PaidCompute#payer()] says. Read it on the
    /// thread that enqueues the task.
    String payer();

    /// Like [io.fginc.legio.ClusterExecutor#submit], paid by `payer`.
    ///
    /// @param payer member id, as given by [#payer()]
    <R> CompletableFuture<R> submit(Mandatum<R> task, String payer);

    /// A future that completes as `source` does. A task that waits for it with `get` or `join`
    /// gives its slot back meanwhile, as with the futures of [io.fginc.legio.ClusterExecutor#submit]. Cancelling
    /// or failing it first cancels `source`.
    <R> CompletableFuture<R> follow(CompletableFuture<R> source);
}
