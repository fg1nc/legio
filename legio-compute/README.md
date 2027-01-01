<!-- Keep in sync with README.fr.md. -->

# legio-compute

[Français](README.fr.md)

Add `io.fginc.legio:legio-compute`, at the same version as `io.fginc.legio:legio`, to
each member that must run tasks. The engine stays inactive until
the application asks for the service. [Dataset](../legio-dataset/README.md)
asks for it automatically.

```java
var config = LegioConfig.builder().service(ClusterExecutor.SERVICE).build();
try (var node = LegioNode.start(config)) {
    Member worker = node.executor().submit(TaskContext::member).join();
    System.out.println(worker);
}
```

To find and release the result from another application, use
[`DurableTasks.on(client)`](../docs/reference/compute.md#durable-tasks) with a stable identifier.

## Priorities, delays and submission rate

Share one instance of `io.fginc.legio.compute.protocol.SubmissionQueue` between the
producers of the same application on the submitting member. For example, to keep
at most 500 waiting tasks and send at most 20 tasks per sliding second:

```java
try (var queue = new SubmissionQueue(node.executor(), 500, 20, Duration.ofSeconds(1))) {
    var later = queue.submit(TaskContext::member, 1, Duration.ofMillis(200));
    var urgent = queue.submit(TaskContext::member, 10, Duration.ZERO);
    CompletableFuture.allOf(later, urgent).join();
}
```

The highest priority goes first among the tasks that are ready. At equal priority,
the submission order prevails. The queue does not preempt a call already sent. Each selection adds
one point to the tasks still in the queue, delayed tasks included. A background task
can thus catch up with new high-priority tasks. The minimum delay runs
from the moment the task enters the queue and reserves no slot on the compute members.

The limit counts submission attempts, refusals included. Each instance
has its own budget, independent of the worker quotas. Direct calls to
`node.executor()` do not use this budget. A full or closed queue throws
`RejectedExecutionException`. If sending a task fails, even on an `Error` such as
the `StackOverflowError` of a task nested too deeply to be serialized, only its result
fails and the queue sends the next ones. Closing the queue cancels the tasks still waiting.
The queue stays in memory and does not survive a restart of the submitter.

With the executor of the member, adding, selecting or removing a task takes a time
logarithmic in the number of waiting tasks. If several delays expire together,
the selection first moves all the tasks that have become ready, at the same cost per task.
Canceling a waiting task frees its place immediately and the queue stops holding
the data that the task captures. A continuation of the cancellation can reuse this place.

To size the queue, a test on 200,000 delayed tasks without captures with
`node.executor()` gave about 280 bytes per waiting task, or 53 MiB in total
(JDK 25, Serial GC, 512 MiB heap, measured after a collection). Add the memory of the
captured data and of the continuations of the application. The consumption depends on the JVM
and on the executor.

A task can also send its subtasks through a queue created with `task.legio().executor()`.
The queue notes the payer at the time of `submit`: put in the queue from the thread of the task, the
subtasks count for the initial submitter, as with `executor().submit`, even if the queue
sends them from its own thread. Waiting for their result with `get()` or `join()` gives back the slot
of the task during the wait.

## Installation and activation

With the JAR installed, `node.compute().query(...)` analyzes the filters and projections
and chooses the aggregations. Paged projections run on the caller
and can read storage-only members. For aggregations, install
[`legio-query`](../legio-query/README.md) on all data members.
`legio-compute` already provides this dependency at runtime.
`node.applications()` gives access to trusted classes. Deploy a ZIP or a JAR
with `node.applications().deployArchive(id, input)`. Also install the module on
the members that run deployed processors on a key.

Enabling the service provides `node.executor()` and `node.jobs()`, including the
[delayed and periodic tasks](../docs/reference/compute.md#delayed-and-periodic-tasks).
The job registry starts once the member has joined the cluster.
A job already admitted can publish its result during maintenance.
The member refuses new submissions and deployments during this phase.
Passive mode forbids every write, including in the registry.

The `compute@1` service owns the wait queues, the attempts and the
cancellations of this member. `taskConcurrency` limits the number of tasks in
progress. A `liteMember(true)` member can run tasks without holding any
partition. `submit` spreads the work over the announced executors and
`broadcast` sends a task to each of those that the caller sees.

The members that announce `compute.payer@1` accept the identity of the initial
requester for delegated tasks and capacity requests. The others apply
their global limit. Check that all executors announce this capability before
you rely on quotas per application.

By default, a member that enables compute or Dataset accepts tasks.
With `LegioConfig.builder().computeWorker(false)`, it keeps `executor()` and
Dataset to submit, without announcing `compute@1` or `dataset@1`. It announces
`compute-results@1` to receive the results of the submitted tasks. Its
local connectors stay available to prepare the processing.
The lite console uses this setting. With `--data` or `--lite-member=false`, it also
runs tasks, which lets you work without a server.

`submitToMembers` sends the task once to each member of a collection, or to
each executor that a selector picks by its attributes, its topology or its role:

```java
var tailles = node.executor().submitToMembers(
        info -> "pricing".equals(info.attributes().get("role")),
        ctx -> ctx.map("prices").localKeySet().size());
```

The choice is made once, at the time of the call. Each member has its own future: an
`UnknownOutcomeException` signals a task that may have run, a plain `LegioException`
a task that never started. See the
[detailed cases](../docs/reference/compute.md#run-a-task-on-a-group-of-members),
including what Nuntius allows.

`submitToMember` rejects a target that does not offer compute. Without an executor,
`broadcast` and `submitToMembers` with a selector return an empty map. `submit`
waits for an executor until `operationTimeout` before it fails. Dataset refuses a stage without a compatible
executor. None of these calls falls back to the lite console.

`submitToKeyOwner` requires the primary to run the computation. For an aggregation,
the engine prefers the primary and can read the entries by pages from
another member. Java tasks remain subject to the deserialization filter.

Named jobs, singleton services and scheduled tasks still use
the primaries of their registry. For these uses, enable compute on
all data members. The [scenario of recovery by mandate](../docs/reference/member-capabilities.md#who-takes-over-the-work)
remains to be built.
