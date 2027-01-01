[Legio guides](../README.md) / [Reference](../REFERENCE.md) · [Français](compute.fr.md)

<!-- Keep in sync with compute.fr.md. -->

# Compute

Distributed tasks, replicated jobs, detached computation and the accepted languages.

## Distributed computation

For an embedded member, add [`legio-compute`](../../legio-compute/README.md) and
enable the engine with `LegioConfig.builder().service(ClusterExecutor.SERVICE).build()`.
The server and the console enable Dataset, which also requires compute.
To use only `legio.compute().query(...)` or `legio.applications()`,
the presence of the module is enough. It does not make the member eligible to run tasks.
For named jobs, enable the service on all data members.

`legio.executor()` runs tasks on the members of the cluster. There is no driver: any
member, “lite” included, submits a task and follows its result. A task is a `Mandatum<R>`,
a serializable lambda that receives a `TaskContext` (the node that runs it, its maps).

```java
ClusterExecutor executor = legio.executor();

CompletableFuture<Integer> n = executor.submit(ctx -> ctx.map("orders").size());   // an available executor
CompletableFuture<Member> m = executor.submitToMember(member, TaskContext::member); // that member
Map<Member, CompletableFuture<String>> all = executor.broadcast(ctx -> ctx.member().host());
Map<Member, CompletableFuture<String>> some = executor.submitToMembers(List.of(first, second), ctx -> ctx.member().host());

// On the primary of the key: reading and writing the key do not go through the network.
CompletableFuture<Order> o = executor.submitToKeyOwner("orders", "A-42",
        ctx -> ctx.<String, Order>map("orders").get("A-42"));

// The keys this member is primary for, read from its memory: for example in a broadcast task.
CompletableFuture<Integer> local = executor.submitToMember(member, ctx -> ctx.map("orders").localKeySet().size());

// Map/reduce: the function runs on the primary of each partition, without transferring the entries;
// the per-partition results are combined here.
PartitionMapper<String, Integer, Long> sum = entries -> entries.mapToLong(Map.Entry::getValue).sum();
long total = executor.aggregate("scores", sum, Long::sum).join();
```

- **Placement.** `submit` spreads the tasks across the announced executors, including the
  active “lite” members. `submitToKeyOwner` requires the primary to have compute.
  An aggregation prefers the primary and can read its entries remotely.
- **Execution.** Each task runs on its own virtual thread, never on a transport thread;
  at most `LEGIO_TASK_CONCURRENCY` tasks at a time per node, the others wait their turn. When
  all the slots are taken, the waiting queues take turns: one per dataset or per
  batch, and one for all the simple calls (`submit`, `submitToMembers`, `aggregate`, `broadcast`) of the same member.
  A task that waits for a subtask with `get()` or `join()` gives its slot back during the wait. This
  is not the case with `CompletableFuture.allOf`: wait for each future separately then.
- **Failures.** If the member that runs a task leaves the cluster (crash or shutdown), `submit`
  restarts it on another member and `submitToKeyOwner` on the new primary of the key: a task
  runs **at least once**, and twice if its member was only cut off from the network; make it
  idempotent. `submitToMember`, `submitToMembers` and `broadcast` fail for that member instead of moving the task.
- **No endless wait.** The member that finished a task resends its result until
  the caller receives it, and the caller asks where the task stands when it has had no news
  for `callTimeout`. If the member no longer knows the task (it restarted), or has not answered
  for `operationTimeout` while staying in the cluster (link cut), the task is restarted
  elsewhere, or, for `submitToMember`, `submitToMembers` and `broadcast`, the future fails with an
  `UnknownOutcomeException`: the task may have run.
- **Exact map/reduce.** `aggregate` sends one subtask per data member, for the partitions
  it is primary for. A member returns only the partitions it stayed primary for from the start to the
  end of the computation; the results are stored by partition number, the first one wins, and the
  missing partitions are recomputed on their new primary. No partition is counted
  twice or forgotten, even if a node goes down during the computation.
- **Detached aggregation.** For the cluster to also add up the subtotals after
  the client stops, submit `JobDefinition.of(Mandatum.aggregate("scores", sum, Long::sum))`
  with [`submitDetached`](#detached-computation). The reducer and its captures travel with the task.
  See [the compute guide](../guides/compute.md).
- **Errors, timeouts, cancellation.** An exception thrown by the task makes the `CompletableFuture` fail
  with that exception. Without a member that accepts the task before `operationTimeout`, it fails with a
  `LegioException`. Canceling the future (`cancel`) or completing it another way (`orTimeout(30, SECONDS)`)
  interrupts the task on its member, on a best-effort basis.
- **Classes.** Tasks are copied by Java serialization, even with
  `LEGIO_JAVA_SERIALIZATION=false` (this setting only concerns values): everything they
  capture must be `Serializable`, and their classes must be present on each member (this is the case in embedded
  mode, where each member is the application itself). The results go through the configured
  `Serializer`. To provide classes on demand, see `applications()` below.

### Run a task on a group of members

`submitToMembers` runs the task once on each member of a group. The group is a collection of members, or
a selector that reads what each executor publishes about itself.

```java
// On the members of the group, once started. The attribute lasts as long as their process.
legio.setMemberAttribute("role", "pricing");

// On any member, “lite” included.
Map<Member, CompletableFuture<Integer>> prices = legio.executor().submitToMembers(
        info -> "pricing".equals(info.attributes().get("role")),
        ctx -> ctx.map("prices").localKeySet().size());

for (var answer : prices.entrySet()) {
    try {
        System.out.println(answer.getKey() + ": " + answer.getValue().orTimeout(30, TimeUnit.SECONDS).join());
    } catch (CompletionException failed) {
        if (failed.getCause() instanceof UnknownOutcomeException) {
            System.out.println(answer.getKey() + ": the task may have run");
        } else {
            System.out.println(answer.getKey() + ": " + failed.getCause());
        }
    }
}
```

The selector is a `Predicate<MemberInfo>`: it can also read `info.topology()` (zone, rack, host) or
`info.member().lite()`, to keep only the data members for example. It runs in the calling JVM and does not travel.

| Case | What happens |
|---|---|
| When the group is chosen | Once, before the call returns. A member that joins or changes its attributes later is not added, a member that leaves is not replaced |
| Members offered to the selector | The announced executors, as for `broadcast`. An attribute takes a few probe periods (`probeInterval`) to reach the other members |
| Member given twice | One execution, one future |
| Empty collection, or no member accepted | Empty map, as `broadcast` without an executor. Nothing is sent |
| Member unknown, already gone, in maintenance or without compute | Its future fails with a `LegioException`: the task never started there. The others run it |
| Member that leaves after accepting the task | Its future fails with an `UnknownOutcomeException`: the task may have run. It is not moved |
| Member that does not accept the task before `operationTimeout` | `LegioException` if the task never left, `UnknownOutcomeException` if an acceptance may have been lost |
| Exception thrown by the task | It fails the future of that member alone |
| Timeout or cancellation of a future | Interrupts the task on that member alone, on a best-effort basis |

If the network loses the acceptance of a member, the caller sends it the task again: make the task idempotent.
`submitToMember` and `broadcast` keep their plain `LegioException` for a member that leaves.

**From Nuntius.** The HTTP client has no group. `client.compute().execute(task, destination)` runs a class
already deployed, with the operator token, on one executor (`ANY`), on all of them (`ALL`), on one data member
by identifier (`MEMBER`) or on the primary of a key (`KEY`). For a few data members, read their identifiers in
`client.observe().clusterInfo()`, which does not give the attributes, and call `MEMBER` for each one: the client
then receives each result or error separately. With `ALL`, one member that fails makes the whole call fail.

### Run Java tasks with ExecutorService

`legio.executorService()` creates an independent adapter that spreads `Callable` and
`Runnable` tasks across the data members. The same business code can receive a local Java
executor or Legio’s. The [demo](../../legio-examples/src/main/java/io/fginc/legio/examples/compute/ExecutorServiceDemo.java)
compares the prices computed locally and in two other JVMs with `./gradlew demo -Pdemo=executor-service`.

```java
record Prix(int quantite, long centimes) implements Callable<Long>, Serializable {
    public Long call() {
        return quantite * centimes;
    }
}

try (ExecutorService service = legio.executorService()) {
    Future<Long> prix = service.submit(new Prix(3, 80));
    long total = prix.get(10, TimeUnit.SECONDS); // 240
}
```

- **Transport.** The task and the captured objects must be serializable in Java.
  An ordinary lambda typed `Callable` or `Runnable` is not enough. For a lambda,
  use for example `(Callable<Long> & Serializable) () -> 240L`. Install the classes
  on all members and allow the application classes with `javaSerializationAllow`.
  The results go through the member’s serializer. In `submit(runnable, résultat)`,
  the value supplied by the client stays local.
- **Rejections and errors.** A non-serializable capture causes a `RejectedExecutionException`
  before anything is sent, including for a batch. The client never runs the task as a fallback.
  A class that is absent or refused by the member can still make the computation fail remotely.
  `submit` makes the error available through `Future.get()` and `execute` logs it.
  As with `ClusterExecutor.submit`, a failure can lead to several executions.
- **Batches.** `invokeAll` returns the results in the order of the tasks. `invokeAny` returns
  the first success and asks the remaining tasks to stop. The variants with a timeout
  include the time to prepare the batch. The tasks are all serialized before
  the first send, so split large batches.
- **Cancellation.** A timeout exceeded on `Future.get` only ends the wait.
  `cancel(false)` lets a started task continue its work. `cancel(true)` and
  `shutdownNow()` request a remote interruption, with no guarantee of an immediate stop.
  The code of the task must cooperate and its possible side effects may remain.
- **Closing.** Each `Future` belongs to the client JVM. `shutdown()` refuses
  new tasks and lets the accepted calls finish. `awaitTermination` observes the end
  of the local waits. `close()` waits for their end and leaves the node and the other
  adapters active. Mechanisms that create their own internal tasks,
  such as `CompletableFuture.supplyAsync`, must keep a local executor.

## Replicated jobs and services

```java
var jobs = legio.jobs();
boolean created = jobs.submitPlan("invoice-42", ctx -> 40, (ctx, subtotal) -> (int) subtotal + 2);
// From any member, including after the member that submitted the job has left
var status = jobs.status("invoice-42");
if (status != null && status.state() == ClusterJobs.State.SUCCEEDED) {
    Object total = jobs.result("invoice-42");
    jobs.remove("invoice-42");
}
```

- `submit(id, task)` registers a task, `submitPlan(id, first, steps...)` also registers
  the following steps. Each transition replicates the intermediate result with the rest of the plan.
  The identifiers are shared by jobs, services and periodic tasks. A new registration
  returns `false` as long as the name is taken. The results stay in memory until `remove`,
  or until the [retention of finished jobs](#removing-finished-jobs) when you set one.
- A step in progress can be replayed if its primary goes down. Make its effects idempotent.
  Recovery assumes a surviving copy. Stopping all the members loses the queue.
  Ordinary calls to `executor()` stay tied to their caller.
- `schedule("pulse", "*/5 * * * * *", task)` triggers a task every five seconds.
  Numeric cron in UTC, optional seconds first, then minute, hour, day, month,
  day of week (Sunday 0 or 7). Lists, ranges and steps are accepted.
  Late due times run one after the other. For a delay or a period, see
  [delayed and periodic tasks](#delayed-and-periodic-tasks).
- `service(name, task)` runs a long task on the primary of the name, on its own
  virtual thread. It must stop on interruption. A task that returns is restarted.
  `remove` requests the stop and frees the name. Uniqueness assumes a common view of the cluster.
  During a network partition, each side can run its own service or its own due time.

### Removing finished jobs

By default, a finished job stays registered with its result until someone calls `remove`. Jobs that nobody removes
therefore take more and more memory. To bound them, set how long the cluster keeps a job after its end, for example 7 days:

```java
import io.fginc.legio.compute.api.ComputeOptions;

LegioConfig.builder().option(ComputeOptions.JOB_RETENTION, Duration.ofDays(7));   // or LEGIO_JOB_RETENTION_MS=604800000
```

- **What leaves.** The jobs that succeeded, failed or were cancelled, delayed ones included. The removal does what `remove`
  does: the result is gone, `status` returns `null` and the identifier is free.
- **What stays.** Anything waiting, running or paused, the services, and the recurring schedules, even cancelled. A
  [durable batch](../../legio-batch/README.md) too, until you remove or forget it. A detached job whose `retainResultFor`
  is longer stays until its result expires.
- **When.** The time counts from the end of the job, by the clock of the member that recorded it. That time is part of the
  registration, so a failure or a restart of a member does not change it. Keep the clocks synchronised. Each member
  removes up to 50 jobs every 0.2 s: the first time, a large backlog leaves little by little.
- **Repeated requests.** Once the job is removed, the same request starts a new one. Choose a time longer than the one
  during which a client may repeat its request or read its result.
- **Same value everywhere.** Each member applies its own value to the jobs it is the primary of. With different values, a
  job never leaves before the shortest one. A member without the setting removes nothing.

The [metrics](observability.md) `legio_jobs_registered` and `legio_jobs_finished` show the size of the registry.

### Delayed and periodic tasks

`schedule(id, when, task)` registers a task that the cluster starts itself. `Schedule` says when. The member that
registers it can leave: another one runs the task while a copy of the registration remains.

```java
Mandatum<Integer> close = ctx -> ctx.map("orders").size();
jobs.schedule("close", Schedule.cron("0 1 * * *"), close);                  // 01:00 UTC
jobs.schedule("rates", Schedule.fixedRate(Duration.ofSeconds(30)), close);  // now, then every 30 s
jobs.schedule("sweep", Schedule.fixedDelay(Duration.ofMinutes(5)), close);  // now, then 5 min after each end
jobs.schedule("reminder", Schedule.after(Duration.ofMinutes(10)), close);   // once

List<ClusterJobs.ScheduledRun> last = jobs.runs("rates");
jobs.cancel("rates");
```

| Mode | Due times | A run lasts too long, or the cluster was stopped or late |
|---|---|---|
| `after(delay)` | One | It runs late |
| `cron(expression)` | The calendar, in UTC | Each missed due time runs, in order |
| `fixedRate(initialDelay, period)` | The first one, then one per period | Each missed due time runs, in order |
| `fixedDelay(initialDelay, delay)` | The delay counts from the end of the previous run | Nothing to catch up |

A period or a delay between two runs goes from 1 s to 3,650 days. The times come from the clocks of the members:
keep them synchronised. A task starts within about 0.2 s of its due time when its member has a free slot.

The same task, registered at 10:00:20 with one minute in each mode. Its first run lasts 2 min 30 s, the others 1 s:

| Run | `cron("* * * * *")` | `fixedRate` | `fixedDelay` |
|---|---|---|---|
| 1 | due 10:01:00, ends 10:03:30 | due 10:01:20, ends 10:03:50 | due 10:01:20, ends 10:03:50 |
| 2 | due 10:02:00, starts 10:03:30 | due 10:02:20, starts 10:03:50 | due and starts 10:04:50 |
| 3 | due 10:03:00, starts 10:03:31 | due 10:03:20, starts 10:03:51 | due and starts 10:05:51 |
| 4 | on time at 10:04:00 | on time at 10:04:20 | due and starts 10:06:52 |

The calendar keeps round minutes, the rate keeps the second of the registration, and the delay always leaves a minute of
rest. To see it, run `./gradlew demo -Pdemo=schedules`.

After a long stop, a short period leaves many due times to catch up, about three per second. When a missed run has no
value, choose `fixedDelay`.

What the cluster promises:

- **No overlap.** While the members see each other, a registration never runs twice at once.
- **Failure of the task.** The error is recorded and the schedule goes on. The JDK `ScheduledExecutorService` stops
  instead. To stop after an error, call `cancel` from the task.
- **Loss of the member that runs the task.** A delayed task starts again on another member. A recurring one goes on with its
  next due time, and the lost run shows `Runner lost after claim`.
- **Not exactly once.** A run can happen twice: during a network partition each side runs its own schedule, and a
  member declared dead may still work. A due time can also be lost, when its member stops before the task starts.
  Make the task idempotent, for example with the due time as a key.
- **Cancellation.** `cancel(id)` interrupts the current run, on a best-effort basis, prevents the next ones and
  keeps the identifier, the state and the last runs. `remove(id)` forgets everything and frees the identifier. A schedule
  cancelled on one side of a partition stays cancelled when the network is back.
- **What is kept.** `status(id)` gives the state, the next due time and the last error. `runs(id)` gives the last 10 runs
  of a recurring schedule with their due time, start, end, member, result and error. A result over 4 KiB is left out,
  an error is cut at 1,000 characters. `result(id)` reads the result of a delayed task, 256 KiB at most.
- **Stop of every member.** Registrations live in memory: register them again when the application starts.
  `schedule` returns `false` and changes nothing when the identifier is taken.

[The upgrade from 0.9.0](../guides/upgrade-0.10.md) stops every member, so it loses the registrations: make them again.

**From Nuntius.** The same modes start a class already deployed, with the operator token:

```java
Compute compute = legio.compute();
Task total = new Task("billing-v1", "billing.Total");
compute.schedule("rates", Schedule.fixedRate(Duration.ofSeconds(30)), total);
for (ScheduledRun run : compute.runs("rates")) System.out.println(run.dueMillis() + " " + run.error());
compute.cancel("rates");
```

`schedule` with a `Schedule` needs the capability `schedule/1` and `runs` needs `schedule-runs/1`. An older server
refuses them with an `UnsupportedCapabilityException` and registers nothing. `schedule(id, "0 1 * * *", task)` works with
every server.

## Detached computation

`submitDetached` hands a job over to the cluster: as soon as it has the receipt, the submitting JVM can stop.

```java
// In the evening. The identifier is chosen before the call: it finds the job again even if the receipt is lost
var calcul = JobDefinition.of(ctx -> ctx.<String, Integer>map("orders").size(), (ctx, n) -> (int) n * 2)
        .retainResultFor(java.time.Duration.ofHours(16))
        .readableBy("matin")            // nodeId of the members that can follow and read
        .controlledBy("exploitation");  // those that can also cancel and remove
JobReceipt recu = legio.jobs().submitDetached("cloture-2026-12-24", calcul);

// In the morning, on the member “matin”
var jobs = legio.jobs();
if (jobs.status("cloture-2026-12-24").state() == ClusterJobs.State.SUCCEEDED) {
    Object rapport = jobs.result("cloture-2026-12-24");
}
```

- **Before the receipt**, the cluster records the steps with the objects they capture, the submitter
  and the rights. A data member waits for two confirmed copies, so that one remains after
  it stops. A *lite* member waits for all the possible copies: only one if the cluster has a single
  data member. The maps read by the steps are not part of it: keep them stable.
- **Replaying the same request** is always safe and finds the same job, running or finished.
- **Canceling** (`cancel`) is an explicit request from the submitter or from a controller. Leaving the
  cluster cancels nothing. The `CANCELLED` state stays visible; `remove` forgets the job and frees the name.
- **With a [retention of finished jobs](#removing-finished-jobs)**, the cluster does this removal itself: a request
  replayed after it starts a new job.

| Answer to `submitDetached` | What is recorded | What to do |
|---|---|---|
| Receipt, `created()` true or false | The job, by this call or by an earlier one | Stop, or follow `status(id)` |
| `JobRefusedException`, `CONFLICT` | Nothing: the identifier has another definition, or designates a non-detached job, a cron or a service | Choose another identifier |
| `JobRefusedException`, `UNAVAILABLE` | Nothing: only one data member, copies missing after `operationTimeout`, `backupCount(0)`, maintenance, read-only cluster, suspended side of a network partition | Fix or wait, then replay |
| `UnknownOutcomeException` | Maybe the job: answer lost or copies not confirmed | Replay the same request |
| `LegioException` “Cannot serialize” | Nothing: a step captures a non-serializable object | Fix the definition |

During a network partition, only the side that sees more than half of the data members continues the
detached computations. The other side shows them as `SUSPENDED` and resumes them when the network is back. With two data members, a
failure of one therefore also suspends them: [plan for three](../guides/compute.md#during-a-network-partition).

The serialized final result fits in **256 KiB**. For a larger output, return
a `ClusterJobs.MapOutput` reference to a dedicated map. Legio checks the number of rows
at publication and each time the reference is read. The value or the reference expires after
24 h by default. `retainResultFor` accepts from 1 ms to 30 days. The `EXPIRED` state and the rights
stay visible to the authorized members until `remove`. See the demo `./gradlew demo -Pdemo=publication`.

Two definitions are identical if their steps serialize to the same bytes, name the same
members and specify the same retention period. `Set.of` and `Map.of` change order from one JVM to another: capture lists,
records, a `TreeSet` or a `TreeMap` instead, otherwise a restarted client receives `CONFLICT`. The rights apply
to the `nodeId`: set it, or keep the identity on disk, to keep them after a restart.
The full life cycle is in the [compute guide](../guides/compute.md#detach-a-computation-from-its-client).

## Durable tasks

Submit a one-shot task for immediate execution and disconnect after the receipt.
For an embedded member add `io.fginc.legio:legio-operations-api` at the cluster version.
The Nuntius HTTP client already includes this dependency.
`DurableTasks.on(client)` uses the replicated `ClusterJobs` registry and deployed `Compute` tasks.
Enable compute on all data members and keep the deployment available. Use
[scheduling](#delayed-and-periodic-tasks) for delayed or recurring executions.

This example uses two Java clients. The second connects to the member with `nodeId` equal to `ops`.
The application implements `saveReport` to store the report durably and deduplicate by ID.

```java
import io.fginc.legio.api.Compute;
import io.fginc.legio.operations.DurableTasks;
import java.time.Duration;
import java.util.List;

String id = "closing-2026-12-24";
var tasks = DurableTasks.on(client);
var receipt = tasks.submitTask(id, new Compute.Task("billing-v1", "billing.Total"),
        List.of("reporting"), List.of("ops"), Duration.ofHours(16));

var other = DurableTasks.on(opsClient);
var status = other.taskStatus(id);
if (status != null && status.state().equals("SUCCEEDED")) {
    Compute.JobResult result = other.readResult(id);
    saveReport(id, result);
    other.releaseResult(id);
}
```

- Save a fresh ID before sending the request. After a lost receipt repeat the same request with
  the same ID, grants and retention. The receipt reports `created() == false` for an existing task.
  Submitting again after release would start a new execution.
- `taskStatus` reports state, owner and attempt count. An unknown ID returns `null`.
  Recovery requires a surviving copy and a majority of data members. Plan for three members to
  continue after a crash. A task may run again, so make its effects idempotent.
  In-memory replication cannot recover when every copy stops at once.
- `readResult` reads without waiting or removing the value. Multiple readers can share a result.
  The result is a possibly null string or a map reference. To retrieve a Java object on a member,
  use `node.jobs().result(id)`. The [detached computation limits](#detached-computation) apply,
  including 256 KiB and 24 hours of retention after success by default, configurable from 1 ms to 30 days.
- `cancelTask` requests interruption and keeps the state. `releaseResult` removes a terminal task,
  even on failure, cancellation or expiration. It frees the ID and leaves application maps intact.
- `takeResult` reads an available result and conditionally removes that execution. In a connected
  cluster only one consumer can take it. **Losing the response may lose the value permanently.**
  Check the state before trying again. For valuable results, read, save and release as shown above.
- The Python client has the same six operations on `compute()`, from `submit_task` to `release_result`. A lost
  response raises `SubmissionUnknown` or `TaskUnknown`.
- With Nuntius all six operations require `durable-tasks/1` and an operator token. The server applies
  the rights of the responding member. Readers can track and read. The submitter and controllers can
  also cancel, release and take the result. Older servers reject calls with
  `UnsupportedCapabilityException`. These operations never send application classes.

## Code and languages

- `legio.applications().deploy("billing-v1", classes)` receives the bytes of each `.class`
  file by binary name, application dependencies included. Deploy a distinct
  identifier per version. Pass `legio.applications().task("billing-v1", "billing.Total")`
  to the executor to run a `Mandatum` with a public no-argument constructor.
  `legio.applications().processor("billing-v1", processor)` does the same for an
  `EntryProcessor`: the primary resolves it in the classes of the application.
  `legio.applications().mapper("billing-v1", mapper)` wraps a `PartitionMapper` for
  `executor().aggregate`: each primary resolves it in the application and also reads the values
  of the map there, so their class can be shipped with the application. `deploy` refuses the classes of
  `java.*` and of the core packages (`io.fginc.legio`, `io.fginc.legio.api`, `io.fginc.legio.spi`, `io.fginc.legio.internal`).
  Each member that runs code of an application keeps its class loader until the application is removed.
  The results must be readable by the recipient’s serializer. The code has the rights of the
  process.
- `legio.applications().list()` gives the deployed applications (`Application`: identifier,
  number of classes, bytes, deployment date), sorted by identifier; it reads all the
  bundles, it is an operations tool. `undeploy("billing-v1")` removes an application
  (`false` if the identifier is unknown): the member that removes it drops its class loader right away, the
  others as soon as the map event reaches them (a few milliseconds, without waiting or
  polling). A task already started finishes with its classes; a task that starts afterwards fails
  with `LegioException: Application not deployed: billing-v1`. The identifier becomes free again.
  `retain("billing-", 2)` keeps the two most recent versions of the prefix and removes the
  others: the most recent is the last one deployed according to the hybrid logical clock of the member that
  deploys (a version deployed after another one that this member knew always comes after),
  not the largest identifier. The prefix must cover only one family of applications:
  `retain("app-", 1)` also removes `app-tools-v3`. On the operator side: commands `apps` and
  `undeploy <id>` of the console and of `legio`, routes `GET /applications` and
  `DELETE /applications/<id>` of `legio-server` (operator token). The console keeps only its
  current version (see [`legio-console`](../../legio-console/README.md#commands)).
- `Mandatum.script(runtime, source, input)` accepts an `io.fginc.legio.spi.TaskRuntime`.
  [`legio-python`](../../legio-python/README.md), added to the executing members, provides `GraalPython`
  and `ArrowPython`. Reserve these functions for trusted code.
- `Nuntius.connect(URI.create("http://localhost:8080"))` opens a `legio-server` client
  for [typed maps](../../legio-api/README.md#typed-maps), replication and [services](../../legio-api/README.md#services), without joining the cluster.
  Close the client with a try-with-resources block.

The [Arrow demo](../examples/demos.md#cpython-and-arrow) requires a CPython environment.
