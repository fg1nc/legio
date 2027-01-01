[Legio guides](../README.md) / Compute · [Français](compute.fr.md)

<!-- Keep in sync with compute.fr.md. -->

# Count the orders per city

You can start the computation from a member of the application, including a lite member. The coordinator of a job prepares the work, follows the tasks and gathers the useful results. There is no permanent driver process to deploy separately.

| Need | API | Example |
| --- | --- | --- |
| Run a task close to a key | `legio.executor()` | `submitToKeyOwner` to read and process an order on its primary |
| Process a finite set | `Datasets.on(legio)` | Total the orders of each city |
| Update a result continuously | `Streams.on(legio)` | Count the orders per city and per minute |

## Try a Dataset in Java

In a new terminal, at the repository root, prepare the modules and a temporary directory. Here, the server installation brings together the core and `legio-dataset`. In your application, [add them as dependencies](modules.md#compute).

```bash
./gradlew :legio-server:installDist
cp_legio="$PWD/legio-server/build/install/legio-server/lib/*"
atelier="$(mktemp -d)"
cd "$atelier"
```

Save the file `Commandes.java` in this directory.

```java
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Datasets;
import java.util.Map;

public class Commandes {
    public static void main(String[] args) {
        var config = LegioConfig.builder().service(Datasets.SERVICE).environment(System.getenv()).build();
        try (LegioNode legio = LegioNode.start(config)) {
            Map<String, String> commandes = legio.memberMap("commandes");
            commandes.put("A", "Paris");
            commandes.put("B", "Lyon");
            commandes.put("C", "Paris");

            Map<String, Integer> total = Datasets.on(legio)
                    .<String, String>fromMap("commandes")
                    .values()
                    .toKeyed(ville -> ville, ville -> 1)
                    .reduceByKey(Integer::sum)
                    .collectAsMap();

            System.out.println("Paris=" + total.get("Paris") + ", Lyon=" + total.get("Lyon"));
        }
    }
}
```

Compile and run the program in the same terminal. The single quotes around the allowlist preserve the `$` characters. The JDK generates classes for the lambdas, and Legio must be able to read them back too.

```bash
javac -cp "$cp_legio" Commandes.java
LEGIO_BIND_ADDRESS=127.0.0.1 LEGIO_MULTICAST=false LEGIO_CLUSTER_NAME=atelier \
LEGIO_DATA_DIR="$atelier/membre" LEGIO_JAVA_SERIALIZATION_ALLOW='Commandes,Commandes$$Lambda*' \
java -cp ".:$cp_legio" Commandes
```

Expected result among the member’s logs: **`Paris=2, Lyon=1`**. This first trial runs the pipeline on a single member. For several members, make your classes available and allow only the trusted classes on each member involved.

## Read the execution plan

1. `fromMap` describes the source partitions. `values` keeps only the cities.
2. `toKeyed` produces a pair of a city and an initial counter of 1 per order.
3. `reduceByKey` adds up the counters. The data of one key comes together through a network exchange (*shuffle*) if needed.
4. `collectAsMap` triggers the work and brings all the results back into the calling JVM. If the result is large, prefer `saveToMap` to keep it distributed. Use `explain()` before the action to examine the plan.

## Limit the collection or read progressively

With `collect()`, all the rows must fit in the JVM that starts the computation. To accept at most 1,000 rows and 1 MiB of serialized data, use `collect(maxRows, maxBytes)`. Both caps are inclusive and apply to all the partitions together. They must be positive or zero.

```java
var villes = Datasets.on(legio).<String, String>fromMap("commandes").values();
try {
    var liste = villes.collect(1_000, 1_048_576L);
    System.out.println(liste.size());
} catch (io.fginc.legio.dataset.api.CollectLimitException e) {
    System.err.println("Plafond dépassé " + e.limit() + " = " + e.maximum());
}
```

Legio counts the bytes of each value and, for an entry, of its key, without the transport framing. It checks the limit before it deserializes the row. Java objects can take up more memory. When a cap is exceeded, the action fails with `ROWS` or `BYTES`, and no partial list is returned or published. `collectAsync` and `collectTracked` accept the same caps.

To process the rows without building a list, use `visitWhile`. This example stops at the first order from Lyon.

```java
boolean toutLu = villes.visitWhile(ville -> {
    System.out.println(ville);
    return !"Lyon".equals(ville);
});
```

The cluster first computes all the partitions. The calling member then reads the result in the order of `collect()`, one block at a time (256 KiB, or a single row if it is larger). The visitor runs serially on a thread of the job. Returning `false` stops the read and gives `toutLu == false`. If the visitor accepts all the rows, even on an empty result, the action returns `true`.

The engine releases the blocks, including those left unread, at the end, on a requested stop and on error. In case of unavailability, the periodic cleanup takes over. An exception from the visitor or the loss of a block interrupts the action without replaying the rows already processed. A read that outlasts the retention of the finished job (about ten minutes) may lose the remaining blocks. For a longer processing, save the result with `saveToMap`.

With `visitWhileAsync` or `visitWhileTracked`, a cancellation during the visit lets the running callback finish. A `publishing` view shares only the boolean that says whether the read reached the end. The status of `job(id)` is about the distributed computation, which can have succeeded even if the local read fails. Check the future or, for a published action, `outcome(id)`.

## Explore a result without collecting all of it

Run `./gradlew demo -Pdemo=dataset-actions` to reproduce this example on two members. The six partitions hold the identifiers from 1 to 24 in this order.

```java
var ids = Datasets.on(legio).range(1, 25, 6);
var debut = ids.take(5);                  // [1, 2, 3, 4, 5]
var premier = ids.first();                // Optional[1]
boolean vide = ids.isEmpty();             // false
boolean trouve = ids.anyMatch(n -> n == 5); // true after five calls
var extrait = ids.sample(4, 42L);         // four occurrences with seed 42
```

| Action | Read on the calling member | If the result is empty |
|---|---|---|
| `take(n)` | Stops after the first `n` rows in the order of `collect()`, or returns all the rows if there are fewer. Duplicates are kept. | Empty list |
| `first()` | Reads the first row in the same order. If it is `null`, throws `NullPointerException`. Use `take(1)` to keep this value. | `Optional.empty()` |
| `isEmpty()` | Stops at the first record without decoding its value. | `true` |
| `anyMatch(predicat)` | Tests the rows in this order, serially on the calling member, until the first match. | `false`, without calling the predicate |
| `sample(n, graine)` | Reads all the rows in one pass and keeps at most `n` occurrences in memory. | Empty list |

For `take` and `sample`, a negative size throws `IllegalArgumentException`. A size of zero returns an empty list without starting a computation. A null predicate throws `NullPointerException`. Exceptions from the predicate go up to the caller and interrupt the read. Each action also has the `Async` and `Tracked` variants, for example `sampleAsync(4, 42L)` and `firstTracked()`.

The draw is uniform, without replacement, among the **occurrences**. Two equal rows can therefore both be in the sample. If the requested size covers all the rows, they keep their order. Otherwise, each new row can replace a retained row at random. The list follows the order of the cells of this reservoir. The same seed reproduces the list for the same read sequence. The order of a map can vary between two computations.

Each non-trivial action starts its own computation. As with `visitWhile`, the tasks first compute **all the partitions** and put the blocks in the cluster. An error on the last partition can therefore make `first()` fail. The early stop saves the reads and the decoding on the caller’s side. At the end of the local read, the engine also releases the unread blocks. If the computation fails before this read, the periodic sweep of the cluster reclaims the partial blocks. Plan room for one block in addition to the retained result. The number of rows sets no limit in bytes.

## Detach a computation from its client

`legio.jobs().submitDetached(id, definition)` registers a job in the cluster and returns a receipt. From then on, the client can stop, even abruptly. The demo `./gradlew demo -Pdemo=detached` does it with a client in its own JVM.

```java
var definition = JobDefinition.of(
                ctx -> ctx.<String, Integer>map("paiements").size(),
                (ctx, nombre) -> "Paiements : " + nombre)
        .retainResultFor(java.time.Duration.ofHours(16))
        .readableBy("suivi")
        .controlledBy("exploitation");
JobReceipt recu = legio.jobs().submitDetached("cloture-2026-12-24", definition);
```

```text
submitDetached ──► WAITING ──► RUNNING ──► SUCCEEDED
                      ▲           │ ├────► FAILED      the code or the storage of the result failed
                      └───────────┘ └────► CANCELLED   cancel(id), also possible from WAITING
              next step, or resume
```

| State | `status(id)` | `result(id)` | Same request replayed |
|---|---|---|---|
| `WAITING`, `RUNNING` | `completedSteps` out of `steps`, member and attempts | `IllegalStateException` | Receipt of the same job |
| `SUCCEEDED` | All the steps committed | The value | Receipt of the same job, nothing is computed again |
| `FAILED` | `error` | `JobFailedException` with the recorded error | Receipt of the same job, with no new attempt |
| `CANCELLED` | State kept | `CancellationException` | Receipt of the same job, with no new attempt |
| `EXPIRED` | Computation succeeded, value expired | `JobResultExpiredException` | Receipt of the same job, with no extension |
| `SUSPENDED` | This side of a network partition cannot run it, `error` names the missing members | `IllegalStateException` | `JobRefusedException`, `UNAVAILABLE` |
| Removed by `remove(id)` or by the retention of finished jobs | `null` | `IllegalArgumentException` | A new job |

- **Rights.** The submitter and the controllers can do everything. The readers follow and read. Another member receives `SecurityException` and does not see the job in `registrations()`. Replaying the request from a new member returns a receipt, without giving it any right: name in `readableBy`, in advance, the `nodeId` of the member that will read the result. These checks are meant for trusted members.
- **Concurrent cancellation and completion.** Only one of the two transitions is kept. `cancel` returns `true` if the job is cancelled, `false` if it finished before. An interrupted step may already have produced external effects.
- **Replayed steps.** If the member that runs the job fails, or restarts, the current step starts again from its beginning on another member. The committed steps are kept. Make the effects of each step idempotent. A member that froze and was then declared dead can still be running its step while the other one starts it again.
- **Result.** The member that finishes the computation checks that the result can be read back before it publishes `SUCCEEDED`. A failure of the storage or of the validation gives `FAILED`. The readers must have the classes and the serializers of the result.
- **Limits.** Stopping all the members loses the job. A Dataset action or an `aggregate` started outside a job stays tied to its caller.

### Follow an execution by UUID

A name can be used again after a removal. To tell two executions apart, use
`legio.jobs().executionId(nom)` with the same rights as for `status`. A new attempt
or a change of member keeps the UUID of the computation. A durable batch resumed after all
the members have stopped keeps it too: it emits no second `submitted`, and its outcome arrives
under this UUID. A new submission accepted after a removal receives another UUID, like
a cancelled or finished durable batch that is submitted again.

An extension can implement `ServerExtension.executionAudit()` on each compute member.
It receives an `AdminAction` and the UUID. The action `compute.execution` reports `submitted` on
acceptance, then `succeeded`, `failed` or `cancelled` when the global result is
confirmed. Removing a computation that is still running produces `unknown`. A temporary suspension,
the failure of a replayed attempt or a refused cancellation request do not end the computation.

The HTTP status is zero. The events contain no business name, no arguments, no result
and no error message. The tracking covers the finite tasks of `ClusterJobs`, not the services and
the periodic tasks. The HTTP decisions remain available separately through `operationAudit()`.

The callback is synchronous and can be invoked by several threads. Return quickly.
A member emits its local notifications in the order of submission, then of completion. Across members,
group the events by UUID and expect duplicates and out-of-order arrivals.
A failure between the write and the notification can lose an event. There is no replay.

### Resume after a full stop

Detaching protects the computation against the disconnection of the client. If all the members can stop, prepare a durable batch with `DurableBatches` before you start it. Enabling the persistence of the maps is not enough to make a job submitted with `submitDetached` durable.

1. Configure persistence on every data member and every voter. The batch keeps a copy of the JARs and of the inputs before it is accepted.
2. After the restart, wait until all the partitions are available. A running batch starts again after the last committed segment, under the same execution UUID. A paused batch stays paused.
3. If the log reports a missing object, restore this object, then call `DurableBatches.resume(node)`.

See the [configuration of a durable batch](https://github.com/fg1nc/legio/blob/main/legio-batch/README.md#freeze-the-code-and-the-inputs) for the Java parameters and the conditions of a resume.

### Follow your computations in the console

In `legio-console --ui`, the **Calculs → Détachés** (Computations → Detached) tab lists the detached computations, the scheduled ones and the services. It lets you
cancel or remove them. The console follows the same rights as the other members: a detached computation appears there only
if `readableBy` or `controlledBy` contains its identity, shown under the list. Set it with `LEGIO_NODE_ID` to know it in advance.

### During a network partition

Only the side that sees **more than half of the data members** carries on with the detached computations. The other side suspends them, then resumes them on its own when the members find each other again.

| Situation | Detached computations |
|---|---|
| Partition 2 against 3 | The 3 carry on, the 2 suspend |
| Partition 1 against 1, or 2 against 2 | Both sides suspend |
| One member out of two fails (crash) | Suspended: the survivor cannot tell a crash from a network partition |
| One member out of two stops cleanly | The survivor carries on |
| Successive crashes from 5 down to 2 members, with the time to detect them | Carry on |

Plan **three data members** so that one crash suspends nothing. The *lite* members do not count.

- **Suspended side.** The current step is interrupted and its result discarded. Code that ignores the interruption carries on, with no effect on the job. `status` reports `SUSPENDED` and the member’s log carries a single line. `submitDetached`, `cancel` and `remove` are refused with `JobRefusedException` (`UNAVAILABLE`), and nothing is recorded: replay the request later or from the other side. A result that is already published stays readable.
- **Resume.** It is automatic. The interrupted step starts again from its beginning.
- **Member lost for good.** Restart it with the same identity (`LEGIO_NODE_ID` or its identity directory), or start a new member at the same address. The cluster then knows that the old process no longer runs. First check that it is really stopped: replacing a member that is only isolated can make the job run on both sides.
- **Same identifier on both sides.** If all the copies of a job are on the suspended side, the other side does not know it and accepts a new submission under the same identifier. When the network comes back, **the most recently accepted submission is kept, the other job and its result are lost**. To avoid this, give each submission its own identifier, for example with the date or a UUID: two different computations then never replace each other. Replaying the same request on the other side can only redo the same computation.
- **What is not guaranteed.** In the first seconds of a network partition, before it is detected, both sides can run the same step. A single result is kept when the network comes back: a success wins over a failure, then the most recent attempt wins. The external effects, however, may have happened twice. A member restarted while it is isolated forms a new cluster and accepts jobs.

The precise rule is in [ARCHITECTURE.md](../ARCHITECTURE.md#9-distributed-compute-milestone-4).

### Starting a Dataset from a step

A step can start a Dataset action, including with the classes of a [deployed application](../reference/compute.md#distributed-computation).

```java
var definition = JobDefinition.of(ctx -> Datasets.on(ctx.legio())
        .<String, String>fromMap("commandes")
        .count());
```

Use the actions that wait for their result, like `count()`. They give back the execution slot of the step
during the wait. A `countAsync().join()` keeps it and can block the member if all its slots wait this way.

### Read the next day from another Java member

The member `suivi` of the example can call `legio.jobs().result("cloture-2026-12-24")`
after the submitter has left. Each call checks its rights. The value can expire
between the call to `status` and the call to `result`. In that case, handle `JobResultExpiredException`.

`retainResultFor` covers 1 ms to 30 days, in whole milliseconds, with a default of
24 h. The period starts when the success is published. Keep the clocks of the members
synchronized. As soon as the deadline is reached, the readers refuse the value and the primary removes it
from the registration on its next pass. The identifier, the rights and the final state
stay in memory until `remove(id)`. Plan this removal once a replay is no longer useful, or let the cluster do it after a
[set time](../reference/compute.md#removing-finished-jobs).
Changing the period in a new request on the same identifier gives `CONFLICT`.

### Publish a large output

The serialized final value is limited to **256 KiB**, encoding included. If the report
exceeds this size, write the rows as you go into a map dedicated to this computation,
then return a `ClusterJobs.MapOutput` with its name and the expected number of rows.
The [publication demo](../../legio-examples/src/main/java/io/fginc/legio/examples/compute/JobPublicationDemo.java)
starts the evening JVM and then the morning JVM with `./gradlew demo -Pdemo=publication`.

```java
// Last step, after the write of the 100 rows is confirmed
return new ClusterJobs.MapOutput("rapport-42", 100);
```

```java
// Another authorized JVM, after publication
var sortie = (ClusterJobs.MapOutput) legio.jobs().result("cloture-42");
String ligne = legio.<Integer, String>memberMap(sortie.name()).get(0);
```

Legio checks the number of rows at publication and at each read of the reference,
without gathering the rows. A missing or incomplete map fails at publication. If
rows are lost after publication, `result` throws `LegioException`. The expected number
must be positive. For an empty output, return an empty value directly.

The count does not detect a replacement with the same number of rows. Choose a unique
name, wait for the writes to be confirmed and keep the map unchanged during the
reads. The rights of the job protect the reference. The application manages separately
the access to the map and its cleanup, including on cancellation. Neither `remove` nor
the expiry of the result deletes the map.

## Get a result from another JVM

By default, only the member that starts an action receives its result. With `publishing`, the actions that come from this view also publish their result in the cluster. For a join, build both of its inputs from the same view. Use a `…Tracked` action to get the identifier and the typed future. This example allows the member whose `nodeId` is `lecteur` to read, and `operations` to read and to cancel.

```java
var acces = new io.fginc.legio.dataset.api.DatasetJob.Access(
        java.time.Duration.ofMinutes(5),
        java.util.Set.of("lecteur"),
        java.util.Set.of("operations"));
var calcul = Datasets.on(legio).publishing(acces)
        .<String, String>fromMap("commandes")
        .values()
        .toKeyed(ville -> ville, ville -> 1)
        .reduceByKey(Integer::sum)
        .entries()
        .takeOrderedTracked(10, (a, b) -> {
            int ordre = Integer.compare(b.getValue(), a.getValue());
            return ordre != 0 ? ordre : a.getKey().compareTo(b.getKey());
        });
String id = calcul.id();
System.out.println(id);
var classement = calcul.result().join();
```

Pass `id` on through your application. To check only the state without loading the application classes, use `Datasets.on(legio).outcomeStatus(id)`. The member `lecteur` joins the same cluster, with the same types and serializers, then queries the publication.

```java
var publication = Datasets.on(legio).outcome(id).orElseThrow();
switch (publication.status()) {
    case RUNNING, COMMITTING -> System.out.println("En cours");
    case SUCCEEDED -> System.out.println(publication.result());
    case CANCELLED -> System.out.println("Annulé");
    case FAILED -> System.out.println(publication.error());
    case EXPIRED -> System.out.println("Accès expiré depuis " + publication.expiresAt());
}
```

- **Attempts and result.** `job(id)` follows the stages of the first attempt. `outcome(id)` includes the possible recoveries after a loss of the cache, the local reduction and the final commit of a write. If the future succeeds, the published result can be read again after the submitting member has left, as long as one copy remains. A departure before the publication can leave an action waiting. Each waiting phase is limited to 24 hours. Recovery after the whole cluster has stopped remains outside the guarantee.
- **Cancellation.** The submitting member and the controllers can call `Datasets.on(legio).cancelJob(id)`. In a connected cluster, the first transition recorded by the primary decides. The method returns `true` if the cancellation wins or has already taken place. From `COMMITTING` on, the commit of the output has priority and can still fail. If the answer is lost, read `outcome(id)` again. The running tasks can carry on despite the interruption. `externalEffectsPossible()` flags the `write`, `foreach`, `saveToMap`, `visitWhile` or `anyMatch` actions whose effects can remain, even after a cancellation. Make the user functions idempotent too.
- **Rights and retention.** The checks apply to the UUID of the member in a trusted cluster. Set `nodeId` or keep the default identity directory to keep the rights after a restart. With `persistIdentity(false)` and no `nodeId`, the UUID changes at each start. These checks separate neither the users of one member nor the code that runs on it. A member with no right receives `SecurityException`. The result is available from 1 ms to 1 h after the end, depending on `retention`. It then becomes `EXPIRED` with no value for about one minute before it is deleted. An unknown, unpublished or forgotten identifier returns `Optional.empty()`.
- **Volume.** Beyond 256 KiB serialized, the publication fails with no truncated result. Use `saveToMapTracked("classement")` for a large output. `outputMap()` gives its name. Check `SUCCEEDED` before you read the map, which can contain partial writes. The rights and the retention period of the publication do not carry over to this map.

From the repository root, then try the [distributed demos](../examples/demos.md).

```bash
./gradlew demo -Pdemo=dataset
./gradlew demo -Pdemo=dataset-jobs
./gradlew demo -Pdemo=stream-windows
./gradlew demo -Pdemo=stream-exactly-once
```

The first one submits a computation from a lite member. The second follows a running job. The last two show how late events are handled and how a job resumes from a checkpoint.

A task can be run again after a failure. Avoid non-idempotent external effects in the transformations. A recovery that commits the outputs exactly once depends on the protocol of the sink. The demo uses a transactional sink. The [Kafka connector](../../legio-stream-kafka/README.md) can deliver the same message several times on output.

## Share the slots between applications

On each compute member, map the stable identifiers of the members
that submit the tasks to their applications. Two members can share
the same quota. Here, the two closing submitters together use at most
three of the four slots of each compute member.

```java
import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.compute.protocol.ComputeScheduling;
import java.util.Map;

var policy = new ComputeScheduling(
        Map.of("cloture-1", "cloture", "cloture-2", "cloture", "sim-1", "simulation"),
        Map.of("cloture", new ComputeScheduling.Limit(2, 3),
               "simulation", new ComputeScheduling.Limit(0, 4)),
        2);
var config = LegioConfig.builder()
        .service(ClusterExecutor.SERVICE)
        .taskConcurrency(4)
        .option(ComputeScheduling.POLICY, policy)
        .build();
```

On each standalone `legio-server` worker, the equivalent settings are

```sh
export LEGIO_TASK_CONCURRENCY=4
export LEGIO_COMPUTE_POLICY='2;cloture:2:3:cloture-1,cloture-2;simulation:0:4:sim-1'
```

The first number is the positive number of admissions per priority boost.
Each subsequent group gives an application name, integer priority, positive
slot limit and comma-separated list of submitting member IDs. Separate
groups with semicolons. Each application and member ID must occur once.
You can also supply the policy with `--compute-policy` or `LEGIO_COMPUTE_POLICY_FILE`.

The highest priority goes first among the applications that
still have quota. The running tasks carry on. In this example,
a waiting application gains one point every two admissions.
At equal priority, the one that has waited the longest goes first.
After each admission, its bonus goes back to zero. The jobs of one
application take turns. The quotas are local caps,
with no capacity reservation.

The members with no assignment share priority zero and the global limit
of the compute member. With no policy, the rotation between jobs is unchanged.
Local calls use the identity of the local member.
Two applications submitted from the same member therefore share the same rule,
even if they use distinct Java archives.

A subtask submitted from the thread that runs the task counts for the member
that submitted the first task, whichever member starts it. The same goes
for the batches, the aggregations and the datasets started from this thread. A detached
job counts for the member that submitted it. A named, scheduled or service job
counts for the member that runs it.

The quota follows the thread of the task. A subtask submitted from
`CompletableFuture.supplyAsync(...)`, from a pool of the task or from a thread
that it starts counts for the member that runs the task: the cap of
the submitter’s application no longer applies. To keep the submitter, read
`PaidCompute.payer()` on the task’s thread, before you change threads, then
pass it to `PaidCompute.submit(...)`.

```java
import io.fginc.legio.Mandatum;
import io.fginc.legio.MemberContext;
import io.fginc.legio.compute.protocol.PaidCompute;
import io.fginc.legio.engine.Compute;
import java.util.concurrent.CompletableFuture;

Mandatum<String> tache = ctx -> {
    var membre = MemberContext.of(ctx.legio());
    var calcul = membre.engine(PaidCompute.class);
    String payeur = calcul.payer(); // on the task’s thread
    Mandatum<String> sousTache = sous -> sous.member().uuid();
    var envoi = CompletableFuture.supplyAsync(() -> calcul.submit(
                    ctx.member(),
                    MemberContext.encodeTask(sousTache),
                    new Compute.Context(membre.newId(), "CALL", -1, 0),
                    payeur))
            .thenCompose(reponse -> reponse);
    return (String) membre.serializer().fromBytes(calcul.await(envoi));
};
```

`calcul.await(...)` gives back the slot of the task during the wait, like `get()`.
A member that does not announce `compute.payer@1` counts the
subtask for the member that sends it.

The quotas share the slots between applications that trust
each other. They are not a barrier between them: a member chooses its
identifier and can declare any submitter, and so draw on the quota
of another application.

A task that waits for a subtask with `get()` or `join()` gives back its slot, then
takes one again in the same quota. The wait can therefore exceed the timeout given to
`get`. Wait for each future separately: `CompletableFuture.allOf(...).join()` keeps
the slot, and the task waits forever if its subtasks need it.

Before it sends a packet, an [adaptive batch](../../legio-batch/README.md#adaptive-distribution)
checks that a slot is free and that the quota of its application is not reached.
Otherwise, it turns to another member.

[Distributed computation](../reference/compute.md#distributed-computation) · [Datasets](../reference/datasets.md#datasets) · [Streaming](../reference/streaming.md#streaming) · [Next: persistence](persistence.md)
