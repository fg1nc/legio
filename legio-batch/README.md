<!-- Keep in sync with README.fr.md. -->

# legio-batch

[Français](README.fr.md)

Add `io.fginc.legio:legio-batch` at the same version as Legio on the caller and the
executors. Turn on the [compute service](../legio-compute/README.md) on the members
that run the packets. The function and its captures must be available and allowed on each
member. For application code, prefer a named class like this one.

```java
package example;

import io.fginc.legio.batch.Batch;

public record Square() implements Batch.Function<Long> {
    @Override
    public Long apply(long index) {
        return index * index;
    }
}
```

If the Java filter is active, declare precisely
`javaSerializationAllow("example.Square")` on the configuration builder
of each member. With a lambda, allowing only the enclosing class
can leave the generated class out of the allowlist.

```java
import io.fginc.legio.batch.Batch;

// In a method that declares InterruptedException and ExecutionException
var batch = new Batch<Long>(10, 110, new example.Square());
batch.run(node.executor(), result -> {
    switch (result) {
        case Batch.Value<Long> v -> System.out.println(v.index() + " = " + v.value());
        case Batch.Failure<Long> f -> System.err.println(f.index() + " " + f.type());
    }
});
```

Here the range contains the 100 indexes from 10 to 109. The bounds must satisfy
`0 <= start < end`. The member receives one copy of the function per packet of
at most 64 indexes. The captures must be serializable. Use immutable
data and a seed derived from the index to get the sequential result:
`new SplittableRandom(seed.forIndex(index))`, where `seed` is a `SimulationSeed`.
Two simulations with neighboring seeds, 1 and 2 for example, give unrelated draws. With `seed + index`
instead, they would share the draws of all their indexes but one.
The seed of an index stays the same on every version of Legio. The draws depend on the JDK: run all the members
on the same one. `nextGaussian`, for example, changed in JDK 22. Use `StrictMath` rather than `Math` to get the same
result on every machine.
The departure of a member can cause the packet to be replayed. Avoid side effects.

The overload with `node.executor()` blocks. It hands the results to the consumer in index order
before it submits the next packet. The memory depends on the size of a packet
and on the data that the consumer keeps. Each response must fit within
the message limit of the cluster.

A null value is a success. A business exception produces an error at its index
and the computation continues. The exception message is sent to the caller, so avoid
putting secrets in it. A transport or serialization error can interrupt
the whole batch. An exception from the consumer stops the reading.

To cancel, interrupt the calling thread, for example with `Future.cancel(true)`
on a task submitted to an `ExecutorService`. The caller asks for the cancellation of the
active packet. Long computations must honor interruptions. Results
already handed over stay valid. There is no durable resumption after the session is lost.

## Adaptive distribution

On members that have the same version of `legio-compute`, pass the node
and the credits to the adaptive overload of `run`.

```java
var credits = new Batch.Credits(4, 3L * 1024 * 1024, 512 * 1024);
var batch = new Batch<Long>(0, 1_000_000, new example.Square());
batch.run(node, credits, result -> {
    // Process each result as it is delivered, in index order.
});
```

In this example, each call accepts at most 4 pending packets and 3 MiB
of payload. A packet reserves the size of its serialized request and 512 KiB
for its response. Both credits stay reserved until the last result of the packet
is consumed, even if its response arrived early. The limit
excludes the network headers, the temporary serialization allocations and the
decoded objects. It does not apply to the other calls. A request that is too
large is refused before it is sent. The member rejects a response that exceeds
its reservation before transmitting it. In both cases, the batch stops.
Size the reservation for the largest outputs, errors included.

The batch uses the executors announced at startup. Each one processes a single
packet of this batch at a time. Before each assignment, the coordinator checks
that a slot is free and that the [quota](../docs/guides/compute.md#share-the-slots-between-applications)
of the application is not reached. This instantaneous indication can change if another
call submits work between the check and the send. A saturated member
is evaluated again after a response, or after 25 ms if credits are still available.
If all of them are busy, the batch waits. You can still cancel it by interruption.

Each member starts with at most eight indexes. A moving average of the
round-trip time per index aims at 250 ms per packet. The size also takes into
account the volume of the previous response. It can at most double at each
step and stays between 1 and 4,096 indexes. The departure of a member or a
communication error interrupts this targeted mode and triggers a request
to cancel the other packets. The results already consumed stay valid.

### Place the packets close to the data

If the data is spread in ranges, give the preferred member for
each one. Here, each block of 1,000 indexes is on one member, in turn.
`owners` is a list of `Member` that the application knows.

```java
java.util.function.LongFunction<Batch.Placement> placement = index -> {
    long block = index / 1_000;
    var owner = owners.get((int) (block % owners.size()));
    return new Batch.Placement(owner, (block + 1) * 1_000);
};
batch.run(node, credits, placement, result -> {
    // Consume the results in index order.
});
```

The coordinator calls the placement function once at the start of each range, a few ranges before it delivers the
results of that range. The function stays on the caller and can look up a local catalog. The exclusive bound must be
greater than the requested index. The last packet stops at the end of the batch at the latest. To read by pages, use
`batch.cursor(node, credits, 1000, placement)`.

A free member takes the next range that belongs to it, then a range of a
member that announces the same host name. Failing that, it helps finish the first
range in progress, even if its data is elsewhere. No packet in flight is duplicated. All the executors
must therefore be able to access the data. Without a placement hint,
the usual order of the available executors is kept.

The results are delivered in index order. A packet computed early
therefore keeps its credits until its turn, and the batch does not move further ahead than its
credits. Plan more packets than members, and short ranges of
a few packets each. With one very long range per member, most of the packets
are computed far from their data. Measured with 1 ms per index and 16 packets of credit:

| Indexes per range | Close to the data, 2 members | Close to the data, 4 members |
|---|---|---|
| 50 | 100% | 99% |
| 250 | 99% | 97% |
| 1,000 | 99% | 89% |
| 16,000 / number of members | 62% | 37% |

## Read the results by pages

```java
var batch = new Batch<Long>(0, 1_000_000, new example.Square());
var credits = new Batch.Credits(4, 3L * 1024 * 1024, 512 * 1024);
try (var cursor = batch.cursor(node, credits, 1000)) {
    System.out.println(cursor.jobId());
    for (var page = cursor.nextPage(); !page.isEmpty(); page = cursor.nextPage()) {
        cursor.estimatedRemaining().ifPresent(d -> System.out.println("Remaining read time ≈ " + d));
        for (var result : page) {
            // Process each value or error before moving on.
        }
    }
    System.out.printf("%d indexes delivered, %d errors%n", cursor.delivered(), cursor.errors());
}
```

`estimatedRemaining()` estimates the duration of the next calls to `nextPage()`, without the pauses
of the reader. It multiplies the remaining indexes by the average time per index since the first
page: the time spent in `nextPage()` divided by the indexes delivered. The pages served
from memory and those that wait for a packet offset each other, whatever the
page size. For a regular batch, the estimate stays within 15% of the real time after
the first tenth of the batch. A change of pace during the batch shows only
gradually. The estimate is absent before the first measurement or after an early
close, and is zero once all the results are delivered.

The first call to `nextPage()` starts the computation. A single thread reads the cursor.
Each immutable page contains 1 to 65,536 results, depending on the size you choose.
Only the last one can be shorter. An empty page marks the end.
The counters of the cursor cover the pages returned. A transport error
closes the cursor without delivering the incomplete page. To leave early,
close the cursor. To interrupt a blocked read, interrupt its thread.

The cursor decodes one packet at a time and keeps the credits of the packet it has started.
Between two reads, only the packets already submitted can finish. The page
size limits the number of objects, on top of the budget of the serialized packets.
Do not keep the old pages if you want to bound the memory.

In Observatory, open **Calculs → Tâches** (Computations → Tasks), select the batch that matches `jobId()`.
Each member shows the indexes processed, the errors per index and the average throughput
in indexes per second of computation, serialization included. These measurements cover
the packets finished on the member, which can be ahead of what the client has read.
A packet failure appears in the tasks. Each member keeps at most
64 batches for ten minutes after the last packet counted.

Run `./gradlew demo -Pdemo=batch-monte-carlo` to compare one million points
on two members with the sequential reference. The seed depends on the index,
so the boundaries of the pages and the packets do not change the result.

## Reduce the results in a reproducible order

For a `Batch<Double>` named `tirages`, choose only one of the following operations.
Each call runs the batch.

```java
import io.fginc.legio.batch.BatchReduction;

double somme = BatchReduction.sum(tirages, node, credits);
long positifs = BatchReduction.fold(tirages, node, credits, 0L,
        (nombre, valeur) -> valeur > 0 ? nombre + 1 : nombre);
```

The coordinator applies the reduction function in increasing index order.
With deterministic inputs and a deterministic function, changing the number of members or the size
of the packets therefore does not change the result. A failed index interrupts the reduction
with an `IllegalStateException` that gives this index.

To keep the small contributions in spite of values of opposite signs, `sum`
adds the binary values exactly with `BigDecimal` and rounds only once
to `double`. This computation costs more than a direct addition. It refuses null
or non-finite values and reports any final overflow with an `ArithmeticException`.
The application chooses the tolerance for the comparison with its reference.

## Chain two phases

`PhaseBarrier` starts the next phase only once, when all the values of the current phase
are recorded. Connect the continuation, then start the batch with `run`.

```java
import io.fginc.legio.batch.PhaseBarrier;

var carres = new java.util.HashMap<Long, Long>();
var phase = new PhaseBarrier(0, 100_000);
var suite = phase.completion().thenRunAsync(() -> agreger(carres), executor);
phase.run(new Batch<>(0, 100_000, new example.Square()), node, credits,
        valeur -> carres.put(valeur.index(), valeur.value()));
```

`run` blocks and records the values in index order. A failed index, a lost
member, an interruption or an exception while recording ends the phase in error: the continuation does
not start and `suite` receives the cause. A phase can combine several batches started in parallel,
each on its own indexes. If one fails, the others stop at their next result.

With a cursor, pass each recorded result to `phase.accept(result)`, which recognizes the
errors, and call `phase.fail(error)` if the read throws an exception. The barrier lives in the
memory of the coordinator: it does not survive its shutdown.

## Detach a batch

On a member that has the compute service, prepare an identifier and a
dedicated map, empty, without expiration or eviction. Keep these two names before
the call, including for the case where you lose the response.

```java
var credits = new Batch.Credits(2, 1_000_000, 100_000);
var job = new Batch<Long>(10, 110, new example.Square())
        .detached(credits, "carres-42-resultats")
        .readableBy("lecture")
        .controlledBy("operations");
var receipt = node.jobs().submitDetached("carres-42", job);
```

Once the client has the receipt, it can leave the cluster. A new identical
submission returns the same fingerprint and the initial acceptance date with
`created() == false`. It gives no additional right. The `ClusterJobs`
registry compares the bounds, the function and its serialized captures, the
credits, the map, the retention and the rights sorted by role. Any difference
triggers `JobRefusedException` with the reason `CONFLICT` as long as the job exists.
Prefer a named, immutable function whose serialization is reproducible.

On the authorized member, once the job has succeeded, read the rows by absolute index.

```java
var jobs = node.jobs();
if (jobs.status("carres-42").state() == io.fginc.legio.ClusterJobs.State.SUCCEEDED) {
    var output = (io.fginc.legio.ClusterJobs.MapOutput) jobs.result("carres-42");
    var rows = node.<Long, Batch.Result<Long>>memberMap(output.name());
    System.out.println(rows.get(10L));
}
```

The coordinator runs a packet itself if all the slots are busy
and it has no packet in flight. A replay can compute the same indexes again.
The credits bound the packets in flight. The map keeps one row per index,
errors included. Plan the matching memory on the cluster.
The rights of the job protect the published reference. The application must protect
the map separately, never share it between batches and clean up the rows after
use, including after a failure or a cancellation. Removing the job does not delete
them. The loss of all the in-memory copies is not covered by the guarantee.

## Resume a batch on another coordinator

To resume while the cluster is running, configure the same [fixed voters](../legio-coordination/README.md)
on all the members and turn on the service on all the potential coordinators.

```java
builder.nodeId("A").cpVoters("A", "B", "C").service(Batch.COORDINATION);
```

On `legio-server`, `LEGIO_CP_VOTERS` sets the voters and turns on the service.

```sh
LEGIO_NODE_ID=A LEGIO_CP_VOTERS=A,B,C java -jar legio-server.jar
```

The computed class and its dependencies must also be on each server.

Use two separate maps reserved for this batch, replicated, without eviction or
expiration. The application controls their access and their cleanup.

```java
var batch = new Batch<Long>(10, 100_000, new example.Square());
var credits = new Batch.Credits(4, 4_000_000, 500_000);
var job = batch.coordinated(credits, "calcul-42", "pages-42").readableBy("B");
var receipt = node.jobs().submitDetached("simulation-42", job);
```

The first step of ClusterJobs sets one identity per run. The second one
acquires a mandate in the registry of the service. Each segment contains at most
256 results, fewer if their size exceeds 4 MiB. The coordinator writes it as a single block,
named by its SHA-256 digest, which also covers the digest of the previous segment. It waits for the
confirmation of the data quorum, then publishes. The Raft registry keeps
only the digest of the last segment, the next index and the attempt identity.
A decision compares the mandate and the revision. If the response is lost, the
coordinator rereads the decision before it goes on.

After a reassignment by ClusterJobs, the new coordinator resumes at the first unvalidated index. Two simultaneous
attempts can compute the same indexes, but only one can publish. The other leaves at most some segments that nothing
points to. The batch deletes them when it succeeds. If a member leaves with a packet, the batch recomputes the
unvalidated range on the remaining members. After ten attempts in a row without a new segment, it stops: the
function may be bringing down the members that run it. Only the segments of the validated chain feed the output map,
after the last decision, once their digest is checked. This copy can be replayed. Read the output after the status
is `SUCCEEDED`. The `detached` submission is still available without fixed voters.

Without a Raft majority, no new root can be validated. A segment
already started can still be written without being published. If a copy is missing, the batch waits for
its return, and a warning reports it every minute in the logs. A lost
or altered segment stops the batch and names that segment.
Plan room for both copies and for the abandoned attempts. Empty
the intermediate map once the job is finished.
A batch submitted with `Batch.coordinated` does not resume after the whole cluster stops.
To keep the decision, the code and the inputs on disk, see the next section.

## Freeze the code and the inputs

A durable batch no longer depends on the classes installed on the members or on the current
content of your maps. `DurableBatches` first copies the JARs and the maps it reads, then
accepts the batch. You get the receipt when the decision is on the disk of a majority
of voters.

Configure each data member and each voter in the same way, with
[`legio-persistence`](../legio-persistence/README.md). A *lite* member that runs
computations without voting turns on only `Batch.COORDINATION`.

```java
builder.nodeId("A").cpVoters("A", "B", "C")
        .service(Batch.COORDINATION)
        .persistentMaps("risque-objets*", "risque-resultats*")
        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
        .topology(Topology.of("", "machine-1"));
```

Give each voter the name of its machine, with `topology` or `LEGIO_HOST`. For a trial
on a single computer, declare three names. This trial does not protect against a failure of the computer.

The function receives the copies as its second parameter.

```java
public record Scenario(long graine) implements DurableBatch.Function<Long> {
    @Override
    public Long apply(long index, DurableBatch.Sources sources) {
        var positions = sources.<String, Position>map("positions");
        // Compute from the index, the seed and the frozen positions.
        return positions.get("p1").montant() * (graine + index);
    }
}
```

```java
var batches = DurableBatches.on(node, "risque-objets");
var code = batches.freezeCode(Path.of("risque-7.jar"), Path.of("taux-2.3.jar"));
var positions = batches.freeze("positions/2026-12-24", "positions");
var credits = new Batch.Credits(4, 4_000_000, 500_000);
var cloture = new DurableBatch<>(0, 100_000, new Scenario(42), code, credits, "risque-resultats-24")
        .reading(positions)
        .readableBy("B");
var receipt = batches.submit("cloture-2026-12-24", cloture);
```

`node.jobs()` then gives the state and the result, as for a coordinated batch.
`batches.snapshot("positions/2026-12-24")` finds a copy again from another member.

| Item | What is frozen |
|---|---|
| Code | Classes, resources and `META-INF/services` of the JARs, 64 MiB at most once uncompressed. Also provide the dependencies, without Legio. |
| Parameters | The function and its captures, copied at submission. |
| Inputs | A named copy of each map read. A name always refers to the same data. |
| Formats | The registered types, the `TypeSerializer` classes present in the JARs and the Java serialization setting. |

The frozen code sees the JDK, the Legio APIs and its own JARs, nothing else. A forgotten
class is named in the error, even if the member has a version of it.
Stop the writes to the map during `freeze`. The date and the author of each entry are
compared before and after the copy: any write causes a refusal, even if it puts the same
value back. An empty or encrypted map is refused too.

**Refusal before acceptance.** `freeze`, `freezeCode` and `submit` query each
member. An absent voter, a map that is not persistent, `persistenceSync` other than
`ALWAYS`, `backupCount` at 0, an expiration, an eviction, encryption or a
`MapStore` cause a refusal that names the member and the cause. The same goes for an undeclared
machine, for two voters on the same machine, and for a member whose version of Legio or
major version of Java differs from that of the member that submits. `submit` also rereads
all the copied entries with the frozen classes. Legio trusts the declared machine names.

**Before each publication.** A segment is published only once it is on the disk of two members.
A member that restarts during the batch is queried again before the next publication.
If it no longer keeps its data on disk, the batch stops and names that member. Restore its
configuration, remove the job and send the same request again.

**Absent or altered object.** The code and the copies are checked by digest at submission, then at each attempt, and
the segments when they are read. A missing object stops the batch with its name, without falling back to another
version. Restore it, remove the job with `node.jobs().remove(id)`, then send the same request again. The computation
resumes after the last validated segment.

**Shutdown of the whole cluster.** Restart the members: the batch starts again on its own after the last validated
segment, as soon as the persistent maps are served. See
[Resume, restore and clean up](#resume-restore-and-clean-up).

**Upgrade.** A batch finishes with the version of Legio and the major version of Java under which it was
accepted. After an upgrade, the same request is refused as long as the batch is not finished.
Start the old version again to finish it, or submit it under another identifier. So finish
the durable batches before you upgrade the cluster.

The results are written by segment during the computation, then row by row into the output,
32 at a time. This last copy waits for the disk for each row and takes most
of the write time. Give each batch its own output map and prefer results in JDK
types, which can be read without the frozen code. The frozen objects and the intermediate pages stay in memory
and on disk until the [cleanup](#clean-up).

Run `./gradlew demo -Pdemo=durable-batch` to freeze a closing, change its source
map, stop the three members and find the same receipt again.

## Run without a Java application

`legio-server` accepts a durable batch [from the command line](../legio-cli/README.md#start-a-durable-batch),
over HTTP, with Nuntius or with the Python client. The servers do not need to know your class.
Compile it with `legio-batch`, then package it in a JAR without Legio.

```java
public record Scenario(long graine) implements DurableBatch.Function<Long> {
    @Override
    public Long apply(long index, DurableBatch.Sources sources) {
        long montant = Long.parseLong(sources.<String, String>map("positions").get("p1"));
        return montant * (graine + index);
    }
}
```

The class is a `record`. Each component receives the text of the `param.` option of the same name. The accepted
types are `String`, `int`, `long`, `double`, `BigDecimal` and `boolean`. An unknown, absent
or unreadable parameter is refused, and the error names it.

Each read of a copy goes through the network. If all the indexes read the same data, keep it
in memory. A `record` has no field for that: in this case, it implements
`Supplier<DurableBatch.Function<Long>>` and returns a class with a `transient` field.
[The demo](../legio-examples/src/payload/java/sample/Scenario.java) gives a complete example.

On each server, declare the voters, the machine, the persistent maps and an operator token.

```sh
export LEGIO_NODE_ID=A LEGIO_HOST=machine-1 LEGIO_CP_VOTERS=A,B,C
export LEGIO_DATA_DIR=/var/lib/legio LEGIO_PERSISTENCE_SYNC=always
export LEGIO_PERSISTENT_MAPS='durable-objects*,resultats*'
export LEGIO_HTTP_TOKEN_FILE=/run/secrets/legio-token
```

| CLI | HTTP with the operator token |
|---|---|
| `batch freeze positions as=positions/v1` | `POST /batches/freeze`, form with `map` and `name` |
| `batch submit …`, sending the JARs | `POST /batches/code`, the JAR in the body, returns `code` |
| `batch submit …`, request | `POST /batches/submit`, form described in [the contract](../clients/openapi.yaml) |

```sh
code=$(curl -sf -H "Authorization: Bearer $LEGIO_TOKEN" --data-binary @calcul.jar \
  "$LEGIO_SERVER/batches/code" | jq -r .code)
curl -sf -H "Authorization: Bearer $LEGIO_TOKEN" "$LEGIO_SERVER/batches/submit" \
  -d id=cloture-42 -d class=exemple.Scenario -d from=0 -d to=100000 -d output=resultats-42 \
  -d "code=$code" -d param.graine=42 -d source=positions/2026-12-24
```

The code you send runs inside the servers with their rights. Give the operator token only to
the people who are allowed to deploy code there.

| Response | Cause |
|---|---|
| 400 | Class, parameter, range or JAR refused |
| 403 | Operator token absent |
| 404 | JAR or copy absent, to be sent again |
| 409 | Identifier or copy name already taken by different content |
| 503 | Voter absent, map not persistent or setting missing, named in the response |
| 504 | Unknown outcome. Send the same request again |

Run `./gradlew demo -Pdemo=durable-command` to send a JAR to three servers, kill them in the middle of the
computation, then get all the results with the same command.

## Follow a batch and measure the risk

The console and `legio batch status` answer two questions: **what is already safe**, and **what would a
stop cost now**?

```text
cloture-42  RUNNING on B, attempt 2
  saved       61 440 of 100 000 (61 %)   on two disks, survives a full stop
  at risk     180                        computed, not saved yet: recomputed if B stops
  failed      12                         the function threw, kept as rows
  redone      up to 436                  computed again after an interruption
  protection  2 copies, 2 of 3 voters (C absent): no further loss tolerated
```

| Line | Meaning |
|---|---|
| `saved` | Results written to two disks, failures included. A full stop does not lose them |
| `at risk` | Results computed but still in memory. They are computed again if their member stops. `unknown` if this member does not answer |
| `failed` | Indexes for which your function threw an exception. The error is kept in place of the value |
| `redone` | Upper bound of the number of indexes computed a second time after an interruption |
| `written` | Once all the indexes are saved, rows already copied into the output map |
| `protection` | Number of failures that the batches can still withstand |

Protection has three levels.

| Console | `margin` in JSON | Meaning |
|---|---|---|
| Protégé (Protected) | `PROTECTED` | One machine can stop, the batches continue |
| Sans marge (No margin) | `NO_MARGIN` | The batches continue, but one more failure makes them wait |
| En attente (Waiting) | `WAITING` | Too many machines are missing to save. What is saved stays |

The same view exists in Java and in Nuntius with `DetachedBatches.on(client).durableProgress(id)`, over HTTP with
`GET /batches/status?id=cloture-42` and in Python with `durable_progress("cloture-42")`. You need the right to read
the batch. In the web console, the **Calculs → Lots** (Computations → Batches) tab shows the operator all the
durable batches, without any value or error text.

To be warned without watching the screen, see the [two alerts ready to
copy](../docs/guides/metrics-grafana.md#monitor-durable-batches).

## Resume, restore and clean up

This section is about the batches accepted by `DurableBatches`.

### After a full stop

You have nothing to send again. When the members return, each batch goes back to the state you had given it.

| Before the stop | On return |
|---|---|
| Running or waiting | It starts again after the last validated segment, with the same rights and the same run UUID, without a second `submitted` event |
| Paused | It comes back paused and waits for `RESUME`, under the same UUID |
| Failed | It starts again under the same UUID, which will therefore receive a second outcome. The cause of the failure may have disappeared with the restart |
| Canceled or removed with `jobs().remove(id)` | It does not come back. The same request makes it continue under a new UUID |
| Finished | Its results are in the output map. Its job is not created again. The same request creates it again under a new UUID and copies the results again |

The persistent maps wait for the return of all the data members, for at most
`persistenceRecoveryTimeout` (5 min). If partitions are still missing, the batches wait, with a warning
in the logs. If a frozen object is missing, the warning names it. Restore it, then call `DurableBatches.resume(node)`.

A pause, a cancellation or a removal is written to disk before it takes effect. The member that asks
for it must therefore have the `Batch.COORDINATION` service. If the write fails, the batch does not change.

### On blank machines

The backup of the maps is enough: it also contains a copy of each decision. Add
[`legio-backup`](../legio-backup/README.md) to the member that makes the backup. A running batch waits during the
copy, then continues.

```java
node.backupMaps(Path.of("/sauvegardes/soir"));
```

To start again from this backup:

1. Stop the old cluster if it is still running. Nothing would prevent both from computing the same batch.
2. Start members with empty directories and the same configuration: number of partitions, persistent maps,
   `cpVoters`, version of Legio and major version of Java. Keep the same `nodeId` values. The rights on the batches
   are attached to them.
3. Wait until all the members see each other, then restore and resume from a single member.

```java
node.restoreMaps(Path.of("/sauvegardes/soir"));
List<String> repartis = DurableBatches.on(node, "risque-objets").recover();
```

The computation resumes at the last segment present in the backup. Without a Java application, send the request of
each unfinished batch again instead of calling `recover()`. Check your backups by going through these three
steps on test machines.

**A single machine lost.** Replace it with an empty machine that has the same `nodeId`, while the
others are running. It receives its copies and the batches continue.

If the whole cluster is stopped, start the empty machine with the others, still with the same `nodeId`. The batches
resume once all the machines are back.

It does **not** get its vote back: the two other voters both become indispensable. To return to three
voters, make a backup, then follow the steps above.

### Clean up

Legio keeps everything that a known batch uses, even a finished one. Two calls free the space.

```java
batches.forget("cloture-2026-12-24");
List<String> effaces = batches.clean(Duration.ofDays(7));
```

- `forget` deletes the job, the decision and the intermediate pages of a batch that is finished, failed, canceled or
  removed. It is reserved for the member that submitted the batch and for its `controlledBy` members. The identifier
  becomes free again.
- `clean` deletes the code and the copies that no known batch and no workflow uses, and that nobody has frozen or
  submitted for the given duration, one hour at least. It can run during the computations. Choose a duration longer
  than the wait between `freeze` and `submit` in your application.

The output map belongs to your application. Neither call touches it.

Run `./gradlew demo -Pdemo=batch-recovery` to see a closing resume after a stop, then on
three members without data.

## Chain batches from a Legio module

This section is for the developers of Legio. The package `io.fginc.legio.batch.protocol` is exported only to
`io.fginc.legio.workflow`: it is not an API for applications.

`ParentBatches.on(node, "risque-objets", "cloture-2026-12-24", "io.fginc.legio.workflow")` opens the batches of a
parent.

| Need | Rule |
|---|---|
| Rights | The batches belong to the name of the parent. Any member that takes over this name can follow, cancel and forget them. It gets no right on the other batches, and no member gets any on these |
| Cancellation | It holds even without a job: after a full stop, or before a late submission. Called on a failed batch, it returns `false` but prevents the batch from starting again after a full stop |
| Publication | `publish` freezes a map under a name of the parent. The first named copy wins, the other calls receive the same one. Giving zero entries publishes an empty copy, readable like any other. `publishValues` does the same with only the values of a batch: a failed index has no entry in it |
| Definition | `define` keeps on disk the bytes that describe the parent, after checking the whole cluster. `definition` reads them back |
| Inputs and output | `submit(id, batch, copies)` gives each copy the name under which the function reads it: two copies of the same map are then possible. `output(id)` reserves an output map under the prefix of the objects |
| Computation that is not a batch | `attempt(id)` gives a number that nobody else has, even after a full stop. `rows(id, number)` is the map of this attempt alone. `publish` keeps the first complete one, `expose` copies it into `output(id)` and `discard` empties the maps of the attempts |
| Absent voter | `submit` and `publish` continue without it, because the parent is already accepted. Only `define` requires all the voters |
| Cleanup | `clean` keeps what `keep` and `publish` have named, until `release` or `forgotten` |
| Registration | The first `define` or `keep` registers the parent under a random name, given by `registration`. Put it in the identifiers and the published names, and write through `under(name)`: once the registration is over, a late write is undone, then refused. After a write made elsewhere for the parent, call `lasts` |
| Deletion | `end` asks for the end of the registration. Then check that nobody needs the parent, and decide with `ended`, or give up with `reopen`. After that, `erase` each computation and finish with `forgotten`. Each call can be repeated safely. After a stop, any member starts again from `end` |
| Resuming a batch | `resume(id)` gives a job back to an accepted batch that no longer has one, even if it comes from a backup |
| Failed indexes | `child(id).failed()` gives their exact number, even after a full stop, and `failure(id)` shows one of them. The batch still succeeds: the parent decides |
| Frozen code | It also sees the Legio packages named at opening, one by one, without their subpackages. They are part of the definition of the batch |

Two members can act at the same time for the same parent without corrupting anything, but nothing here decides
between them: the parent chooses who drives it.

## Control from another JVM

At submission, grant the member that serves HTTP the right to read (`readableBy`) or to
control (`controlledBy`). On that server, configure an operator
token or rights by exact identifier in `LEGIO_HTTP_CLIENTS`,
for example `analyst:<token>:batch-read=run` and
`pilot:<other-token>:batch-control=run` on two lines. Use separate
tokens of at least 16 characters, and HTTPS. Control includes reading.
These rights do not give access to the raw maps. Use a unique ID per batch.

```java
try (var client = io.fginc.legio.nuntius.Nuntius.connect(uri, token)) {
    var compute = io.fginc.legio.operations.DetachedBatches.on(client);
    var view = compute.batch("run");
    if (view.state().equals("SUCCEEDED")) {
        for (long i = view.start(); i < view.end(); ) {
            var rows = compute.batchPage("run", view.revision(), i, 100);
            rows.forEach(System.out::println);
            i += rows.size();
        }
    } else if (view.state().equals("RUNNING")) {
        compute.controlBatch("run", view.revision(), io.fginc.legio.operations.DetachedBatches.BatchAction.PAUSE);
    }
}
```

| CLI | HTTP with a Bearer token |
|---|---|
| `batch open run` | `GET /batches/open?id=run` |
| `batch page run REV 5 100` | `GET /batches/page?id=run&revision=REV&index=5&limit=100` |
| `batch pause run REV` | `POST /batches/pause?id=run&revision=REV` |
| `batch resume run REV` | `POST /batches/resume?id=run&revision=REV` |
| `batch cancel run REV` | `POST /batches/cancel?id=run&revision=REV` |

Replace REV with the opaque revision received at opening. After an HTTP 409
conflict or a lost response, read the batch again before any new decision.
The last 32 commands record the time, the member and the action.
The pause is cooperative. An old attempt can still finish
operations in flight. Resuming replays the interrupted step, from the last
validated segment for a coordinated batch. The functions must tolerate the replay.
The pages of 1 to 256 results use the absolute indexes and a text
projection of the values. A business error keeps its type and its message.
