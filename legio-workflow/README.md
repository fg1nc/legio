<!-- Keep in sync with README.fr.md. -->

# legio-workflow

[Français](README.fr.md)

This module chains Batch and Dataset steps into a workflow that the cluster runs to the end, even if members
stop. Independent branches move forward at the same time, and a finished step is never done again. Export
steps write the results to a database or to files, only once.

To follow it step by step, see the [workflow guide](../docs/guides/workflows.md).

Add `io.fginc.legio:legio-workflow` at the same version as Legio. The module brings in
[`legio-batch`](../legio-batch/README.md) and [`legio-dataset-client`](../legio-dataset-client/README.md).

## Define a workflow

A step is a named record. Its components are its parameters. Those of type `Output<K, V>` are the inputs and the
steps that it reads: this is the only declaration of the dependencies.

```java
record Scenario(long seed, Output<String, Position> positions) implements BatchTask<Double> {
    @Override
    public Double apply(long index, BatchInputs in) {
        return Pricing.loss(in.map(positions), new SimulationSeed(seed).forIndex(index));
    }
}

record Exposure(Output<String, Position> positions) implements DatasetTask<String, Double> {
    @Override
    public KeyedDataset<String, Double> plan(DatasetInputs in) {
        return in.dataset(positions).values()
                .toKeyed(Position::desk, Position::amount)
                .reduceByKey(Double::sum);
    }
}
```

The code and the inputs are frozen by `DurableBatches`, as for a
[durable batch](../legio-batch/README.md#freeze-the-code-and-the-inputs).

```java
var code = batches.freezeCode(Path.of("risk-v7.jar"));
var frozen = batches.freeze("positions/2026-12-24", "positions");

var workflow = Workflow.named("close-2026-12-24", code);
var positions = workflow.input("positions", frozen, String.class, Position.class);
var losses = workflow.batch("losses", 0, 100_000, new Scenario(42, positions), credits);
var stressed = workflow.batch("stressed", 0, 100_000, new Scenario(43, positions), credits);
workflow.batch("report", 0, 100, new Report(losses, stressed), credits);
Workflow close = workflow.build();
```

`losses` and `stressed` do not depend on each other. `report` reads both. The output of a Batch step has the index
as its key and the result as its value.

You declare a Dataset step in the same way, with `workflow.dataset("exposure", new Exposure(positions))`. Its output is
the set of entries of the dataset returned by `plan`, each key only once. Zero entries is a valid output.
A step reads the output of a Batch step, the output of a Dataset step and a frozen input in the same way.

**Failed indexes.** A single failed index makes the Batch step fail. To tolerate some, give their number as the
last argument: `workflow.batch("losses", 0, 100_000, task, credits, 50)`. A tolerated index has no row in
what the next steps read. As soon as the number is exceeded, the step fails without waiting for the end of the batch.

## Read data outside the cluster

A Dataset or export step can read files or a table, without going through a map. Create the source in `plan`
or `rows`, with an address and a password that the members know:

```java
record Sales(String day) implements DatasetTask<String, Double> {
    @Override
    public KeyedDataset<String, Double> plan(DatasetInputs in) {
        return in.read(SalesFiles.of(day)) // a DataSource of your application
                .toKeyed(row -> (String) row.get("city"), row -> (Double) row.get("amount"))
                .reduceByKey(Double::sum);
    }
}
```

- A resumed step reads the data again. Once the step is finished, the next ones read its output: the data can
  change or disappear.
- The key of the step does not cover the content it reads. Put a date or a version in the parameters when the
  content changes.
- All the classes of the source must be in the frozen code.

To read, filter, add up and write without Java code, describe the workflow in a
[YAML file](../legio-workflow-yaml/README.md).

## Export a result

An export step writes rows outside the cluster. The workflow knows only the name of the destination. The address and
the password stay on the members.

```java
record ReportRows(Output<String, Double> report) implements ExportTask {
    @Override
    public Dataset<Row> rows(DatasetInputs in) {
        return in.dataset(report).entries()
                .map(line -> Row.of(List.of("desk", "amount"), line.getKey(), line.getValue()));
    }
}

var report = workflow.dataset("report", new Report(losses, exposure));
workflow.export("publish", new ReportRows(report), "reporting", "daily_risk");
```

The destination is a class of your application, present on all the members that compute:

```java
public final class Reporting implements ExportDestination {
    @Override
    public String name() {
        return "reporting";
    }

    @Override
    public DataSink<Row> open(String table) {
        return JdbcSink.into(JdbcConnector.url(System.getenv("REPORTING_URL"), "legio", "REPORTING_PASSWORD"), table);
    }

    @Override
    public String describe(Throwable failure) {
        return failure instanceof SQLException sql ? "SQLState " + sql.getSQLState() : null;
    }
}
```

Name it in `META-INF/services/io.fginc.legio.spi.Connector`, or in a `provides` clause if your application is a
Java module. It does not have to be in the frozen code. `open` receives the last argument of `export`: refuse
unexpected targets there with an `IllegalArgumentException`. This target is kept on disk and visible in the
definition: never put a password in it.

`open` can return a [`JdbcSink`](../legio-dataset-jdbc/README.md), a [`CsvSink`](../legio-dataset-csv/README.md),
a [`ParquetSink`](../legio-dataset-parquet/README.md) or your own `DataSink`, which must then be
[repeatable](../legio-dataset-client/README.md). For files, give a directory that all the members share, and a
new directory for each export. Also give your connections a timeout: a database that does not answer
occupies a compute slot.

### What is guaranteed

The rows of an export come from a single computation and are written by a single member: one transaction, or one
file made visible by a rename. An export that starts again keeps its identifier, given by `child` in `status`, and
the destination recognizes what it already has.

| Moment | What a reader of the destination sees |
| --- | --- |
| Before the end of the export | Nothing, then all the rows at once. Never a part |
| One member or all of them stop, at any moment | The same result after the resumption: all the rows, once |
| Step `SUCCEEDED` | All the rows, once |
| Step `FAILED` or `CANCELLED`, or workflow canceled | Nothing or all the rows: the response of the destination may have been lost. Look for `child` in `legio_commits` or in `_SUCCESS` |

The guarantee stops there:

- **Another workflow identifier is another export.** The identifier of the export of a workflow [deleted, then
  submitted again](#delete-a-workflow) stays the same. Before you redo a failed or canceled workflow under another
  name, check that the destination does not already have the rows. Conversely, the same workflow submitted to
  another cluster under the same identifier writes nothing more.
- **The memory is in the destination.** Do not delete the rows of `legio_commits`, or `_SUCCESS`, as long as the
  workflow can resume. A database restored to an earlier date loses the export, and the step stays `SUCCEEDED`.
- **Several exports do not form one transaction.** One can be visible before the other.
- **The database must be transactional**, including the marks table.
- **The order of the rows is not kept.**
- **An export that replaces a directory** (`overwriting()`) leaves the old result until the new one is written. So a
  computation that fails changes nothing. At the moment of the replacement, the directory is empty for a short
  instant.

Nothing reads the output of an export. To run a computation after an export, make two workflows. For a very large
volume, declare several exports, each with a part of the rows.

### When the destination does not answer

The step stays `RUNNING` and tries again, with pauses that grow up to one minute, without a time limit. `error` says
why. So a database that is down for ten minutes does not lose the computation. Repair it, or cancel the workflow.

The step fails at once if the destination refuses with an `IllegalStateException` or an `IllegalArgumentException`:
directory already taken, unexpected target. It also fails if the computation of a row throws an exception; this
attempt then writes nothing.

`error` shows only the classes of the exceptions of the destination, because their messages sometimes contain an
address or a password. To say more, return a text without secrets in `describe`. To keep the details, write them to
the log of your application at that point.

## Run a workflow

Turn on `Workflows.COORDINATION` on all the members that compute, and give them this module. For Dataset or export
steps, also turn on `Datasets.SERVICE` and add [`legio-dataset`](../legio-dataset/README.md). The rest follows
the rules of a [durable batch](../legio-batch/README.md#freeze-the-code-and-the-inputs): three fixed CP voters on
three declared machines, and writes to disk before each response. You have a single family of maps to make
persistent, that of the frozen objects.

```java
LegioConfig.builder()
        .service(Workflows.COORDINATION)
        .service(Datasets.SERVICE)
        .cpVoters("A", "B", "C")
        .persistentMaps("risk-objects*")
        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
        // nodeId, dataDir, topology…
```

```java
var workflows = Workflows.on(node, "risk-objects");
WorkflowReceipt receipt = workflows.submit(close);

// Later, from any member
WorkflowStatus status = workflows.status("close-2026-12-24");
status.steps().forEach(step ->
        System.out.println(step.name() + " " + step.state() + " " + step.attempts() + " " + step.error()));
if (status.state() == WorkflowStatus.State.SUCCEEDED) {
    var losses = node.<Long, Batch.Result<Double>>memberMap(status.step("losses").output());
    var exposure = node.<String, Double>memberMap(status.step("exposure").output());
}
```

| Call | Rule |
| --- | --- |
| `submit` | The same request returns the same receipt, from any member and even once the workflow is finished. Other code, another input or another step under the same identifier is refused with a `JobRefusedException` whose reason is `CONFLICT`: take a new identifier, or delete the old workflow |
| `status` | The state of the workflow and, for each step, its state, the identifier of its batch or of its export (`null` for a Dataset step), the number of attempts, the error and the output map. `null` if the workflow is unknown |
| `history` | What happened and when: see [Understand a run](#understand-a-run). `null` if the workflow is unknown |
| `cancel` | The cancellation is recorded before anything else, then the running computations stop, within a few seconds. It holds after a full stop. An export in progress is canceled too, but it can still succeed for a few seconds: the step is then `CANCELLED` and the rows are in the destination. Returns `false` if the workflow is unknown or already finished |
| `forget` | Deletes a succeeded, failed or canceled workflow, with everything that its steps wrote in the cluster. Throws an `IllegalStateException` as long as it is not finished. Returns `false` if there is nothing to delete. See [below](#delete-a-workflow) |

An `UnknownOutcomeException` says that the response was lost: make the same call again.

Any member that has the service can follow, cancel and delete all the workflows. Never modify an output map.

### States

| Step | Meaning |
| --- | --- |
| `PENDING` | Waits for the steps that it reads, or for a place: at most 32 steps move forward at the same time in a workflow |
| `RUNNING` | Its computation is started. `error` says what it waits for, for example an absent machine or a stopped database |
| `SUCCEEDED` | Its output is complete and will no longer change. Export: the rows are in the destination |
| `FAILED` | Batch: too many failed indexes, or a failed batch. `error` names an index and its exception. Dataset: your code threw an exception, or the cluster made three attempts fail. Export: the same, or the destination refused |
| `BLOCKED` | A step that it reads, directly or not, failed. `error` names it |
| `CANCELLED` | The workflow was canceled before its end |

A failed step blocks only what reads it: the other branches go to the end, then the workflow becomes `FAILED`.
A failed or canceled workflow does not start again. To redo it, submit it under another identifier, or
delete it first.

### Understand a run

`workflows.history("close-2026-12-24")` returns the dated facts of the run, during it and after it. They
are enough to draw the timeline, explain the waits and compare two workflows. They are written with the state
of the workflow: they survive a full stop and disappear with that state.

| Fact | Content |
| --- | --- |
| Step | What it reads, its key, its start, its end, its attempts and what it consumed |
| `TAKEOVER` | The new driver, why the old one no longer drives, and the interval when nobody was driving. This is how a full stop shows |
| `WAIT` | A step held back for one second or more: batch queued or paused, voters or copies that do not answer, silent destination, new attempt after a cluster error |
| `FAILURE` | Failed attempts: their number, the last one, the cause and the class of the exception |
| `CANCELLATION` | The member that was asked for the cancellation |

- **Consumption.** A Batch step gives its computed and failed indexes, all attempts included. A Dataset or export
  step gives, for its last attempt, the entries written, the tasks and those that were restarted, the time spent in
  the phases and the bytes exchanged. `-1` means not measured. CPU and memory are not measured per step.
- **What operators can read.** Not the data, not the parameters of a Java task, not the exception messages: the
  message stays in `status`. A workflow described in a file also keeps this file and the values of its
  parameters, in `source`: put no password in them.
- **Bounded size.** A workflow keeps its last 300 events, and the noisiest step loses its own first.
  `dropped` counts the lost events. Consecutive failures with the same cause count as one.
- **Precision.** The times are those of the member that drives, and never go backward. A wait or a failure is written
  with the next decision, at most three seconds later: losing the driver between the two erases it.
- **Before 0.11.0.** A workflow submitted with 0.10.0 is still readable. Its missing dates are `null`, because that
  version did not record them.

The **Workflows** page of the server and of the console shows these facts: the graph, the timeline, what took time,
the comparison of two workflows and the step-by-step replay. [Tour of the
page](../docs/guides/workflows.md#see-the-run).

`GET /api/observatory/workflows` gives operators the same facts, with the file under `file`, and
`?id=close-2026-12-24` gives a single workflow, with the rights of the [durable batch
tracking](../legio-server/README.md#dataset-jobs-and-stage-tracking). The list starts with the running
workflows, then follows the descending order of the identifiers, 200 at most. A member that has the service answers:
the server and the console do not need this module.

### Failures

- **Loss of the member that drives.** A single member drives a workflow. If it leaves the cluster, another one takes
  over within a few seconds. If it stays but gives no more sign of life, the takeover happens after ten seconds. The
  old one can then no longer decide anything.
- **Shutdown of all the members.** On return, the finished steps keep their output. A Batch step resumes after its
  last saved segment, with at most 256 indexes computed again per batch. A Dataset step starts again from its
  beginning, and the same happens if the member that drives is lost. An export starts again too, without writing
  anything twice. So your tasks must tolerate the replay.
- **Attempts of a Dataset step.** Each attempt writes to a map of its own. The first complete one is published,
  the others have no effect. A computation whose driver has disappeared can therefore run to its end: nobody
  reads its rows.
- **Absent voter.** An accepted workflow continues with the two others. A new submission waits for its return.
- **Upgrade.** A workflow starts and finishes with the same version of Legio and the same major version of Java.
  Finish it or cancel it first.

Publishing the output of a step needs a compute slot on each member. Very long tasks on all the
slots therefore delay the next steps. Publishing a Dataset step also sends its whole output through
the member that drives: keep the large volumes in the dataset and return aggregates.

## Delete a workflow

Legio keeps on disk everything that a workflow wrote, even once it is finished: its definition, its state and the
output of each step in two copies, the frozen copy read by the next steps and the map given by `status`. Copy the
outputs you want to keep, then delete the workflow.

```java
if (workflows.status("close-2026-12-24").state().terminal()) {
    workflows.forget("close-2026-12-24");
}
batches.clean(Duration.ofDays(7)); // the code and the inputs that nothing uses any more
```

| Deleted by `forget` | Left |
| --- | --- |
| The state and the definition of the workflow | The frozen code and inputs, and the plans of the batches, until the next [`clean`](../legio-batch/README.md#clean-up) |
| The batches of the steps, their segments and their results, the rows of the attempts | The exported rows and the mark of the export: they are in the destination |
| The output maps and the frozen copies of the steps | The maps of your application |

A call cut off by a stop leaves the workflow unknown to `status`, or intact. Nothing resumes the deletion on its own:
make the call again, from any member. Submitting the identifier again completes it too. What the
stop cut off in the removal of a large object goes away at the next `clean`.

If a member stops in the middle of a submission while another call deletes the same workflow, the identifier can stay
taken by a workflow that never started. `submit` then keeps answering `forgotten meanwhile`: call `forget`, then submit again.

### Reuse the identifier

The identifier becomes free again, for the same definition or for another one. All the steps are computed again:
nothing of the old workflow is reused, even if one of its computations finishes late on a member.

The destination of an export, however, forgets nothing:

- **Same export step**, with the same code, the same inputs and the same parameters: the export keeps its
  identifier. The destination recognizes that it already has the rows and writes none. The step is `SUCCEEDED`, even
  if the rows already present were modified by hand. To export a second time, take another workflow identifier.
- **Changed step**, or a step it depends on: this is another export. The rows are added to those of the old one.
  Delete the old ones first if your table must keep only the last computation.

## Start again from a backup

A [backup of the maps](../legio-batch/README.md#on-blank-machines) contains the finished steps and the
progress of the batches, but not the state of the workflow. On blank machines, restore it from a single member, then
submit each unfinished workflow again, with the same definition and the same identifier.

```java
node.restoreMaps(Path.of("/sauvegardes/soir"));
DurableBatches.on(node, "risk-objects").recover(); // the batches that do not come from a workflow
workflows.submit(close);
```

| At the time of the backup | After the submission |
| --- | --- |
| Finished step | Its output is reused, nothing is computed again |
| Batch step in progress | It resumes after the last segment present in the backup |
| Dataset step in progress, or step not started yet | It is computed from its beginning |
| Export done after the backup | It is done again under the same identifier: the destination recognizes the rows and adds none |
| Finished workflow | A new submission quickly returns the same result. Without it, its outputs stay in their maps, but `status` returns `null` |
| Failed or canceled workflow | Its end is lost. A canceled batch stays canceled and makes its step fail: call `forget` before you submit again |

What is **not** guaranteed:

- **A computation that changes at each run.** A lost result is computed again, while the destination keeps the
  rows of the first computation. The two are equal only if your tasks always return the same thing for the same inputs.
- **A database that is restored too.** If it dates from before the export but the cluster kept the finished step,
  nothing does it again. Delete the workflow and submit it again.
- **Two clusters running.** Stop the old one before you restore: nothing prevents them from computing the same workflow.
- **Going back in time.** Restoring a backup in the cluster that made it cancels nothing: the most
  recent values stay, and a deleted workflow does not come back.

`recover` also restarts the batches of the steps in progress. If you do not want to resume a workflow present in the
backup, delete it: `forget` stops its batches, even if it no longer has a state.

## What is refused

Each method of the builder refuses an invalid step at once with an `IllegalArgumentException`, which names the step
and says what to change. The same checks are made again on the definition read back from its bytes.

| Refusal | Correction |
| --- | --- |
| Lambda or ordinary class as a task | A named record that implements `BatchTask`, `DatasetTask` or `ExportTask` |
| Raw type or type variable, in the result or in an `Output` | The actual types |
| Expected type different from the one that the step read gives, even hidden by a cast | The exact type, without `?`: `Output<String, Position>` |
| `Output` from another builder | The one that this builder returned |
| `Output` stored inside another object | One component of the record per `Output`, or a `List<Output<K, V>>` component when their number varies |
| Cycle, unknown step (definition read back) | The message gives the path of the cycle |
| Name already taken, or anything other than 1 to 64 letters, digits, `_` or `-` (100 for the workflow) | Another name |
| `DataSource` or `DataSink` in a task: the definition is kept on disk, with their connection credentials | Open the source in `plan` with [`in.read(…)`](#read-data-outside-the-cluster) or load the data into a frozen map, and write the results with an [export step](#export-a-result) |
| Destination whose name is not 1 to 40 lowercase letters, digits, `.`, `_` or `-`, or target that is empty or longer than 4,000 characters | Another name, a shorter target |
| Parameter that is not serializable | `Serializable`, or a `transient` field |
| `HashSet`, `HashMap`, `Set.of` or `Map.of` with more than one element, whose order varies from one JVM to another | `List`, `TreeSet`, `TreeMap` or their `Linked` variants |
| More than 1 MiB of parameters per step, 1,000 inputs and steps, or 16 MiB in total | Put the data in a frozen map and read it as an input |

At submission, Legio also refuses what it refuses for a durable batch (member that would not keep the data, absent
voter, class absent from the JARs, input never frozen), and a compute member without `Workflows.COORDINATION`, or
without `Datasets.SERVICE` and the named destinations if the workflow has a Dataset or export step.

A Dataset step fails at run time, without a new attempt, in these cases:

| Cause | Correction |
| --- | --- |
| A key comes several times | `reduceByKey` or `groupByKey` before returning the dataset |
| A `null` key or value | Leave these entries out |
| `plan` returns `null` | Return a dataset, empty if needed |
| `cache()` in `plan` | Remove it: the copy would stay in memory after the step |

`plan` and `rows` describe the computation without starting it: do not call `collect`, `count` or `write` in them.

**Passwords.** All the parameters of a task are written to disk with the definition. Legio does not recognize a
password given in a `String`: never put one there. Read it on the member at the time of the computation, for example
from an environment variable.

If your application is a Java module, open the package of your tasks to `io.fginc.legio.workflow`, unless the record
is public in an exported package.

## Step keys

`close.steps()` gives the inputs and the steps, each one after those that it reads, with its key. The key is the
SHA-256 of everything the result depends on: the frozen code, the parameters, the range, the tolerance and the
credits, the destination and the target, the content of the inputs and the keys of the steps read. The same
definition gives the same keys in all JVMs.

- Changing an input or a parameter changes the key of the step concerned and of those that depend on it, not of the
  others.
- Changing a JAR changes the key of all the steps.
- The identifier of the workflow and the order of declaration do not count. Renaming a step changes the key of those
  that read it.
