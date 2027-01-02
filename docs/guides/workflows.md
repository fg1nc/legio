[Legio guides](../README.md) / Workflows · [Français](workflows.fr.md)

<!-- Keep in sync with workflows.fr.md. -->

# Chain a computation, a total and an export

A workflow links several computations. The cluster runs them to the end, even if all its members stop. Each finished step keeps its result on disk and never runs again.

The example follows an imaginary parcel carrier. It simulates the late parcels of its 600 rounds, adds them up per depot, then writes the report to a table.

| Step | Reads | Gives |
| --- | --- | --- |
| `late`, a batch | The frozen rounds | The late parcels of each round |
| `by-depot`, a Dataset | The rounds and `late` | One total per depot |
| `report`, an export | `by-depot` | The rows of the table |

To read, filter and add up files without writing Java, see [Describe a workflow in a file](workflow-files.md).

## 1. Run the demo

At the repository root:

```bash
./gradlew demo -Pdemo=workflow
```

In about a minute, three members start, stop in the middle of the simulation, then finish when they come back. The demo prints in French. Check three things in the output:

- the number of rounds simulated twice (`simulées deux fois`) is smaller than the number printed at the stop;
- the report has one line per depot;
- after the workflow is forgotten and run a second time, the table still has the same number of rows.

The code is in [`ParcelWorkflow`](../../legio-examples/src/main/java/io/fginc/legio/examples/workflow/ParcelWorkflow.java) and [`ParcelDatabase`](../../legio-examples/src/main/java/io/fginc/legio/examples/workflow/ParcelDatabase.java).

## 2. Write the steps

A step is a named record. Its `Output` components say what it reads. There is no other declaration of dependencies.

| Step | Interface | Result |
| --- | --- | --- |
| One computation per index | `BatchTask<T>` | One value per index |
| Processing a whole set | `DatasetTask<K, V>` | One entry per key |
| Rows to write outside the cluster | `ExportTask` | None, nothing reads it |

```java
record ByDepot(Output<Long, Route> routes, Output<Long, Integer> late) implements DatasetTask<String, Total> {
    public KeyedDataset<String, Total> plan(DatasetInputs in) {
        return in.dataset(routes)
                .join(in.dataset(late))
                .values()
                .toKeyed(
                        pair -> pair.left().depot(),
                        pair -> new Total(1, pair.left().parcels(), pair.right()))
                .reduceByKey(Total::plus);
    }
}
```

**Always return the same result for the same inputs.** An interrupted step is replayed. For a random draw, derive the seed from the index with `new SimulationSeed(seed).forIndex(index)`.

## 3. Link the steps

The JAR of the steps and the input data are first frozen on disk. You can then change the source map or redeploy the application: the workflow sees none of it.

```java
var batches = DurableBatches.on(node, "parcel-objects");
var code = batches.freezeCode(Path.of("parcels.jar"));

var builder = Workflow.named("late-parcels-2026-12-24", code);
var routes = builder.input("routes", batches.freeze("routes/2026-12-24", "routes"), Long.class, Route.class);
var late = builder.batch("late", 0, 600, new Simulate(42, routes), credits);
var totals = builder.dataset("by-depot", new ByDepot(routes, late));
builder.export("report", new Report(totals), "parcels", "late_parcels");
Workflow workflow = builder.build();
```

`parcels` is the name of an `ExportDestination`, a class of your application present on every member. The address and the password of the database stay in that class, never in the workflow. See [Export a result](../../legio-workflow/README.md#export-a-result).

## 4. Submit and follow

```java
var workflows = Workflows.on(node, "parcel-objects");
workflows.submit(workflow);
workflows.status("late-parcels-2026-12-24").steps()
        .forEach(step -> log.info("{} {} {}", step.name(), step.state(), step.error()));
```

Sending the same request twice starts nothing more. Other code, another input or another step under the same identifier is refused.

| What happens | What the cluster does | What you do |
| --- | --- | --- |
| One member stops | Another one continues the workflow | Nothing |
| All the members stop | When they come back, it resumes the unfinished steps | Restart the members with their directories |
| The database no longer answers | The export retries without a time limit, `error` says why | Repair the database, or cancel |
| A step fails | The steps that do not read it finish, then the workflow becomes `FAILED` | Fix it, then submit under another identifier |
| You cancel, even during an export | The computations stop. The export in progress is written in full or not at all | Look at the table before starting again |

For the configuration of the members, see [Run a workflow](../../legio-workflow/README.md#run-a-workflow).

### See the run

Open [the web page](../reference/observability.md#web-console), then **Workflows** in the left menu. Click a workflow.

![The graph, the timeline and the waits of a workflow of nine steps](../images/workflow.png)

- **The graph** shows the steps and their links. Click a step to read its attempts, its waits and what it consumed.
- **The timeline** shows which member drove the workflow, the waits and the failures. A full stop shows there too.
- **Ce qui a pris du temps** (What took time) names the steps and the waits that set the duration.
- **Rejouer à l’écran** (Replay on screen) goes through the recorded facts at the speed you choose. Nothing is computed or exported again.

To find out why a workflow took longer than the day before, tick both in the list, then **Comparer** (Compare).

A workflow [described in a file](workflow-files.md#see-the-file-in-the-web-page) also has a **Fichier** (File) tab.

In Java, `workflows.history(id)` returns the same facts. See
[Understand a run](../../legio-workflow/README.md#understand-a-run).

## 5. Forget a finished workflow

Everything stays on disk until you ask. Copy the results to keep, then:

```java
workflows.forget("late-parcels-2026-12-24");
batches.clean(Duration.ofDays(7));
```

`forget` refuses a running workflow. If a stop cuts it, call it again. `clean` then removes the code and the inputs that nothing uses any more.

You can use the same identifier again. Every step is then computed again. The database, however, remembers:

- the same export adds no row;
- an export whose code, inputs or parameters changed adds its rows to the former ones.

To write the same export twice, choose another identifier.

## 6. Start again from a backup

The backup of the maps keeps the finished steps and the progress of the batches. It does not keep the state of the workflow: after the restore, `status` returns `null`. You must submit again.

1. Stop the former cluster.
2. Start empty members with the same configuration.
3. Restore from a single member with `node.restoreMaps(...)`.
4. Submit the same workflows, with the same identifiers.

The steps present in the backup are reused, the others are computed. An export made after the backup is not written twice.

This guarantee stops in two cases. If your tasks do not always return the same result, the maps computed again may differ from the rows already exported. If the database is restored to a date before the export and its step was finished, nothing does it again: forget the workflow, then submit it.

Practise on test machines. See [Start again from a backup](../../legio-workflow/README.md#start-again-from-a-backup) and [Persistence and restore](persistence.md).
