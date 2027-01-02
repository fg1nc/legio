[Legio guides](../README.md) / Operations · [Français](compute-history.fr.md)

<!-- Keep in sync with compute-history.fr.md. -->

# Find a computation and its result

1. In **Calculs** (Computations), on the **Exécutions** (Runs) tab, open an identifier or paste the `Handle.id()` of the action, then click **Ouvrir** (Open). Keep the identifier or the fragment `#datasets/<id>` to find this computation again from a new session. Never share a launch link that contains a token.
2. Look at the retained attempts. After a cache loss, the stage can fail and the engine start again with a new identifier. The new attempts stay attached to the initial identifier. Older versions do not keep this link. A task retry within a stage is counted separately.
3. Check the events observed by the web service during the computation. **Actualiser** (Refresh) reloads the events. A coincidence in time is not enough to infer a cause. This local history is bounded and can be empty after a restart of the service or if the clocks diverge.
4. Click **Consulter le résultat** (View the result) to check the final state of the action. A local reduction or the commit of a write can still fail after the stages have succeeded. Repeat the lookup to get the current state.

## Access and retention

The stages can be viewed for about ten minutes after the end of the job. The actions that are [explicitly published](compute.md) have an independent retention time, from 1 ms to 1 h after their end. The search works even when the stage history is empty.

| Display | Meaning |
| --- | --- |
| Résultat expiré (Result expired) | The read deadline has passed. The data is no longer returned. |
| Résultat non conservé ou identifiant inconnu (Result not retained or unknown identifier) | The action was not published, its record has already been deleted or the identifier matches no publication. |
| Ce membre ne peut pas lire le résultat (This member cannot read the result) | Only the issuing member or an explicitly authorized reader or controller can read the publication. The lite console has its own UUID. |
| Action réussie sans valeur (Action succeeded with no value) | The action can return a named output or produce no value. |

On the server, the lookup requires the operator rights and the member’s rights on the publication. `GET /api/datasets/jobs` loads no result. `GET /api/datasets/result?id=<initial-id>` gives a text preview of at most 4,096 characters, followed by `…` when it is truncated. Some types allow only a description. Use `Datasets.on(legio).outcome(id)` with the application classes to read the full value.

## Follow the tasks and measure their resources

Open **Calculs**, **Tâches** (Tasks) tab, on the server or on the console.
Click the name of a computation to isolate its executions. A broadcast to two members, for example, shows
two tasks attached to the same computation. The filter stays active during the updates. For a Dataset,
**Voir les étapes** (View the stages) also finds its graph and the attempts of the action.

- **Exécuteur** (Executor) tells who did the work. **De** (From) names the member that sent it. A lite console can submit a task.
- **Tentative** (Attempt) gives the placement number for a call, the round of an aggregation, the attempt identifier of a Dataset stage or the reservation number of a named job. The refusals before the start produce no row.
- **Durée** (Duration) covers the local execution, without the wait in the queue and the delivery. The local success can come before a failure of the overall computation, for example during the reduction. The start time depends on the member’s clock.
- **Résultat** (Result) gives the serialized size in bytes. A failure gives the class of the exception. The report loads neither a value nor an application error message. The names of the registered jobs stay visible. Avoid secrets in these names.

### Turn on profiling on the data members

By default, Legio uses virtual threads. The JVM does not provide their individual CPU and allocation counters.
For a measurement session, add the JVM option `-Dlegio.compute.profile=true` at the start of each executor concerned.
Example on macOS or Linux if the local server needs no other launch option:

```bash
JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-} -Dlegio.compute.profile=true" legio-server
```

The tasks subject to the concurrency limit then each use a dedicated platform thread.
The `taskConcurrency` limit still applies. This mode adds the cost of creating the threads and of their native stacks.
Long-running services stay on virtual threads. Restart without this option to return to the default behavior.

**CPU** is the processor time of the task’s thread. **Tas alloué** (Allocated heap) adds up the bytes allocated by this thread,
including the objects already freed. Resident memory, off-heap allocations and the work of other threads or processes
are excluded. The counters depend on the JVM. A dash marks an unavailable measurement, distinct from a measured zero.
The totals cover the filtered tasks of the current sample and state the measured fraction if it is partial.

### Scope of the sample

`GET /api/observatory/compute?offset=0` queries up to 16 data members from the requested position.
Use **Membres suivants** (Next members) to move forward. The members that do not answer are flagged. Each member answers with at most
64 executions, the running ones first, then the most recently finished, over the last ten minutes at most.
The local journal disappears at restart. A member that left the cluster no longer provides a sample.
The API is reserved for the operator on the server side, with the web interface enabled, and for the authenticated session on the console side.
A sample of the tasks grants no additional right on the published results.
