<!-- Keep in sync with README.fr.md. -->

# Submit a Dataset from a member without an engine

[Français](README.fr.md)

Add `io.fginc.legio:legio-dataset-client` at the version of the cluster. In JPMS, declare
`requires io.fginc.legio.dataset.client;`. This client brings the core and its API.
You use it from a member of the cluster, including a lite member.

On at least one other member, install [`legio-dataset`](../legio-dataset/README.md)
and enable `service(Datasets.SERVICE)`. Wait for its announcement with
`node.serviceDirectory().targets(Datasets.SERVICE)`. The client can be created
before this announcement. It looks for a target at each call.

```java
import io.fginc.legio.dataset.client.DatasetClient;

var datasets = DatasetClient.connect(node);
long entries = datasets.fromMap("prices").count();
var job = datasets.range(0, 100, 4).countTracked();
long count = job.result().join();  // 100
var progress = datasets.job(job.id()).orElseThrow();
```

The first count reads a map without keeping a plan. The form
`new DatasetClient(node.serviceDirectory()).count("prices")` always returns a
future. The second count creates a job whose stages and
[diagnostics](../legio-dataset/README.md) you can consult. The member that receives the submission
is recorded as the submitter in the engine. The caller keeps the handle.
The call `Datasets.on(node)` stays reserved for the local engine.

## Division of the work

- The application builds the plan, enumerates the sources, prepares the destinations
  and finishes the writes. The functions that visit the result stay local.
  The plan captures the configuration of the destination before `prepare`.
- The remote coordinator checks the [contracts of each stage](../docs/reference/member-capabilities.md#capabilities-provided-by-connectors)
  and assigns the work. Install the connectors and application classes
  needed on the executors concerned.
- For SQL, use `LegioSql.on(datasets)` with `legio-sql`. For Parquet on
  `legio:`, also enable `legio-files` on the requester that reads the
  metadata and on the readers. See [the six-JVM trial](../scripts/qualification/first-cluster/README.md#sql-submission-with-six-jvms).

## Timeouts and recovery

The plan and the response must each fit in one message of the service. Even
for a local visit that stops early, the result travels in one response.
Prefer an aggregation or a distributed write for a large volume.
The `callTimeout` applies to each call, including the wait for the result.
If the response is lost, effects already produced can remain. The client does not
automatically submit an ordinary action again. Canceling the local future does not
guarantee that the remote work stops.

With [fixed voters](../legio-dataset/README.md#resume-a-job-after-the-loss-of-c),
`countRecoverable("inventory")` and `collectRecoverable("inventory")` wait for
the acceptance by the majority before they return a handle. Observing the result
is a second call. After an interruption, use the same key and the same plan again
to find the decision. A key already bound to another plan is refused.

## Check your own destination

A destination that returns `true` in `DataSink.repeatable()` accepts `dataset.write(id, sink)`, and so accepts being
[run again after a stop](../docs/reference/datasets.md#run-an-export-again-after-a-stop). The test fixtures of this module
check this contract without a cluster:

```kotlin
dependencies {
    testImplementation(testFixtures("io.fginc.legio:legio-dataset-client:$legioVersion"))
}
```

Extend `io.fginc.legio.dataset.testing.DataSinkContract`. It stops the export after each of its effects, then a second time
during the recovery, loses each response, sends late attempts, changes the number of partitions and starts two
runs at once. `InterruptedFiles` cuts the operations of a destination that writes files.
For another technology, call `Interruptions` around its operations, as `JdbcSinkContractTest` does
with a JDBC connection.
