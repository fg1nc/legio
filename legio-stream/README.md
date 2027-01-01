<!-- Keep in sync with README.fr.md. -->

# legio-stream

[Français](README.fr.md)

Import `io.fginc.legio.stream.api.*` to use the local facade. See the [dependencies by role](../docs/reference/member-capabilities.md#facades-and-contracts).

Add `io.fginc.legio:legio-stream`, at the version of the core, to each member that
coordinates or runs a stream. The call `service(Streams.SERVICE)` announces
`stream@1`. The engine uses the codecs of `legio-compute` and the mandates of
`legio-coordination`. It can work without enabling Compute or installing
Dataset. The code of the operators and the connectors used must be
available on each participant.

On a member that submits streams remotely, install
[`legio-stream-client`](../legio-stream-client/README.md) and call
`StreamClient.connect(node)`. This view exposes the building of the stream and
its tracking. The engine module brings this client as a transitive dependency.

## Start a stream

On a member that has the module, this job copies the urgent orders from one
topic to the other as long as the cluster stays active.

```java
var config = LegioConfig.builder()
        .service(Streams.SERVICE)
        .option(StreamOptions.CHECKPOINT_INTERVAL, java.time.Duration.ofSeconds(2))
        .build();
var node = LegioNode.start(config);
var job = Streams.on(node)
        .from(TopicStreamSource.<String>of("orders", 4096), WatermarkStrategy.none())
        .filter(order -> order.startsWith("urgent"))
        .to(TopicStreamSink.<String>of("priority", 4096))
        .start("priority-orders");
```

Use `job.cancel()` to stop the stream and `node.close()` to stop
the member. Loading the JAR alone leaves the service disabled.
`Streams.on(node)` throws a `LegioException` if the member does not participate.

## Place the operators

Each source and each destination, including the one for late events,
can declare the versions of the services it needs through `requirements()`.
`legio:/` paths ask for `files@1`. Local paths ask for no additional service.
For sources and destinations that are Legio topics, install
[`legio-collections`](../legio-collections/README.md) on all members. The presence
of the JAR is enough, without a call to `service(...)`.

Each subtask receives the complete Java plan. All the members that run
a subtask or take over the coordination must therefore have both `stream@1`
and all the capabilities of the plan. For example, to read Kafka and write to
`legio:/`, one member must announce `stream@1`, `stream.kafka@1` and
`files@1`. If no member is suitable at the start, `start` throws a
`LegioException` before it lists the partitions of the source or records
the job. If the last compatible executor leaves the cluster, the redeployment
waits for a compatible member to come back.

## Resume a stream with mandates

A and B own the partitions and add [`legio-raft`](../legio-raft/README.md)
to the core. On C and D, Streaming brings this module at runtime.
C and D run the stream without owning a partition. For four members of the
same cluster, apply the following settings to each builder. The list
of fixed voters must be identical everywhere.

```java
var builder = LegioConfig.builder().nodeId(id).cpVoters("A", "B", "D");
if (id.equals("C") || id.equals("D")) {
    builder.liteMember(true)
            .service(Streams.SERVICE)
            .option(StreamOptions.CHECKPOINT_INTERVAL, java.time.Duration.ofSeconds(2));
}
```

Wait until `node.serviceDirectory().targets(Streams.SERVICE)` shows two
participants before you submit the job on C. Each deployment records
the generation of the job, the members assigned to the subtasks and the generation
of the process of each one. Only the assigned subtasks inject the
barriers and acknowledge them. A and B replicate the bytes of the plan, of the
read positions and of the snapshots.

If C disappears during a checkpoint, D acquires a new mandate. The CP
registry arbitrates, in a single entry, the change of owner and the validation
of the checkpoint. D abandons the incomplete checkpoint and restarts from the last
validated checkpoint. An old acknowledgment can no longer authorize the publication
of the outputs prepared on C. Without a majority of the voters, the validation waits
for the quorum to come back.

Without fixed voters, the coordination relies on the conditional operations
of the reserved maps. Without a checkpoint interval, the readers restart from
their initial position. The exactly-once processing guarantee also depends
on the connectors. The source must be able to read the data again from its
recorded position, and the destination must defer the publication until the
commit and accept that the commit is replayed. The registry cannot undo an external
write that is already visible.

## Check the recovery

The unit test inserts an acquisition of the mandate between the last acknowledgment
and the publication. The simulation cuts C off after a transaction is prepared,
brings it back and checks each published element and each counter by key.

```shell
./gradlew :legio-stream:test
./gradlew :legio-core:simTest --tests '*SimulatedStreamExactlyOnceTest.storageOnly*'
```

## Resume a stream from a savepoint

A checkpoint lets the engine restart the same job after a failure.
A savepoint is an independent copy of the last complete
checkpoint. You choose how long to keep it, and you can start a new job
with another parallelism. Enable checkpoints from the submission, and export
from a member that runs the stream service.

```java
var plan = Streams.on(node)
        .from(TopicStreamSource.<String>of("orders", 4096), WatermarkStrategy.none())
        .to(TopicStreamSink.<String>of("received", 4096));
var job = plan.start("orders-v1", 1);
var wait = java.time.Duration.ofSeconds(60);
if (!job.awaitCheckpoint(1, wait)) throw new IllegalStateException("No checkpoint");
var point = job.savepoint("orders-v1");
var file = java.nio.file.Path.of("orders.lsp");
java.nio.file.Files.write(file, point.toBytes(), java.nio.file.StandardOpenOption.CREATE_NEW);
var verified = StreamSavepoint.fromBytes(java.nio.file.Files.readAllBytes(file));
job.cancel();
if (job.awaitTermination(wait) != StreamJob.Status.CANCELLED) {
    throw new IllegalStateException("Cancellation of old job not confirmed");
}
var resumed = plan.startFrom("orders-replay", 3, "orders-v1", verified);
```

You can choose any name for the new job. The schema identifier covers the versions of your
functions, types and codecs. Use the same serialized plan and compatible codecs.
A different fingerprint, another schema, a truncated file, a missing source
partition or an incompatible destination makes the resume fail. If the cleanup deletes a chunk during the copy, the engine
starts the whole export again from a more recent complete checkpoint, within the operation
timeout. Without a new checkpoint, or after this timeout, the export fails. All the chunks read
belong to a single complete generation. The checksum detects
accidental corruption. Keep these files for trusted operators. They
can contain business values and information about the prepared transactions.

- The positions, the end of each partition and the timestamps follow the identifiers
  of the source. The parallelism of the source is limited to the number of partitions. A topic
  has only one. On the resumed job, an expired topic position stops the read.
- The operators after `keyBy` can go from 1 to 3 subtasks in this example if
  you add some to the initial plan. The keys, values, timers and open session
  windows are redistributed with the same partitioning function as the events.
  During the resizing, the engine keeps the minimum of the time bounds so as not
  to close the slowest windows too early.
- Keep enough capacity for the entries received during the stop. A custom
  source must be able to reopen its positions. The [rejected events](../docs/guides/rejected-events.md)
  are replayed by date and position, with a check of the lag and of the retention.
- The export leaves the original job active. Wait for its clean stop and the end of the
  writes before you resume. The outputs after the checkpoint can be
  repeated. Deduplicate them by business identifier. The new job uses its own
  numbering and takes over no transaction from the old one. Topics and the
  dead letter queue accept this replay. Transactional destinations, including files,
  stay excluded by default. Their two-phase commit protocol still
  applies to the automatic restarts of the same job.
- The savepoint is carried with the plan of the new job. Their combined size
  must fit in the transport and storage limits of the plan. At startup, each
  new subtask goes through the old chunks of its operator. The following
  checkpoints then take over.
