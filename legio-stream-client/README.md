<!-- Keep in sync with README.fr.md. -->

# Submit a stream from a member without an engine

[Français](README.fr.md)

Add `io.fginc.legio:legio-stream-client` at the version of the cluster. In JPMS, declare
`requires io.fginc.legio.stream.client;`. The application joins the cluster as
a data member or a lite member. The client brings only the core and its API.

See the guides to [version events and replay rejects](../docs/guides/rejected-events.md)
and to [resume a stream from a savepoint](../legio-stream/README.md#resume-a-stream-from-a-savepoint).

Install [`legio-stream`](../legio-stream/README.md) and enable
`service(Streams.SERVICE)` on the members that coordinate and run the streams.
For the topics of the example, add [`legio-collections`](../legio-collections/README.md)
at runtime on all members, requester included.
Before the first submission, wait until a compatible member appears in
`node.serviceDirectory().targets(Streams.SERVICE)`.

```java
import io.fginc.legio.stream.api.*;
import io.fginc.legio.stream.client.StreamClient;

var streams = StreamClient.connect(node);
var job = streams.from(TopicStreamSource.<String>of("orders", 4096), WatermarkStrategy.none())
        .to(TopicStreamSink.of("received", 4096))
        .start("forward-orders");
var status = job.status();
job.cancel();
```

The requester serializes the plan and chooses a coordinator that has the
contracts of all the sources and destinations, including the late outputs.
The coordinator checks these requirements, then lists the partitions of the source.
So you can submit a read `FileStreamSource.of("legio:/docs/in")`
without installing Files on the requester. The executors must have
Files. For Kafka, add [the connector](../legio-stream-kafka/README.md)
to the requester and to the participants.

`start` waits until the job is recorded. The checkpoint settings are those
of the coordinator that records it. The requester takes part in no barrier
and can leave the cluster. From another member, find the job with
`StreamClient.connect(node).job(id)` to track it or cancel it.

Without fixed CP voters, the cluster keeps the state of a finished stream for
about five minutes. After that state is forgotten, `streams.job(id)` returns `null`.
On an already obtained `StreamJob`, `status()` and `awaitTermination(...)` return
`UNKNOWN` and `error()` returns `null`. Only a recorded cancellation gives
`CANCELLED`.

The tracking calls look for an available Streaming member at each read.
The plan and the responses must fit in the budget of one message. Each call
is bounded by `callTimeout`. After a response lost at startup, check
`streams.jobs()` before you try again. The first stream may have started.

## Follow the changes of a map

`MapChangeSource` publishes an initial image, then the changes of a map. Install
`legio-stream-client` and `legio-collections` on all members. A single capture per map
feeds one bounded reliable topic per partition. Keep this capture open on a trusted
member, including when the consumers disconnect. The readers can
be other members. The JDBC service does not need to know the subscribers.

```java
var orders = new MapChangeSource<Long, String>("orders", 4096);
try (var capture = orders.capture(node)) {
    capture.ready().toCompletableFuture().get(30, java.util.concurrent.TimeUnit.SECONDS);
    node.<Long, String>memberMap("orders").put(42L, "shipped");
    int p = node.<Long, String>memberMap("orders").partitionOf(42L);
    // Call this periodically for each partition. A read can return zero elements.
    orders.consume(node, "warehouse", p, 100, change -> System.out.println(change));
}
```

For a JDBC table with a BIGINT key, use `MapChangeSource<Long, Row>` and the name of the
managed map. INSERT and UPDATE give `UPSERT` changes with the current row. DELETE gives the key.
A removal, an expiration or an eviction produces a `DELETE`. The capture is used to
maintain a view by key. It does not distinguish the cause of the removal or the SQL commands.

- `BEGIN` opens the first image of the partition. Apply the `UPSERT` and `DELETE` changes
  in order and idempotently. During loading, the same key can be
  announced several times. `READY` marks a complete image. The `follow` method orders
  the entries and the concurrent changes in the same queue of the primary.
- `RESET` signals a possible discontinuity, including during a migration, a loss
  of events, a clear or a new capture. Rebuild this partition from
  zero until the next `READY`. The other partitions keep their position.
- Give a single active consumer to each pair of name and partition. The replicated
  acknowledgment comes after the batch is processed. An exception or a lost response can
  lead to a replay. The cursors follow the migrations. They survive the loss of a
  member when a copy is available. A full stop without persistence loses the history.
- To use the stream engine, pass the source to `Streams.on(node).from(orders,
  WatermarkStrategy.none())` after `ready()`. The checkpoints keep their own
  positions per partition. The positions of the named subscriptions are independent.
- `progress(node, "warehouse", p)` gives the position and the bounds. The lag in
  records is `end() - next()` as long as `available()` is true. An expired
  read fails explicitly. Allow for the size of the image, the markers and the
  writes during the unavailability in the capacity. Each topic must fit in one
  map entry. To rebuild after an expiration, close and restart the capture.
  As soon as a new image is published, the subscriber and the stream resume there with its `RESET`.
- If all the copies of a log are lost, each reader receives the `RESET` of the next
  image, whatever the length of the new log. This applies to a named subscriber, a running
  job and a position restored from a savepoint. A capture that stayed open notices
  the loss at its first write to this log and publishes all the partitions again. Between
  the loss and this image, the read fails with `CDC log discontinuity`: try again.
  A job stops after several failures in a row: start it again from a savepoint.
- In manual mode, monitor `capture.completion()`. A decoding or
  publication error stops the capture. After the loss of the member, wait for it to leave the
  cluster view, then restart the capture. An interruption can lose intermediate states. The
  uniqueness check assumes a connected cluster. The publication is asynchronous and separate
  from the validation of the write to the map.

### Read several partitions with the same subscriber

If a single reader processes all the partitions, keep a local reader between the calls.

```java
var orders = new MapChangeSource<Long, String>("orders", 4096);
var reader = orders.subscriber(node, "warehouse");
// Once the capture is loaded, repeat this call on a single thread.
long processed = reader.poll(128, change -> System.out.println(change));
```

The limit of 128 applies to **each partition**. The reader groups the reads of the positions
and of the images by member. It reuses the accesses to the logs and reads the replicated cursors
again at each round. The events and the positions are not cached between two rounds.
Each partition is acknowledged after the last successful callback of its batch. If a callback fails,
the batch of this partition can be replayed. The partitions already acknowledged keep their progress.

The name and the cursors are shared with `consume`. Stop the previous reader before you resume
on another member. You only need to create the reader again with the same name. To spread the partitions
between several consumers, use `consume` with their respective numbers.

### Resume the capture on another member

To enable the takeover, call `autoCapture` on each candidate data member,
once `node.isReady()` is true. Use the same map name, the same types
and the same capacity everywhere. Keep each registration until the member stops.

```java
var orders = new MapChangeSource<Long, String>("orders", 4096);
MapChangeSource.Candidate candidate = orders.autoCapture(node);
candidate.completion().whenComplete((ignored, error) -> {
    if (error != null) System.getLogger("cdc").log(System.Logger.Level.ERROR, "Capture stopped", error);
});
```

- A single candidate follows the map. The others check the majority and the recorded
  owner about every 250 ms. An atomic acquisition decides between the
  candidates. A suspicion alone does not allow a living owner to be replaced.
  A voluntary close frees the place. A manual capture that is already open keeps
  the priority until it is closed or the member is lost.
- To tolerate the sudden loss of a member, plan for at least three data
  members and one backup copy. Register each member as a candidate so
  that it takes part in tracking the majority. Before you test a failure, check
  that `MemberContext.of(node).side().settled()` is true on each member.
  If the majority is lost, the automatic capture is suspended. It resumes
  with a new image when the majority and the ownership are verified.
- `active()` includes the loading phase. `ready()` indicates the first complete
  image produced by this candidate. A replacement that is waiting may therefore never
  complete this future. After a takeover, resume with the same subscriber name on an
  available member. Each existing log announces `RESET`, then the image of the current
  keys, then `READY`. An interruption can group several writes into
  a single final state. The retention still applies to the cursors.
- An error in the access to the cluster interrupts the publication. The candidate tries again after
  250 ms, then waits twice as long at each failure, up to one minute. Each
  attempt writes a complete image to the bounded logs. A persistent refusal, for example
  an absent module, requires a correction of the configuration. An unreadable entry stops the candidate with an error.
  When the service stops, call `candidate.close()` before you close the member.
  Wait for `candidate.completion()` to confirm that the capture is released.
- The recovery time depends on the failure detection, on the availability of the
  partitions and on the loading time. The majority check and the verification
  of the owner before publication are not a consensus lock.
  Between a network partition and its detection, publications can still
  succeed. To stop the capture, close all the registrations.
