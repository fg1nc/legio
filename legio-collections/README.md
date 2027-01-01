<!-- Keep in sync with README.fr.md. -->

# legio-collections

[Français](README.fr.md)

To use the distributed collections, add this module to **all members**
of a new cluster, lite members included. Use the same version as
the core. The server and the console include it. The member discovers the providers
on the classpath or the Java module path, without a startup option.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    runtimeOnly("io.fginc.legio:legio-collections:$legioVersion")
}
```

```java
try (var node = LegioNode.start()) {
    var queue = node.<String>memberQueue("work", 32);
    if (queue.offer("order-1")) {
        System.out.println(queue.poll());
    }
}
```

For code that also runs on an HTTP client, prefer `queue`, `crdtSet`, `topic` and `counter`, with a codec
if the elements are not text. The page
[Collections and services](../docs/reference/services.md) compares the two kinds of access.

The console calls `CollectionCounts.from(info)` on the view of the cluster to count the queues and
topics that have already received a write. Cursors do not count as
topics. To use these counts directly in Java, declare the module with
`implementation` and import `io.fginc.legio.collections.api.CollectionCounts`.

## Choose a structure

| Access on the member | Guarantee and limit |
|---|---|
| `memberReplicatedMap` | Local read. Concurrent writes converge by their date, then by the identity of the process. |
| `counter` | Sum of the signed contributions of each process. Two members can read different values before they synchronize. |
| `memberSet` | A removal deletes only the additions already observed. A concurrent addition survives. |
| `memberQueue` | FIFO queue. A full queue refuses `offer`. If the answer to `poll` is lost, the client reports an unknown outcome and does not repeat the removal. |
| `DurableQueue.on` | Small FIFO queue with reservation and explicit acknowledgment. An expired reservation can be taken over. |
| `multiMap` | Distinct values under a key, in the order they were added. A full key refuses `add`. See [its rules and its cost](../docs/reference/multimap.md). |
| `memberTopic` | Bounded log. Each subscriber name shares a cursor. After an overwrite, `resumeAtOldest()` accepts the loss and resumes at the oldest message. `addMessageListener` advances the cursor after each callback and announces the loss. |
| `ringBuffer` | Bounded log read by sequence. Each reader keeps its own position. An overwritten or lost position throws `SequenceGoneException`. See [its rules and its cost](../docs/reference/ring-buffer.md). |
| `list` | Ordered list with duplicates, read and changed by index. A full list refuses `add`. An iteration by pages throws `ConcurrentModificationException` if elements have moved. See [its rules and its cost](../docs/reference/list.md). |

`counter(name).session()` guarantees that you read your own changes and never go back. With `read` and `add`,
this guarantee follows a user from one member to another. See
[Counters and sessions](../docs/reference/services.md#counters-and-sessions).

A small map with a local copy, a counter or a set starts the periodic
exchanges on first use or when it receives changes.
A network partition can delay convergence. A change can disappear
if its author crashes before passing it on.

### Lifetime of a replicated entry

```java
ReplicatedMap<String, String> sessions = node.memberReplicatedMap("sessions");
sessions.put("s-1", "alice", Duration.ofMinutes(30));  // Duration.ZERO: never
sessions.put("s-1", "alice");                          // removes the deadline
```

The deadline is the date of the write plus the duration. It travels with the entry and each member
compares it with its own clock. Keep the clocks synchronized well within the smallest TTL. A negative
duration is refused, and a duration below one millisecond counts as one millisecond.
Every second, the purge looks only at the entries that are due. Without any lifetime, it does not start.
The conflict rules, the memory and the limits are in the
[reference](../docs/reference/maps.md#time-to-live-in-a-replicated-map).

## Listen to changes

```java
sessions.addEntryListener(e -> afficher(e.type(), e.key()), true);                      // this copy of the map
node.<String>addSetListener("tags", e -> afficher(e.type(), e.value()), true);         // this copy of the set
node.<String>addQueueListener("work", e -> afficher(e.type(), e.value()), true);       // the queue, without removing anything
```

Each method returns a registration to close. A replicated map and a set announce what the copy of the
member shows. A merge that changes nothing visible announces nothing. The changes of a queue come from its primary. A slow
listener loses events and learns it through `onLost`. See the guarantees for
[a replicated map](../docs/reference/maps.md#listen-to-a-replicated-map) and for
[a queue or a set](../docs/reference/services.md#listen-to-a-queue-or-a-set).

## Queues and topics

```java
ReliableTopic<String> actu = node.memberTopic("news", 128);
Registration ecoute = actu.addMessageListener("reader", message -> afficher(message.value()));
actu.publishAsync("hello").thenAccept(sequence -> afficher("published at " + sequence));
ecoute.close();
```

The callback runs outside the threads of the cluster. With a name, a stop during a callback makes that message come back
to the next listener. With a sequence number, the position stays in the process. Errors, saturation and
resuming after an overwrite are described in
[Listen to a topic](../docs/reference/services.md#listen-to-a-topic).

Queues and topics use the backup copies of the partitions. The client
sends only the operation and the elements concerned. The primary
still replicates the whole value to its backups at each change, only once per batch:
prefer `addAll`, `drainTo` and `publishAll` when several elements are ready. See
[batches, their cost and what a lost answer takes with it](../docs/reference/services.md#batches-on-a-queue-or-a-topic).
Choose the same capacity on all members. In maintenance, new
application writes are refused. Passive mode blocks all writes.

The [simulations](../legio-core/src/test/java/io/fginc/legio/sim/CollectionsSimulationTest.java)
check the loss of an answer after a removal and measure the traffic between a
lite member and the primaries. The [batch tests](../legio-core/src/test/java/io/fginc/legio/sim/QueueBatchSimulationTest.java)
count requests and copied bytes, and cover a lost answer, a failure of the primary and concurrent readers. The [convergence tests](../legio-core/src/test/java/io/fginc/legio/sim/ReplicasSimulationTest.java)
cover message losses, network partitions and restarts. The [session tests](../legio-core/src/test/java/io/fginc/legio/sim/CounterSessionSimulationTest.java)
move a counter session between members that are cut off from each other. The [expiration tests](../legio-core/src/test/java/io/fginc/legio/sim/ReplicatedMapExpirySimulationTest.java)
cover local reads, the arrival of a member, the return of an isolated member and a concurrent rewrite. The [listener tests](../legio-core/src/test/java/io/fginc/legio/sim/SimulatedCollectionListenerTest.java)
cover concurrent writes, network partitions, expirations, a slow listener and a failure of the primary of a queue.

## Work queue with acknowledgment

On a Java member, declare `legio-collections` with `implementation` and import
`io.fginc.legio.collections.api.DurableQueue`. Each producer and consumer opens
the same queue with the same type and the same capacity. The first addition sets this capacity.

```java
var file = DurableQueue.<String>on(node, "invoices", 32);
var id = file.offer("order-1"); // null if full

var livraison = file.reserve(Duration.ofSeconds(30));
if (livraison != null) {
    traiterUneFois(livraison.id(), livraison.value());
    if (!file.acknowledge(livraison.receipt())) {
        signalerReservationPerdue(livraison.id());
    }
}
```

The message at the head counts toward the capacity and blocks those behind it. As long as it is reserved,
`reserve` returns `null`, as for an empty queue. After a failure of the consumer,
another one can take over the same message as soon as the reservation is due. To try again right away,
call `release(receipt)`. The release or a new reservation invalidates the previous
token. The deadline alone allows the takeover and leaves the token valid until then.

Keep the clocks synchronized and plan for a delay longer than the processing time.
A stop after the business effect and before the acknowledgment can lead to a second processing.
Deduplicate on `livraison.id()`, which is stable across attempts. A lost answer to
`offer` leaves the addition uncertain. To repeat it, also plan for a unique business key.

Each operation reads the whole queue. Each change replaces a map entry
by comparison on the primary with `Consistency.ALL`. Keep this for small
queues that fit in one map value. You need a connected cluster and all
the configured copies available, so two data members with one backup copy.
To go on after a failure with one backup copy, start at least three members.
A network partition can leave a write partially applied.

To find the messages and the reservations again after a full shutdown, install
`legio-persistence` on each data member. Keep its identity and its data
directory, then add the following two settings to its `LegioConfig.Builder`.
The `*` pattern ignores this reserved map.

```java
builder.persistentMaps(DurableQueue.STORAGE)
       .persistenceSync(LegioConfig.PersistenceSync.ALWAYS);
```

The [recovery test](src/test/java/io/fginc/legio/collections/DurableQueueTest.java)
checks concurrency, the restart from disk and the sudden loss of the owner
JVM after a reservation. It also checks the convergence of a
[filtered view](../legio-query-cache/README.md) during the failover.

```sh
./gradlew :legio-collections:test --tests '*DurableQueueTest'
```

## Topic without history

To broadcast transient notifications, enable `LiveTopic.SERVICE` on each participating Java
member. Declare `legio-collections` with `implementation` to access its API.

```java
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.collections.api.LiveTopic;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

var config = LegioConfig.builder().service(LiveTopic.SERVICE).build();
try (var node = LegioNode.start(config)) {
    LiveTopic<String> prices = LiveTopic.on(node, "prices");
    var received = new LinkedBlockingQueue<String>();
    try (var registration = prices.addMessageListener(32, m -> received.add(m.value()))) {
        var result = prices.publish("EUR 42");
        System.out.println(result.acknowledged() + "/" + result.targeted());
        System.out.println(received.poll(5, TimeUnit.SECONDS));
    }
}
```

- **Broadcast.** Each publication sends a request in parallel to each visible
  and available member that announces the service, the local member included. The cost grows with the
  number of participants, even without a subscriber. The name follows the rules of a map,
  with a maximum of 120 UTF-16 units. Use compatible serializers.
- **Confirmation and order.** `publish` waits for the answers or the call timeouts.
  `acknowledged()` counts the members that processed the request, including those without a subscriber.
  Callbacks are asynchronous. A recipient orders the messages as they arrive.
  If the caller waits for the confirmation of that member before each new send, the member
  keeps their order. Concurrent sends can arrive in different orders.
- **Losses.** A subscriber receives the requests processed locally since its registration.
  A network partition, maintenance or an incomplete view of the cluster can hide messages.
  The subscriber cannot detect these network losses. A missing answer leaves the delivery
  uncertain. The service never retries. After a restart, subscribe again.
  Publications that took place during an absence are not replayed.
- **Slow subscriber.** Each registration has its own queue and a single callback in progress.
  The queue holds 1,024 waiting messages by default, adjustable from 1 to 10,000, with a
  threshold of about 64 MiB. Once full, it refuses further arrivals until
  the waiting elements are used up, then calls `onLost(position, count)`.
  A message that cannot be decoded also triggers `onLost`.
  The sequence starts at zero for each registration and counts the local arrivals, losses included.
  It is meant for diagnosis. An exception in the callback is logged and the processing goes on.
- **Close.** `Registration.close()` is idempotent. It discards the waiting messages
  and lets the callback in progress finish. The shutdown of the member closes its local registrations.

The reliable topic `memberTopic` stays independent, even if the names are the same. Use it to read
again with a cursor. From Nuntius, `topic` gives access to this reliable log. The `LiveTopic`
broadcast is reserved for Java members and offers no HTTP route.
