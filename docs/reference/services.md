[Legio guides](../README.md) / [Reference](../../REFERENCE.md) · [Français](services.fr.md)

<!-- Keep in sync with services.fr.md. -->

# Collections and services

Queues, sets, counters, topics, CP sessions and tasks: what the same code can do on a member and through the HTTP client.

## The same code on a member and on a client

`io.fginc.legio.api.Legio` is the common contract. Code written against it runs unchanged on a data
member, a lite member and [Nuntius](../../legio-nuntius/README.md), the HTTP client. Maps have
[their own page](maps.md#the-same-code-on-a-member-and-on-a-client), and so has [MultiMap](multimap.md).

```java
static Integer next(Legio legio) throws Exception {
    LegioQueue<Integer> jobs = legio.queue("jobs", 32, Codec.INTEGER);
    LegioSet<Integer> done = legio.crdtSet("done", Codec.INTEGER);
    Integer job = jobs.poll(Duration.ofSeconds(5));     // null after five seconds without a job
    if (job != null) done.add(job);
    return job;
}

try (LegioNode node = LegioNode.start(); Legio client = Nuntius.connect(uri, token)) {
    client.queue("jobs", 32, Codec.INTEGER).offer(12, Duration.ofSeconds(5));   // waits for a free slot
    next(node);     // 12
}
```

| Operation | Member | Lite member | Nuntius |
|---|---|---|---|
| Counter: `get`, `addAndGet`, `incrementAndGet`, `decrementAndGet`, `subtractAndGet`, `getAndAdd`, `getAndIncrement`, `getAndDecrement`, `getAndSubtract` | yes | yes | yes |
| Counter: `session` | yes | yes | capability `counter-session/1` |
| Set: `add`, `remove`, `values` | yes | yes | yes |
| Set: `contains` | yes | yes | capability `set-contains/1` |
| Set: `size` | yes | yes | capability `set-size/1` |
| Queue: `offer`, `peek`, `poll`, `poll` with a wait, `size` | yes | yes | yes |
| Queue: `offer` with a wait | yes | yes | capability `queue-offer-wait/1` |
| Queue: `addItemListener` | yes | yes | capability `queue-item-listener/1` |
| Set: `addItemListener` | yes | yes | capability `set-item-listener/1` |
| Topic: `publish`, `publishAsync`, `subscribe` and `addMessageListener` at a cursor | yes | yes | yes |
| Topic: `publishAll`, `publishAllAsync` | yes | yes | capability `topic-publish-all/1` |
| [LiveTopic without history](../../legio-collections/README.md#topic-sans-historique) | with `LiveTopic.SERVICE` | with `LiveTopic.SERVICE` | no |
| [Ring buffer](ring-buffer.md): `add`, `read`, `readOne`, `bounds` | yes | yes | capability `ringbuffer/1` |
| [List](list.md): `add`, `get`, `set`, `remove`, `size`, `page` | yes | yes | capability `list/1` |
| `watch`, `nextId` | yes | yes | yes |
| Typed views of queues, sets, topics and CP maps, through a `Codec` | yes | yes | yes |
| CP session: locks, semaphores, counters, maps, `transact` | yes | yes | yes, for the operator only |
| CP session: `drainPermits`, `increasePermits`, `reducePermits` | yes | yes | capability `cp-semaphore-permits/1`, for the operator only |
| CP session: `putIfAbsent`, `set` and `delete` on a CP map | yes | yes | capability `cp-map-writes/1`, for the operator only |
| [Atomic reference](cluster.md#atomic-references), without a session | yes | yes | capability `atomic-reference/1`, for the operator only |
| [Count down latch](cluster.md#count-down-latches), without a session | yes | yes | capability `count-down-latch/1`, for the operator only |
| [Inventory, statistics and destruction](objects.md) of the objects of every type | yes | yes | capability `objects/1`, for the operator only |
| Tasks: `execute` on any member, on all, on one member or on a key, `submit`, `submitDetached`, `schedule`, `service` | yes | yes | yes, for the operator only |
| Counter: `read` and `add` with the observation of another member | yes | yes | no, a session keeps it for you |
| Tasks: `schedule` with a delay, a fixed rate or a fixed delay, `cancel` of a schedule | yes | yes | capability `schedule/1`, for the operator only |
| Tasks: `runs`, the last runs of a schedule | yes | yes | capability `schedule-runs/1`, for the operator only |
| [Durable tasks](compute.md#durable-tasks) with `DurableTasks` | yes | yes | capability `durable-tasks/1`, operator token |
| `memberQueue`: `put` and `take` without a limit, iteration, `remainingCapacity`, [batches](#batches-on-a-queue-or-a-topic) with `addAll`, `drainTo` and `clear` | yes | yes | no |
| `memberSet`: `Set` view, Java objects | yes | yes | no |
| `memberTopic`: position kept under a subscriber name, for `subscribe` and `addMessageListener`, `read` by sequence, Java objects | yes | yes | no, keep the cursor yourself |
| `cp()`: [lock owned by a thread](cluster.md#lock-ownership-and-interruption), its inspection and `lockInterruptibly`, state of the groups, counters changed by a function or without blocking, transactions written as a function | yes | yes | no, see `openSession` and `transact` |
| `executor()`, `executorService()`, `jobs()`: tasks and plans given as Java objects, groups of members | yes | yes | no, deploy the class then use `compute()` |

What stays on the members needs something that a client does not have: the Java classes, a thread that owns
a lock, or a wait without a limit that would hold a server request forever.

## Typed elements

A structure holds text. A `Codec` gives a typed view of it: another application, the console or the Python client
reads the same elements as text.

```java
LegioTopic<UUID> orders = legio.topic("orders", 128, Codec.UUID_TEXT);
orders.publish(id);
try (LegioFeed<UUID> feed = orders.subscribe()) {
    var message = feed.poll();      // null while the topic is idle
}
```

- The codecs are those of the [typed maps](../../legio-api/README.md#maps-typées). They run in the caller’s JVM.
- In a set, equal elements must always give the same text. `values()` throws an `IllegalArgumentException`
  if the set holds a text that the codec would have written in another way.
- `poll` takes the element before the codec reads it. If the codec fails, its exception reaches the caller and the
  element has left the queue. Keep one codec per queue.
- `memberQueue`, `memberSet` and `memberTopic` hold Java objects. With `String` elements they share their content with
  the text view. A client cannot read the other types.

## Counters and sessions

Each member holds a copy of every counter. A change applies to one copy, then reaches the others a little later.
**Every value returned is the total of one copy at that moment, never the total of the cluster.**
`getAndAdd` changes and reads its copy in one step, but two members can return the same number at the same time.
Do not use it to give out identifiers or to enforce a limit: `nextId()` and the CP counters of a
[session](../../legio-api/README.md#sessions-cp) do that. The total is a signed 64-bit integer and wraps around.

A client that changes server can read a copy that is late: the total goes back, and its own changes seem lost.
A counter session prevents that.

```java
static long sell(Legio legio, long amount) throws Exception {
    CounterSession sales = legio.counter("sales").session();
    sales.addAndGet(amount);
    try {
        return sales.get();         // includes the amount, whichever server answers
    } catch (StaleReplicaException late) {
        sales.restart();            // or try again later
        return sales.get();
    }
}
```

| A session promises | How |
|---|---|
| Its own changes are visible (read your writes) | Each answer includes every change that this session made and got an answer for |
| It never goes back (monotonic reads) | Each answer includes everything an earlier answer included. The number itself goes down when someone subtracts |
| A lost guarantee is reported | `StaleReplicaException`: no copy within reach has seen as much. Nothing was changed |
| A new start without touching the total | `restart()` forgets what the session has seen. The next operation accepts any copy |

- After a `StaleReplicaException`, try again: the copies usually catch up within a synchronization interval. If the member
  that held the missing changes has crashed before it sent them, or if the whole cluster has restarted,
  they never come back. `restart()` accepts that loss.
- A session makes no promise about the changes of others, which can still be on their way.
- An addition whose answer is lost may have been applied. It is never sent again, by the session or by the client.
  The session goes on without it: a later read may include it or not, and says nothing about its fate. If counting
  twice is worse than failing, use a `transact` on CP maps, with the identifier of the operation as a key.
- `counter.session()` contacts no one and there is nothing to close. Its operations run one at a time, from any thread.

On a member, the session reads the copy of that member, which never goes back while the process runs. To follow a user
whose requests reach several members of your application, hand the observation over yourself:

```java
var written = first.counter("sales").add(5, "");                         // "": accept the copy as it is
var read = second.counter("sales").read(written.observation());          // includes the 5, or StaleReplicaException
```

With Nuntius, the client keeps the observation and sends it with each operation. A server that is late refuses with a 412,
before it changes anything, and a client with several servers asks the next one. With one server, the exception
comes at once. The arithmetic needs no capability, the session does. An observation takes about a hundred
characters for each process that has ever changed the counter, restarts included.

## Listen to a topic

For transient notifications between Java members, enable `LiveTopic.SERVICE` on participants and use
`LiveTopic.on(node, "news")`. Each registration starts at zero and receives only messages arriving while it is active.
A slow listener can lose messages. For replay or Nuntius access, use the reliable topic described below.

`addMessageListener` calls your code for each message, in the order of the sequences, until you close the registration.
`subscribe` remains for code that prefers to ask with `poll`.

```java
LegioTopic<String> news = legio.topic("news", 128);
Registration listener = news.addMessageListener(new TopicListener<>() {
    public void onMessage(TopicMessage<String> message) {
        show(message.sequence(), message.value());
    }

    public void onLost(long cursor, long count) {
        reload();       // count messages are missing before cursor, -1 when unknown
    }
});
CompletableFuture<Long> sent = news.publishAsync("hello");
news.publishAllAsync(List.of("one", "two"));
listener.close();
```

| Question | Answer |
|---|---|
| Where does the callback run? | On a thread of its own, one message at a time. A slow callback delays neither the cluster, nor the publishers, nor the other listeners |
| When does the position advance? | After the callback has returned, and before the next message |
| What happens if the callback throws? | The exception goes to the log and the next message comes. The message is not delivered again |
| What if the listener is too slow? | Nothing piles up without limit: the next messages stay in the topic. Those that the topic overwrites before their turn are announced to `onLost` with their exact number, then the listening goes on at the oldest retained message |
| What if a message cannot be read? | A message that the codec refuses, or that is not text, counts as one lost message |
| What if the topic starts again from zero? | At the first new message, `onLost` receives the number `-1`, then the listening goes on at the oldest message. This happens when every copy of the topic is gone |
| What if the member is cut off from the cluster? | The listener keeps its position and goes on from there when the cluster is whole again |
| How soon does a message arrive? | Within about 100 ms in a steady flow. After a quiet period, the topic is read every two seconds at most: a message can then wait two seconds |
| What does closing do? | No new call starts. A callback in progress ends normally. Stopping the member or closing the client closes its listeners |

**After a crash.** The position of `addMessageListener(cursor, listener)` lives in your process. Store `message.cursor()`
after your processing and pass it at the next start: only the last message can then come twice. If you store it before,
a crash can skip that message. On a member, a subscriber name keeps this position in the cluster:

```java
ReliableTopic<Order> orders = node.memberTopic("orders", 1024);
orders.addMessageListener("billing", message -> bill(message.value()));    // members only
```

If the member stops during a callback, the next listener named `billing` receives that message again, on any member. The
earlier ones do not come back. Make the processing repeatable. `poll` on the same name shares this position, but advances it
before the processing. Give a name one listener at a time: two listeners share the position without sharing the work, and a
message can reach both.

**Publish without waiting.** `publishAsync` returns a `CompletableFuture` that gives the sequence.

- The publications of one `LegioTopic` object leave one after the other, in the order of the calls. There is no order
  against `publish`, nor against another object for the same topic.
- The future fails with the exception that `publish` would have thrown. After an unknown outcome, the message may be in the topic
  or may still arrive there, and Legio does not send it again. The next publications go on.
- At most 1024 messages of one object wait at the same time, and they stay in memory. Beyond that, the future fails at once with a
  `RejectedExecutionException` and nothing is sent: wait for an earlier future before you try again.
- Cancelling a future only prevents a publication that has not started.
- `publishAll` takes 64 messages at most and 4 MiB per request over HTTP. All of them are published, with sequences that follow one
  another, or none. Prefer it to many `publishAsync` calls when the messages are ready together.

With Nuntius, a listener holds one event stream of the server, which accepts eight per identity. The registration waits
up to six seconds for a place, then throws an `HttpStatusException` 429.

## Listen to a queue or a set

A listener is called for each element that enters or leaves, whoever makes the change. It takes nothing from the queue.

```java
LegioQueue<Integer> jobs = legio.queue("jobs", 32, Codec.INTEGER);
Registration registration = jobs.addItemListener(new ItemListener<>() {
    @Override
    public void onEvent(ItemEvent<Integer> e) {
        show(e.type(), e.value());                  // ADDED 12, then REMOVED 12
    }

    @Override
    public void onLost(long count) {                // -1: unknown, also after a reconnection
        reload();
    }
}, true);                                           // false: without the elements
registration.close();

node.<Order>addQueueListener("orders", e -> show(e.value()), true);     // Java objects, on a member
node.<String>addSetListener("tags", e -> show(e.value()), true);
```

| Subject | Queue | Set |
|---|---|---|
| What is told | The changes made by the member that holds the queue: the same for every listener | What the copy of this member shows, or of the server that holds the stream |
| `ADDED` | One per element added, in the order of the queue | The element was absent from this copy. Adding it again gives nothing |
| `REMOVED` | One per element taken, whoever takes it | The element is gone from this copy. A concurrent addition that keeps it gives nothing |
| Order | The order of the changes of the queue | The order in which this copy applied the changes |
| Traffic | The elements concerned travel to each member that listens, even without `includeValue` | None of its own |

- **It is not a way to consume.** `ADDED` says that an element was there, not that `poll` will return it. For work, use `poll`.
- **Slow listener.** It delays neither the writers nor the other listeners. With 10,000 changes or 64 MiB waiting, some
  are dropped and `onLost` gives their number. One change can hold several elements when `addAll` or `drainTo` is used.
- **Failure of the member that holds a queue.** The next one goes on, and `onLost` reports a gap. A change that no copy had received
  is lost with the member: an element told as taken can come back and be told again, an element told as added can be gone.
- **Network cut.** If both sides changed a queue, one version wins when the cut heals. What the merge changes in a queue is not told:
  read it again after a cut. A set tells the difference.
- **`includeValue` at `false`.** The value is `null`. On a client, it does not travel from the server.
- **Unreadable element.** If the codec cannot read it, or if it is not text for a text view, `onLost(1)` reports it.
- **Client.** Each listener is one open stream, under the same [limits and reconnections](maps.md#listen-from-a-client) as
  a map listener.

To keep the messages for a reader that comes later, use a topic.

## Batches on a queue or a topic

A queue or a topic is one entry of a partitioned map. Each change rewrites that entry on its primary and sends **the whole of it** to the
backups, whatever the size of the change. A batch does it once for many elements: use one as soon as several elements are ready.

```java
BlockingQueue<Order> orders = node.memberQueue("orders", 10_000);
orders.addAll(received);                    // batches of 128, in order

List<Order> batch = new ArrayList<>();
try {
    orders.drainTo(batch, 100);             // at most 100, nothing waits
} catch (UnknownOutcomeException lost) {
    alert(lost);                            // up to 100 orders may be gone, those in batch are yours
}
batch.forEach(this::handle);

LegioTopic<String> news = client.topic("news", 128);      // a member or a client
news.publishAll(List.of("one", "two"));
```

Run `./gradlew demo -Pdemo=queue` to see a queue filled and emptied by batches.

| Batch | Where | Limits | If it does not fit |
|---|---|---|---|
| `drainTo`, `clear` of a `memberQueue` | members | 128 elements and 1 MiB per operation, then the next batch follows by itself | takes what there is, never waits |
| `addAll` to a `memberQueue` | members | the same | the first elements are in the queue, then `IllegalStateException` |
| `publishAll` to a topic | members and Nuntius, capability `topic-publish-all/1` | 64 messages, and 4 MiB over HTTP. No number limit with `memberTopic` | the oldest messages leave |
| `read` of a ring buffer | members and Nuntius, capability `ringbuffer/1` | see [its page](ring-buffer.md) | returns what there is |

**From Nuntius**, a queue has no batch: `offer` and `poll` carry one element per request. When a client has many elements to send at once,
use a topic or a ring buffer, or submit a task that calls `drainTo` on a member.

Elements of 100 bytes, one backup, asked by a member without data. Bytes sent to the backup, measured in the cluster simulator:

| Operation | 10 elements | 100 elements | 1,000 elements |
|---|---|---|---|
| Add them with `offer`, one by one | 10 requests, 8 kB | 100 requests, 592 kB | 1,000 requests, 57 MB |
| Add them with `addAll` | 1 request, 1.3 kB | 1 request, 12 kB | 8 requests, 524 kB |
| Empty the queue with `poll` | 11 requests, 7 kB | 101 requests, 581 kB | 1,001 requests, 57 MB |
| Empty the queue with `drainTo` | 1 request, 0.2 kB | 1 request, 0.2 kB | 8 requests, 391 kB |
| One `offer`, `poll` or `publish` on a structure that holds them | 1 request, 1.4 kB | 1 request, 12 kB | 1 request, 114 kB |

- **Order.** A batch takes the first elements of the queue, or adds its own at the end, without any other element between them. Two members
  that drain together share the elements batch by batch. Pass a maximum to `drainTo` to leave some work for the others.
- **Lost answer.** As with `poll`, the batch is never asked twice. `drainTo` throws `UnknownOutcomeException`: the earlier batches are in your
  collection, and the elements of the batch in progress are either still in the queue or gone. The most that can be lost is therefore the
  smaller of your maximum and 128, against one with `poll`. After `addAll`, the batch in progress is in the queue
  as far as it fits, or absent.
- **Failure of the member that holds the queue.** The next one continues with what the backup received. A batch that you received does not come
  back, unless the backup was too slow to confirm it, as for any write of a map.
- **Element that cannot be read, or that your collection refuses.** It is lost, as with `poll`. The others of its batch are still added to
  the collection, then the exception is thrown and no other batch leaves. Do not drain into a full bounded collection. A queue opened with a
  `Class` checks before it takes: an element of another type stays at the head.
- **Listeners.** They receive one event per element, in order. The primary sends them the elements of the batch, not the queue. A batch
  makes the events come faster: a client listener more than 256 events behind loses some, and `onLost` says so.

## Waits and limits

| Wait | Limit | Result at the end |
|---|---|---|
| `queue.offer(value, timeout)` | 0 to 300 seconds | `false`, the element was not added |
| `queue.poll(timeout)` | 0 to 300 seconds | `null` |
| `latch.await(timeout)` of a [count down latch](cluster.md#count-down-latches) | 0 to 300 seconds | `false`, the count is not zero |
| `session.tryLock`, `session.tryAcquire` | shorter than the lease of the session | `0` or `false` |
| Lease of `openSession` | 1 to 300 seconds, renewed by each operation | `Coordination.Lost` |
| `feed.poll()` | a short time, chosen by Legio | `null`, call it again |

A wait outside its limits throws an `IllegalArgumentException`, on a member and on a client. For the session waits,
the server checks the lease: Nuntius reports its refusal with an `HttpStatusException` 400.
A wait holds one HTTP request on the server. Nuntius gives the network 30 more seconds than the wait of a queue.

## Capabilities and errors

The operations with a capability were added after the base protocol. As for the
[maps](maps.md#capabilities-of-a-server), an older server refuses them without running anything, and a client
with several servers picks one that offers them. A CP session stays with the server that opened it: if that server is
older, the operations on [semaphore permits](cluster.md#semaphore-permits) and the
[writes of a CP map](cluster.md#cp-maps-and-transactions) that need a capability are refused, whatever the others offer.

```java
boolean known = legio.capabilities().contains(Capabilities.SET_CONTAINS)
        ? done.contains(12)
        : done.values().contains(12);
```

| Case | Member | Nuntius |
|---|---|---|
| Invalid name, value, capacity or queue wait | `IllegalArgumentException` or `NullPointerException` | the same, before anything is sent |
| Operation unknown to the server | does not happen | `UnsupportedCapabilityException`, nothing has changed |
| Counter session: no copy has seen as much | `StaleReplicaException`, from `read` and `add` only | `StaleReplicaException`, nothing has changed |
| Refusal: rights, lock not held, permits out of bounds, element that is not text | `IllegalMonitorStateException`, `IllegalStateException`, `ClassCastException`… | `HttpStatusException` with a 4xx status, nothing has changed |
| Cluster unavailable, lost answer | `LegioException`, `UnknownOutcomeException` | `IOException`, or `HttpStatusException` with a 5xx status: the outcome of a write is unknown |
| Session expired | `Coordination.Lost` | `Coordination.Lost` |
| Thread interrupted | `InterruptedException` or `LegioException` | `InterruptedException` |

The [atomic reference](cluster.md#atomic-references) and the [count down latch](cluster.md#count-down-latches)
throw the same exceptions on a member and on a client:
`UnknownOutcomeException` when the outcome of a change is unknown, another `LegioException` when nothing has changed.

An older server checks the write right before it looks at the operation. A client with the `read` right only then gets
a 403 on `contains`, or on the `get` of a counter session, instead of an `UnsupportedCapabilityException`. Nothing runs in either case.

## After a disconnection

The views stay valid: the same `queue`, `set`, `counter` or `topic` object works again as soon as the member finds the cluster,
or the client finds a server. No operation is replayed for you.

| Structure | What happens |
|---|---|
| Queue, `offer` | The server ends a wait it has started, even if the client has gone: the element may be added |
| Queue, `poll` | The same: an element may be taken for a client that will never receive it. Use `submitDetached` for work that must not be lost |
| Counter, set | A client that changes server reads the copy of the new one, which can be a little behind. A [counter session](#counters-and-sessions) refuses to go back |
| Topic | A feed reconnects to its own server and goes on after the last message received. If that server is gone, open another feed with `subscribe(cursor)` |
| Topic, listener | It goes on by itself after the last message received, on a member as soon as the topic can be read, on a client with any server that is ready. If the server refuses it for good, for instance because the token was withdrawn, `onEnd` receives the reason and nothing comes after |
| Topic, `publishAsync` | The publication in progress fails with an unknown outcome. The ones that wait are sent, or fail in their turn |
| CP session | It belongs to the server that opened it. After a restart of that server or the end of the lease, open a new one: the locks and permits are free, the CP data remains |
| CP session, `drainPermits` with a lost answer | The permits may be held by the session. Close it: they come back |
| Task | `execute` returns its answer to the caller only. `submitDetached` keeps the result: ask for it again with the same identifier |

A `Kind.LOST` message in a feed says that messages were overwritten before they were read.
