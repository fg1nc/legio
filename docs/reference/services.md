[Legio guides](../README.md) / [Reference](../../REFERENCE.md) · [Français](services.fr.md)

<!-- Keep in sync with services.fr.md. -->

# Collections and services

Queues, sets, counters, topics, CP sessions and tasks: what the same code can do on a member and through the HTTP client.

## The same code on a member and on a client

`io.fginc.legio.api.Legio` is the common contract. Code written against it runs unchanged on a data
member, a lite member and [Nuntius](../../legio-nuntius/README.md), the HTTP client. Maps have
[their own page](maps.md#the-same-code-on-a-member-and-on-a-client).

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
| Counter: `get`, `addAndGet`, `incrementAndGet`, `decrementAndGet` | yes | yes | yes |
| Set: `add`, `remove`, `values` | yes | yes | yes |
| Set: `contains` | yes | yes | capability `set-contains/1` |
| Set: `size` | yes | yes | capability `set-size/1` |
| Queue: `offer`, `peek`, `poll`, `poll` with a wait, `size` | yes | yes | yes |
| Queue: `offer` with a wait | yes | yes | capability `queue-offer-wait/1` |
| Topic: `publish`, `subscribe` at a cursor | yes | yes | yes |
| `watch`, `nextId` | yes | yes | yes |
| Typed views of queues, sets, topics and CP maps, through a `Codec` | yes | yes | yes |
| CP session: locks, semaphores, counters, maps, `transact` | yes | yes | yes, for the operator only |
| Tasks: `execute` on any member, on all, on one member or on a key, `submit`, `submitDetached`, `schedule`, `service` | yes | yes | yes, for the operator only |
| `memberQueue`: `put` and `take` without a limit, `drainTo`, iteration, `remainingCapacity` | yes | yes | no |
| `memberSet`: `Set` view, Java objects | yes | yes | no |
| `memberTopic`: position kept under a subscriber name, `publishAll`, `read` | yes | yes | no, keep the cursor yourself |
| `cp()`: lock owned by a thread, state of the groups, counters changed by a function or without blocking, transactions written as a function | yes | yes | no, see `openSession` and `transact` |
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

## Waits and limits

| Wait | Limit | Result at the end |
|---|---|---|
| `queue.offer(value, timeout)` | 0 to 300 seconds | `false`, the element was not added |
| `queue.poll(timeout)` | 0 to 300 seconds | `null` |
| `session.tryLock`, `session.tryAcquire` | shorter than the lease of the session | `0` or `false` |
| Lease of `openSession` | 1 to 300 seconds, renewed by each operation | `Coordination.Lost` |
| `feed.poll()` | a short time, chosen by Legio | `null`, call it again |

A wait outside its limits throws an `IllegalArgumentException`, on a member and on a client. For the session waits,
the server checks the lease: Nuntius reports its refusal with an `HttpStatusException` 400.
A wait holds one HTTP request on the server. Nuntius gives the network 30 more seconds than the wait of a queue.

## Capabilities and errors

The three operations with a capability were added after the base protocol. As for the
[maps](maps.md#capabilities-of-a-server), an older server refuses them without running anything, and a client
with several servers picks one that offers them.

```java
boolean known = legio.capabilities().contains(Capabilities.SET_CONTAINS)
        ? done.contains(12)
        : done.values().contains(12);
```

| Case | Member | Nuntius |
|---|---|---|
| Invalid name, value, capacity or queue wait | `IllegalArgumentException` or `NullPointerException` | the same, before anything is sent |
| Operation unknown to the server | does not happen | `UnsupportedCapabilityException`, nothing has changed |
| Refusal: rights, lock not held, element that is not text | `IllegalMonitorStateException`, `ClassCastException`… | `HttpStatusException` with a 4xx status, nothing has changed |
| Cluster unavailable, lost answer | `LegioException`, `UnknownOutcomeException` | `IOException`, or `HttpStatusException` with a 5xx status: the outcome of a write is unknown |
| Session expired | `Coordination.Lost` | `Coordination.Lost` |
| Thread interrupted | `InterruptedException` or `LegioException` | `InterruptedException` |

An older server checks the write right before it looks at the operation. A client with the `read` right only then gets
a 403 on `contains` instead of an `UnsupportedCapabilityException`. Nothing runs in either case.

## After a disconnection

The views stay valid: the same `queue`, `set`, `counter` or `topic` object works again as soon as the member finds the cluster,
or the client finds a server. No operation is replayed for you.

| Structure | What happens |
|---|---|
| Queue, `offer` | The server ends a wait it has started, even if the client has gone: the element may be added |
| Queue, `poll` | The same: an element may be taken for a client that will never receive it. Use `submitDetached` for work that must not be lost |
| Counter, set | A client that changes server reads the copy of the new one, which can be a little behind |
| Topic | A feed reconnects to its own server and goes on after the last message received. If that server is gone, open another feed with `subscribe(cursor)` |
| CP session | It belongs to the server that opened it. After a restart of that server or the end of the lease, open a new one: the locks and permits are free, the CP data remains |
| Task | `execute` returns its answer to the caller only. `submitDetached` keeps the result: ask for it again with the same identifier |

A `Kind.LOST` message in a feed says that messages were overwritten before they were read.
