<!-- Keep in sync with README.fr.md. -->

# Legio API · Java 17

[Français](README.fr.md)

`io.fginc.legio:legio-api` contains the application contract. It depends only on the JDK.
For maps, the business module can depend on this artifact alone.
For the Dataset, Streaming and Files views, add [legio-operations-api](../legio-operations-api/README.md).
Nuntius and the engines concerned bring these portable contracts.

```java
import io.fginc.legio.api.Legio;

class Capitales {
    static String enregistrer(Legio legio, String pays, String ville) {
        return legio.map("capitales").put(pays, ville);
    }
}
```

| Initialization | Direct dependency | Java |
| --- | --- | --- |
| [`Nuntius.connect(uri, token)`](../legio-nuntius/README.md) | `io.fginc.legio:legio-nuntius` | 17+ |
| [`LegioNode.start(config)`](../legio-core/README.md) | `io.fginc.legio:legio` | 25+ |

Use the same version for the three artifacts. Closing a client
stops its HTTP exchanges. Closing a member makes it leave the cluster.

### Command output

The three classes `ComputeLines`, `MapLines` and `ServiceLines` are in
`io.fginc.legio.operations` of [legio-operations-api](../legio-operations-api/README.md).
Applications that call them directly must include [legio-render](../legio-render/README.md)
at runtime (Java 21 minimum for this module). The CLI and the reports already do. The application contract `Legio`
needs no additional dependency.

## String maps

`map(name)` gives an `io.fginc.legio.api.LegioMap<String, String>` with `name`, `get`,
`containsKey`, `put` with or without a `Duration`, and `remove`. A write or a
removal returns the previous value, even if it is empty. An absence
gives `null`. The [HTTP limits](../clients/README.md) apply to remote access.

## Typed maps

```java
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.Legio;
import java.util.Map;

class Stock {
    static boolean réserver(Legio client) {
        var stock = client.map("stock", Codec.INTEGER, Codec.LONG, Consistency.AVAILABLE);
        stock.putIfAbsent(42, 10L);
        return stock.replace(42, 10L, 9L);
    }

    static void parcourir(Legio client) {
        var stock = client.map("stock", Codec.INTEGER, Codec.LONG);
        stock.putAll(Map.of(12, 4L, 13, 8L));
        String curseur = null;
        do {
            var page = stock.page(curseur, 32);
            page.items().forEach(System.out::println);
            curseur = page.next();
        } while (curseur != null);
    }
}
```

The codecs run on the caller's side. Keys and values stay strings in the engine.
`Codec.TEXT` preserves the text, `INTEGER` and `LONG` use the signed decimal formats
on 32 and 64 bits, and `UUID_TEXT` uses the canonical lowercase form with hyphens. A Python client
can therefore read the key `42`, represented by `"42"` for text clients.

For a business type, `Codec.of(encoder, decoder)` expects two conversions that are the inverse of each other.
A key must always produce the same text, and two distinct keys must stay distinct.
Use the same codecs on the whole map. An incompatible text value can cause
an error when the previous value is decoded after a successful write.

- `putIfAbsent(k,v,ttl)` inserts with a lifetime in the same atomic operation. A value
  already present keeps its own. It is an [optional operation](../docs/reference/maps.md#capabilities-of-a-server).
- `put(k,v,ttl,idle)` and `putIfAbsent(k,v,ttl,idle)` set the two limits of the entry, where zero
  disables either one. `setTtl(k,ttl)` changes the lifetime without sending the value and returns `false` if
  the entry is absent or expired. These operations are optional too. See the
  [limits of an entry](../docs/reference/maps.md#limits-of-one-entry).
- `putIfAbsent(k,v)`, `replace(k,v)`, `replace(k,expected,v)` and `remove(k,expected)` return
  a boolean. The comparison and the mutation form a single operation on the primary.
- `getAll` and `removeAll` return the entries that are present. `putAll` writes the associations.
  A batch of at most 64 entries uses one HTTP request. Each key is processed atomically.
  After an error, a part of the batch may already be applied. Check the keys before you retry.
- `removeAll(predicate)` and `executeOnEntries(processor, predicate)` act on the entries that match a
  `MapPredicate`, found by the members, and return their number. They are optional and reserved for
  the operator over HTTP. See [the guarantees and the limits](../docs/reference/maps.md#entries-that-match-a-predicate).
- `page(cursor, limit)` reads from 1 to at most 64 entries, in the order of the engine.
  A cursor is opaque, specific to the map and reusable on another member of the cluster.
  The content can change between two pages. `next() == null` indicates the end.
- `getAsync`, `putAsync`, `setAsync`, `removeAsync`, `deleteAsync` and `putAllAsync` return a `CompletableFuture`, without
  holding a thread while they wait for the network. At most 1,024 operations are in progress per member or client. See
  [the rules, cancellation and an example](../docs/reference/maps.md#asynchronous-operations).
- `addEntryListener` listens to the map, a key or the entries of a `MapPredicate`, filtered by the members
  that hold them. It is an optional operation. See
  [the rules and the losses](../docs/reference/maps.md#one-key-or-a-predicate).
  A [replicated map](../docs/reference/maps.md#listen-to-a-replicated-map) has the same methods. A queue and a set have
  [`addItemListener`](../docs/reference/services.md#listen-to-a-queue-or-a-set).
- `follow(predicate, follower)` gives the entries that match a `MapPredicate`, then each of their changes. It is an
  optional operation. To read the result as a local map, use `QueryCache`. See
  [the query cache](../docs/reference/maps.md#query-cache).
- `evict(k)` and `evictAll()` remove entries from memory without touching the database placed behind the map.
  `putTransient(k,v)` writes a value that this database does not see, `flush()` has the pending writes stored there and
  `loadAll(keys, replace)` reads at most 64 keys from it again. These operations are optional. See
  [their guarantees](../docs/reference/maps.md#act-on-the-memory-or-on-the-storage-alone).
- `Consistency.ONE`, `QUORUM`, `ALL` and `AVAILABLE` concern the operations on a key
  and the batches. `size`, `clear` and `page` keep their global scope. The server reserves `clear` for the operator.
- `replicatedMap("rates", Codec.INTEGER, Codec.LONG)` returns a `LegioEntries`
  on the copy of the member it contacts. It offers `name`, `get`, `put`, `remove`, `containsKey`,
  `size`, `clear` and `addEntryListener`. Changes propagate asynchronously, including to the lite members.

On a member, `map(...)` returns a `MemberMap`: the same contract, plus the local keys and
listeners. The [Maps](../docs/reference/maps.md#the-same-code-on-a-member-and-on-a-client) page gives the
operations available in each mode and the migration from `memberMap`.

To use the `ConcurrentMap` views or to run embedded processing,
call `node.memberMap(name)` on a [`LegioNode`](../legio-core/README.md).
For a map replicated in full on each member, use `node.memberReplicatedMap(name)`.
Import the types `Consistency`, `MapPage`, `LegioException` and `UnknownOutcomeException`
from `io.fginc.legio.api`.

## Compute and coordination

The same code runs with a `Legio` obtained from a full member, a lite
member or Nuntius. The cluster processes the data. The client receives the projected rows
and the cursor of the next page.

```java
import io.fginc.legio.api.Compute;
import io.fginc.legio.api.Legio;
import java.time.Duration;
import java.util.List;

class Villes {
    static void afficher(Legio client) throws Exception {
        var villes = new Compute.Query("cities", "this = 'Paris'", List.of("__key"), null, null, null);
        String curseur = null;
        do {
            var page = client.compute().query(villes, curseur, 64);
            for (var ligne : page.rows()) System.out.println(ligne.values().getFirst().value());
            curseur = page.next();
        } while (curseur != null);
    }

    static void reserver(Legio client) throws Exception {
        try (var session = client.openSession(Duration.ofSeconds(30))) {
            long jeton = session.tryLock("import", Duration.ofSeconds(2));
            if (jeton == 0) return;
            try {
                // The protected resource must refuse any token lower than the last one accepted.
                System.out.println(jeton);
            } finally {
                session.unlock("import");
            }
        }
    }
}
```

- `Query` accepts `*` or up to 32 comparisons joined by `and` and `or`.
  The default projection returns `__key` and `this`. An aggregate uses an empty
  projection, an operation (`COUNT`, `MIN`, `MAX`, `SUM`, `AVG`), a field except for `COUNT`
  and optionally a grouping field. All the groups arrive in a single response.
  The value of a cell is a string or `null`, and its type is given separately.
- `executeOnKey`, `executeOnKeys` and `executeOnEntries` apply `SET`, `APPEND` or
  `REMOVE` to text entries and return the previous values. Atomicity is per key.
  An operation on all the entries returns all its results in memory.
- `execute`, `submit`, `schedule` and `service` take a reference `Task(application, className)`.
  The operator first deploys a trusted `Mandatum` class with a public constructor
  without arguments. `cancel` requests a cooperative interruption and keeps the identifier.
  External effects already produced can remain.
- `schedule` takes a cron expression or a `Schedule`: once after a delay, at a fixed rate, or with a delay
  after each end. `runs(id)` reads the last ten runs. See the
  [guarantees and the comparison of the modes](../docs/reference/compute.md#delayed-and-periodic-tasks).
- On `BatchOperations.on(legio)`, `count` and `startDataset` count the values of a map, with `DISTINCT` to deduplicate.
  Keep the identifier of `startDataset` for `outcome` and `cancelDataset`. The submitting member
  keeps the preview for five minutes after the end of the computation.
- On `StreamingOperations.on(legio)`, `startStream` connects two distinct text topics and filters by prefix. Use
  `stream` and `cancelStream` with the returned identifier. Free-form Java functions and
  custom computation graphs stay on the members.

### Atomic reference

`legio.atomicReference(name, codec)` returns a `LegioReference<T>`, a single value held by the CP members,
with `get`, `set`, `getAndSet` and `compareAndSet`. It is `null` before the first write. The comparison
applies to the encoded text, so the codec must be deterministic and shared by everyone. The encoded value fits in
64 KiB (`LegioReference.MAX_BYTES`). It is an
[optional operation](../docs/reference/maps.md#capabilities-of-a-server). The guarantees in case of failure are
in the [reference](../docs/reference/cluster.md#atomic-references).

### Countdown latch

`legio.countDownLatch(name)` returns a `LegioCountDownLatch`, a number held by the CP members, with `trySetCount`,
`countDown`, `getCount` and `await`. It is zero as long as `trySetCount` has not set it. At zero, it releases everyone who
waits, then can be used again for another round. The wait goes from 0 to 300 seconds. It is an
[optional operation](../docs/reference/maps.md#capabilities-of-a-server). The guarantees in case of failure are
in the [reference](../docs/reference/cluster.md#count-down-latches).

### Detached computation

Deploy the class on the cluster and configure stable member identifiers.
The member that accepts the request can read and control the computation. A data
member must have a backup copy and another data member. The receipt
confirms that the cluster has taken charge of the computation. The client can then close.

```java
var calcul = client.compute();
var recu = calcul.submitDetached("cloture-42", new Compute.Task("finance-v1", "finance.Total"),
        List.of("matin"), List.of("exploitation"), Duration.ofHours(6));
System.out.println(recu.id() + " " + recu.acceptedAt());
```

From the member `matin` or a Nuntius connection to this member, call
`compute().job("cloture-42")`. After `SUCCEEDED`, `compute().result("cloture-42")`
returns a `JobResult`. Read `value()` for a scalar converted to text, which can be
null. For a large result, `outputMap()` and `entries()` describe a verified
map whose rows stay on the cluster. The reader needs rights
on this map to access it. The remote API accepts a reference to a deployed
task. You build a free-form Java plan on a member.

- The rights apply to the identifiers of the members. The first group can follow
  and read the result, the second can also cancel and remove. The HTTP client must
  in addition have the operator token to submit, fetch, cancel or remove.
- Give each submission its own identifier. During a network partition, a reused identifier can
  [replace another job](../docs/guides/compute.md#during-a-network-partition).
- If the receipt is lost or after an `UnknownOutcomeException`, send again **the same identifier,
  the same task, the same rights and the same duration**. A replay returns the original receipt
  with `created() == false`. Other content for this identifier is refused. The
  deduplication concerns the submission. A step can be replayed after a failure
  of the member that runs it. Plan for idempotent external effects.
- The result is kept for 24 h by default after the success. The duration must
  be a whole number of milliseconds between 1 ms and 30 days. The
  `EXPIRED` state keeps the identifier. Reading the result again over HTTP returns 410
  even if the last state you saw was `SUCCEEDED`.
- During a network partition, the side without a majority answers `SUSPENDED` with the reason in `error`. It refuses
  `submitDetached`, `cancel` and `removeJob` (503 over HTTP). The computation [resumes when the network is back](../docs/guides/compute.md#during-a-network-partition).
- `cancel(id)` keeps the `CANCELLED` state if the cancellation wins.
  `removeJob(id)` explicitly frees the identifier and allows a new run.
  Also use `removeJob` to remove a service or a periodic task.

### CP sessions

Enable at least three CP members. A session represents one logical owner, even
across several threads. Open one session per competitor. Locks are reentrant.
An operation renews the lease, which goes from 1 to 300 seconds. Call `renew()` during an
inactive period and choose a wait strictly shorter than the lease. Closing or losing the
session releases the locks and permits as soon as the Raft group allows it. After
`Coordination.Lost`, abandon the tokens you hold and open another session.
A network timeout leaves the outcome of a write uncertain. Avoid automatic retries.

`initSemaphore` sets the permits of a semaphore once. `increasePermits` and `reducePermits` change them afterwards,
and `drainPermits` takes all those that are free. These are
[optional operations](../docs/reference/services.md#capabilities-and-errors). The
[reference](../docs/reference/cluster.md#semaphore-permits) gives their bounds and their effects.

```java
session.initSemaphore("connexions", 10);
if (session.tryAcquire("connexions", Duration.ofSeconds(2))) {
    try { interroger(); } finally { session.release("connexions"); }
}
session.reducePermits("connexions", 6); // at most 4 at a time
```

`transact` checks together the old values of 1 to 64 distinct keys of CP maps
before it changes them. In `Coordination.Update`, `null` as the expected value means
an absent key and `null` as the new value requests a removal.
`session.map(name, keyCodec, valueCodec)` gives a typed view of a CP map. Its `update` method
prepares a step of `transact`:

```java
static boolean virer(Coordination session, int de, int vers, long montant) throws Exception {
    var comptes = session.map("comptes", Codec.INTEGER, Codec.LONG);
    Long source = comptes.get(de);
    Long cible = comptes.get(vers);
    if (source == null || cible == null || source < montant) return false;
    return session.transact(List.of(
            comptes.update(de, source, source - montant),
            comptes.update(vers, cible, cible + montant)));
}
```

`putIfAbsent` writes an absent key in one atomic step: `null` means that this call created it, otherwise the response
is the value present. `set` and `delete` write without reading or returning the old value. These are
[optional operations](../docs/reference/services.md#capabilities-and-errors), also available on the session
(`mapPutIfAbsent`, `mapSet`, `mapDelete`). The [reference](../docs/reference/cluster.md#cp-maps-and-transactions) describes
lost responses.

```java
var reglages = session.map("reglages", Codec.TEXT, Codec.INTEGER);
Integer present = reglages.putIfAbsent("jour-de-cloture", 5);
int jour = present == null ? 5 : present; // the same for everyone
```

## Services

An application that receives a `Legio` can use the same operations on a full member,
a lite member or [Nuntius](../legio-nuntius/README.md#distributed-structures).
The portable structures contain UTF-8 strings. With a [codec](#typed-maps) as the last argument,
`queue`, `crdtSet` and `topic` return a `LegioQueue`, a `LegioSet` or a `LegioTopic` of the type you want.
The counters and CRDT sets read the local copy of the member they contact, with asynchronous propagation.

| View | Operations |
| --- | --- |
| `counter(name)` | `get`, `addAndGet`, `getAndAdd` and their variants, `session` ([read your own writes](../docs/reference/services.md#counters-and-sessions)) |
| `crdtSet(name)` | `add`, `remove`, `contains`, `size`, sorted `values` |
| `multiMap(name)` | `add`, `values`, `count`, `remove`, `removeAll`, with optional codecs. See [MultiMap](../docs/reference/multimap.md) |
| `queue(name, capacity)` | `size`, `peek`, `offer` and `poll`, immediate or with a `Duration` |
| `topic(name, capacity)` | `publish`, `publishAll`, `publishAsync`, `publishAllAsync`, `subscribe` and `addMessageListener` with an optional cursor |
| `ringBuffer(name, capacity)` | `add`, `read` and `readOne`, immediate or with a `Duration`, `bounds`. See [RingBuffer](../docs/reference/ring-buffer.md) |
| `list(name)` | `add` at the end or at an index, `get`, `set`, `remove`, `size`, `page`, with an optional codec. See [List](../docs/reference/list.md) |
| `objects()` | `list`, `statistics` and `destroy` for the objects of any type. See [Distributed objects](../docs/reference/objects.md) |
| `watch(map, key)` | Stream of changes, all the keys if the key is `null` |
| `FileAccess.on(legio).files(tree)` | `list`, `directory`, `stat`, `preview`, `createDirectories`, `move`, `delete`, `upload`, `download` |
| `observe()` | `info`, `clusterInfo`, `jvmInfo`, `persistence`, `maintenanceStatus`, `mapNames`, `maps`, `page`, `stats`, `route`, `indexes` |
| `admin()` | Deployment of a trusted JAR, state, attributes, indexes, loading, cluster backup, restore, acceptance of losses and maintenance |

`nextId()` creates an identifier. `FileAccess.on(legio).fileTrees()` lists the trees. The local transfer paths
are opened by the calling process. Close each stream with a try-with-resources block.
For embedded access to the generic Java structures, use `memberSet`,
`memberQueue` and `memberTopic` on `LegioNode`. The page
[Collections and services](../docs/reference/services.md) gives the operations available in each mode, the waits,
the errors and the behavior after a disconnection.

### Map inspection

`map(name).page(cursor, limit)` returns the entries decoded by the codecs of the application.
For a console, `observe().page(...)` filters the descriptions of the keys before the offset
and returns up to 500 rows. Pagination by offset reads the skipped rows again.
On a partitioned map, the sort applies to the page read. A `matched()` total of `null`
means that the filtering was interrupted before the end. The `KEYS` mode leaves out the values.

```java
static void villes(Legio client) throws Exception {
    var vue = client.observe();
    for (var map : vue.maps().maps()) {
        System.out.println(map.name() + " " + map.health().entries());
    }
    var page = vue.page("cities", io.fginc.legio.api.Observation.MapKind.PARTITIONED,
            io.fginc.legio.api.Observation.Columns.ENTRIES, "fr", 0, 20);
    for (var ligne : page.rows()) System.out.println(ligne.key() + " " + ligne.value());
}
```

The server applies the read rights before it collects the counters.
`mapNames()` is enough to complete a name without reading the statistics.

### Observation and maintenance

```java
static void examiner(Legio client) throws Exception {
    var observation = client.observe();
    var instantane = observation.clusterInfo();
    if (!instantane.complete()) System.err.println("Partial view");
    var cible = instantane.local();
    System.out.println(observation.jvmInfo(cible).javaVersion());
    System.out.println(client.admin().previewMaintenance(cible).reason());
}
```

`info()` provides the local view. `clusterInfo()` queries the members, and storage
measurements that are unavailable are `null`. The target combines the UUID and the generation of the process. For maintenance,
connect directly to the member concerned with an authorized identity. A restart invalidates
the target. The preview reserves no resource. The shutdown requires a validated maintenance.
The server applies the rights to each request. A restore by name requires
persistent maps by default. Only the explicit `ALLOW_VOLATILE_MAPS` mode allows a restore in memory.
