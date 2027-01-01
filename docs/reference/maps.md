[Legio guides](../README.md) / [Reference](../REFERENCE.md) · [Français](maps.fr.md)

<!-- Keep in sync with maps.fr.md. -->

# Maps

The settings and guarantees of maps: consistency, batches, expiration, persistence, queries, listeners and near cache.

## The same code on a member and on a client

`Legio.map(...)` gives a `io.fginc.legio.api.LegioMap`, the common contract. Code written against it
runs unchanged on a data member, a lite member and [Nuntius](../../legio-nuntius/README.md), the HTTP client.

```java
static boolean reserve(Legio legio, int seat, String who) {
    LegioMap<Integer, String> seats = legio.map("seats", Codec.INTEGER, Codec.TEXT);
    return seats.putIfAbsent(seat, who, Duration.ofMinutes(5));
}

try (LegioNode node = LegioNode.start(); Legio client = Nuntius.connect(uri, token)) {
    reserve(node, 12, "Ada");       // true
    reserve(client, 12, "Grace");   // false: same map, same answer
    MemberMap<Integer, String> local = node.map("seats", Codec.INTEGER, Codec.TEXT);
    local.localKeySet();            // only on a member
}
```

Three types share the name “map”. Choose by what the code needs:

| Type | Obtained with | Values | Use |
|---|---|---|---|
| `io.fginc.legio.api.LegioMap` | `legio.map(name…)` | text, through a `Codec` | business code that runs anywhere |
| `io.fginc.legio.MemberMap` | `node.map(name…)` | the same | the same, plus what this member holds |
| `io.fginc.legio.LegioMap` | `node.memberMap(name)` | Java objects, through the `Serializer` | `ConcurrentMap` views, processors, queries |

| Operation | Member | Lite member | Nuntius |
|---|---|---|---|
| `get`, `containsKey`, `put`, `remove`, `size`, `clear` | yes | yes | yes, `clear` for the operator only |
| `putIfAbsent`, `replace`, conditional `remove` | yes | yes | yes |
| `put` with a lifetime | yes | yes | yes |
| `putIfAbsent` with a lifetime | yes | yes | capability `map-put-if-absent-ttl/1` |
| `put` and `putIfAbsent` with a lifetime and an idle time | yes | yes | capability `map-max-idle/1` |
| `setTtl` | yes | yes | capability `map-set-ttl/1` |
| `getAll`, `putAll`, `removeAll`, `page` | yes | yes | yes |
| `removeAll` with a `MapPredicate` | yes | yes | capability `map-remove-all-predicate/1`, for the operator only |
| `executeOnEntries` with a `MapPredicate` | yes | yes | capability `map-execute-on-entries/1`, for the operator with a token only |
| `getAsync`, `putAsync`, `setAsync`, `removeAsync`, `deleteAsync`, `putAllAsync` | yes | yes | yes |
| `addEntryListener` on the map, a key or a `MapPredicate` | yes | yes | capability `map-entry-listener/1` |
| `evict`, `evictAll` | yes | yes | capability `map-evict/1`, `evictAll` for the operator only |
| `putTransient` | yes | yes | capability `map-put-transient/1` |
| `flush` | yes | yes | capability `map-flush/1`, for the operator only |
| `loadAll(keys, replaceExisting)` | yes | yes | capability `map-load-keys/1` |
| `follow`, and the [query cache](#query-cache) | yes | yes | capability `map-follow/1` |
| `localKeySet`, `localStats`, `addLocalEntryListener` | yes | yes, empty | no |
| `partitionOf`, `ownerOf` | yes | yes | no, see `observe().route` |
| `memberMap`: `compute`, `merge`, processors, queries, `addEntryListener` on Java objects | yes | yes | no, see `compute()` and `watch` |

**Limits and guarantees.** They are the same in every mode, unless the table says otherwise.

| Subject | Rule |
|---|---|
| Keys and names | non-empty text without control characters, other than `.` and `..`; reserved names are refused |
| Batches and pages | 64 entries at most, checked before the first write; each key is atomic, not the batch |
| Codecs | run in the caller’s JVM; the same key must always give the same text |
| Consistency | `map(name, level)` applies to key operations and batches; `size`, `clear` and `page` keep their scope |
| Value that is not text | `ClassCastException`, nothing is written; `putIfAbsent` answers `false` |
| Invalid argument | `IllegalArgumentException` or `NullPointerException`, before anything is sent |
| Lost answer to a write | `UnknownOutcomeException`: read again before you retry |
| Refusal or unreachable cluster | `LegioException`; with Nuntius its cause can be an `HttpStatusException` |
| Size over HTTP | the server also limits [keys and bodies](../../legio-server/README.md); a member does not |

### Capabilities of a server

A client can be newer than its server. The base protocol, `nuntius/1`, holds every operation without a
capability. An operation added later has a name with its version, in `Capabilities`. The server
announces its names, without a token, in the `X-Legio-Capabilities` header of `GET /health/ready`.

```java
boolean reserved = legio.capabilities().contains(Capabilities.MAP_PUT_IF_ABSENT_TTL)
        ? seats.putIfAbsent(12, "Ada", Duration.ofMinutes(5))
        : seats.putIfAbsent(12, "Ada");
```

Checking first is optional. On a server that lacks the operation, the call throws an
`UnsupportedCapabilityException` and changes nothing. With several servers, Nuntius picks one that
offers it. If no server speaks `nuntius/1`, every call throws a `LegioException` before it is sent.
A member always offers all the capabilities of its version.

### Asynchronous operations

Each of the six operations returns a `CompletableFuture`. They give the same results as `get`, `put`, `remove` and
`putAll`, with the same consistency level, near cache, encryption, listeners and `MapStore`. `setAsync` ends without the
previous value and `deleteAsync` says whether the key was present.

```java
LegioMap<Integer, Long> stock = legio.map("stock", Codec.INTEGER, Codec.LONG);     // a member, or Nuntius
CompletableFuture<Long> before = stock.putAsync(12, 4L);                          // the previous value, or null
before.thenCompose(previous -> stock.getAsync(12))                                // sent after the answer to the put
        .orTimeout(2, TimeUnit.SECONDS)
        .whenComplete((current, failure) -> {
            if (failure == null) show(current);
            else log.warn("Stock 12 not updated or not read", failure);
        });
stock.putAllAsync(Map.of(13, 8L, 14, 0L)).join();                                 // at most 64 entries
```

| Subject | Rule |
|---|---|
| Your callbacks | never run on a thread of the network or of a partition: they may wait, or call the map |
| Operations in progress | 1,024 per member or client, all maps together (`LegioMap.MAX_ASYNC`); a batch counts as one |
| Beyond 1,024 | the future fails at once with a `RejectedExecutionException` and nothing is sent: wait for one to end |
| Invalid argument | thrown by the call itself, before a future exists |
| Timeouts | those of the synchronous call: `operationTimeout` on a member, 30 s per request with Nuntius |
| Lost answer to a write | the future fails with an `UnknownOutcomeException`: read again before you retry |
| `cancel` | prevents only an operation that has not started; one already sent goes on and may still write |
| `putAllAsync` that fails | some of the entries may be written, as with `putAll` |
| Member or client closed | the operations in progress end: none leaves its future pending |

- **Order.** Two operations in progress have no order between them, even on the same key. To write one after the other,
  chain them with `thenCompose`, as above.
- **`orTimeout` and `cancel` act on the future only.** The operation keeps its place among the 1,024 until it ends, and
  a write whose future timed out may have been applied.
- **Threads of a member.** No thread is held while another member prepares its answer. When this member is itself the
  primary of the key, the operation holds one virtual thread for the time of the `MapStore` and of the backups. A pause
  before a retry, and the first read of a map with a near cache, hold one too.
- **With Nuntius.** 64 requests at most are sent at once, because each one uses an HTTP connection. The others wait their
  turn in order, outside the 30 s. Callbacks run on virtual threads from Java 21, and on the common pool of the JVM
  with Java 17: there, give long callbacks your own executor, with `thenAcceptAsync`.
- **Older server.** These operations use the requests of the synchronous ones: they need no capability.
- **`memberMap`** has the same six operations on Java objects. Its `putAllAsync` takes any number of entries and sends
  them by member, as [`putAll`](#iteration-and-batch-writes) does.

### Move from `memberMap` to the common contract

`map()` and `memberMap()` keep working side by side, and the core `LegioMap` stays a `ConcurrentMap`.
Four signatures have the same name and another result, so the compiler reports most of the differences:

| `memberMap` (`ConcurrentMap`) | `map` (common contract) |
|---|---|
| `putIfAbsent(k, v)` returns the present value, or `null` if it inserted | returns `true` if it inserted |
| `replace(k, v)` returns the previous value, or `null` | returns `true` if it replaced |
| `remove(k, v)` and `replace(k, a, b)` compare with `equals` | compare the encoded text |
| `putAll` and `getAll` take any number of entries | 64 entries at most: split larger batches |

To know the present value after a refused `putIfAbsent`, read it with `get`: another write may have
happened in between.

The stored bytes decide whether data has to move:

- **`memberMap` with `String` keys and values**: nothing to copy. `map(name)` reads and writes the same entries.
- **Other types**: the values are Java objects, that a client cannot read. Copy them once into a new
  map with codecs, then switch the readers and the writers.

```java
LegioMap<Integer, Order> before = node.memberMap("orders");
MemberMap<Integer, Order> after = node.map("orders-v2", Codec.INTEGER, ORDER_CODEC);
before.forEach(after::putIfAbsent);   // keeps what the new version has already written
```

The copy gives each entry the lifetime configured for the new map, and it misses the writes made to the old map
meanwhile: stop them first.

## Consistency per operation

With [the common API](../../legio-api/README.md#typed-maps), give the consistency level
when you open the map, with `legio.map("commandes", Consistency.QUORUM)`.
On a member, you can also choose it for each operation with `withConsistency`.
The example uses `io.fginc.legio.LegioMap` and `io.fginc.legio.api.Consistency`.

```java
LegioMap<String, String> commandes = legio.memberMap("commandes");
commandes.withConsistency(Consistency.QUORUM).set("42", "payée");
String etat = commandes.withConsistency(Consistency.ALL).get("42");
```

The level applies to the operations on a key of the returned view. The original map,
iteration, `clear` and statistics keep their behavior. Without an explicit level,
the primary waits for the replication attempts, for at most `callTimeout / 2`, and tolerates backup
failures: a frozen backup receives the write later.
All members must share the same replication configuration and support
the requested levels.

On a non-persistent map, `clear()` waits for all current copies of each partition to confirm
the removal. For `tombstoneTtl` (10 minutes by default), these copies reject older entries
still in transit. A concurrent write may remain. If the operation times out, some partitions
may already be empty. An external store can still reload its values.

| Level | Responses required, primary included | For two backups |
|---|---|---|
| `ONE` | Primary alone, asynchronous replication | 1 |
| `QUORUM` | Strict majority of the `1 + backupCount` configured copies | 2 |
| `ALL` | All configured copies | 3 |
| `AVAILABLE` | All the copies that the members present allow | 3, or fewer in a smaller cluster |

The threshold stays fixed during a network partition. A read at a stronger level repairs the
differences it observes, according to the most recent version, removals included. With `set`, only
the write waits for acknowledgments. Operations that examine a previous value
reconcile it before they decide. On a `LegioException`, a write may have
been partially applied. Read again before you decide to retry.
The primary refuses a write attempt if a version more recent than the start timestamp
already exists and if the apparent age of the attempt **reaches or exceeds**
`callTimeout`. It compares its clock with the physical part of the send timestamp.
With a timeout of 100 ms, 10 ms of travel time and a primary that is 90 ms ahead, this refusal
can therefore happen before the call expires. Before it applies an attempt that old,
the primary asks its backup copies: a more recent version on one of them makes it
refuse the attempt in the same way. If none confirms that it is still the primary of the partition,
it does not apply the attempt, and the caller that is still waiting retries. A member that was frozen and then declared dead
therefore does not apply, when it wakes up, the writes that other members sent to it and that
were waiting in its connections, batched or not.
`callTimeout` is 5 s by default and must be at least 1 ms. The member checks
its timers every quarter of this timeout, with an interval capped at 250 ms.
A member stopped for at least `callTimeout` (`SIGSTOP`, process pause, blocked timers,
compute tasks that occupy all the carrier threads without yielding)
writes nothing for `callTimeout` after it wakes up. As an entry point or as a primary, it
refuses writes, `clear` and the reads that load from the map’s store
(`LegioException`, HTTP 503). The requests received before the stop, which their callers have
abandoned, are therefore not applied with a timestamp from the wake-up. Plain reads are still
served, possibly stale until its view is updated. The delay is measured from
the last check. A member alone in its view is not affected.
Without a backup copy (`backupCount` at 0), the primary can only ask its own copy. Without a more
recent version and with a backup copy that answers, the clock offset alone does not trigger this refusal.
Keep the clocks synchronized well within `callTimeout`.
A shorter HTTP timeout does not guarantee that the write is canceled.

On the HTTP routes of an entry (`/maps/…` or `/v1/maps/…/entries/…`), send
`X-Legio-Consistency: QUORUM` to ask for the same threshold. The server confirms the
level in its response and returns HTTP 503 if the threshold cannot be reached.
The code in the response says what happened to a write: after `unavailable`, nothing was written. After
`unknown_outcome`, it may have been applied, for example on the primary alone: read again before you retry.

**Lost response.** An operation on a key is applied at most once. If the primary is
unreachable before the request is sent, the caller waits for the next primary. If the request was sent and
no response came within `callTimeout`, only reads and `set` operations without an explicit level
are sent again. The `put`, `putIfAbsent`,
`replace`, `remove`, `setTtl`, `compute`, `merge` and `executeOnKey` operations throw an `UnknownOutcomeException`
(a `LegioException`): the write may have been applied, so read again before you retry. A second send
would answer from the entry that the first one wrote (`putIfAbsent` would return its own value,
`merge` would count twice). For `set`, each copy of the partition keeps a receipt of
the write: the primary records it when it applies the write and sends it to the backups with the copy.
A retry is recognized, even after a replacement, a removal or `clear`, and even if a
backup has become primary in the meantime: it answers like the first attempt, writes
nothing and produces no second event. `set` throws `UnknownOutcomeException` only if
no copy can tell any longer whether the lost attempt was applied: the receipt was forgotten (more than 1,024
writes in the partition since then, or 2 × `operationTimeout` + `callTimeout` elapsed, 45 s by
default), the copy came back from disk after a restart
with no other copy, or the copy never received it (an unreachable backup brought up to date
later, loss of all the copies).

<a id="arret-propre"></a>
**Clean shutdown.** `shutdown()` loses no response: the leaving member answers the writes it has
received, and the caller sends the others again to the next owner, because it knows they were not
executed. On the leaving member, the calls in progress complete and new ones throw a
`LegioException` (“Legio node is stopped”) without writing anything. The shutdown waits for these responses for at most one
`callTimeout`. `UnknownOutcomeException` remains possible if a member is frozen during the shutdown or if an
operation lasts longer than `callTimeout`. A write at level `QUORUM` or `ALL` can still throw `NotEnoughCopiesException` as long as the copy
that left is not replaced.

**Values compared with `equals`.** `replace(k, ancienne, nouvelle)` and `remove(k, v)` first compare
the serialized bytes on the primary; if they differ, the primary returns the value it
found, which is compared with `equals` in the JVM, then replaced only if the entry still holds those bytes. A
value whose serialization is not unique (a `HashSet` in a `Serializable` object, a
set in another order) therefore compares as in Java, and `compute` and `merge` terminate.
A different value gives `false` without an extra round trip.

Missed sends are replayed from the primary’s memory. If the primary fails before
replication, `ONE` can lose a write. Thresholds do not replace a consensus.
Try `./gradlew demo -Pdemo=consistency`.

## Iteration and batch writes

```java
MapPage<Map.Entry<String, Order>> page = orders.page(null, 500);   // 500 entries at most
while (page.hasNext()) {
    page = orders.page(page.next(), 500);                          // the next page, from where you stopped
}
for (Order o : orders.values()) { … }                              // same read, page by page
orders.putAll(nouvelles);                                          // one request per member (≈ 1 MiB per send)
```

- **By pages.** `entrySet()`, `keySet()`, `values()` and their iterators read the map page by
  page while you iterate over them: 100 entries first, then four times more with each page,
  up to 10,000. `page(curseur, limite)` returns one page at a time and the cursor of the next one
  (`next()`, `null` at the end), an opaque text to pass back as is, even to another member or over
  HTTP. A page can hold fewer entries than the limit and still have a next page (it stops before
  a partition that is not readable yet): only `next() == null` marks the end. Only the current page
  is in memory in the JVM, and each member sends at most one. The member that serves a partition keeps
  the partition’s keys in order while it is read, up to its end or for 10 s without a read: about 40
  bytes of heap per entry, plus the key for an off-heap map. The first page sorts these keys; the next
  ones read only their own entries.
  The order is that of the partitions, then of the bytes of the keys, not that of the keys. An entry
  present from the start to the end of the iteration is read exactly once, even if partitions
  move to another member between two pages; an entry written or removed during the iteration may
  or may not be read. `size()` of a view is `size()` of the map. `describePage(curseur, limite, filtre)`
  does the same with the text rendering of the consoles and keeps only the entries that the filter accepts.
- **`putAll`** groups the entries by partition and by member: one request per member and
  per send of about 1 MiB of keys and values, instead of one per key. Each key is written as by
  `set`: atomic on its own, not the call as a whole, and without reading the old value. On a
  persistent map with `persistenceSync=always`, each copy waits for the disk once per partition and
  per send, not once per entry: prefer `putAll` to a series of `set`. As with
  `set`, a lost response makes the batch be sent again when there is no explicit level: a key already written by the
  first attempt is not written again (no second event), and a late attempt
  does not overwrite a more recent write, including after a change of primary. A key
  whose outcome is uncertain (same cases as `set`) makes the batch throw
  `UnknownOutcomeException`. With a level (`withConsistency`), this exception occurs as soon as a response is
  lost. Some of the entries may have been written.

## Expiration, maximum size and statistics

Each map can have its own settings (`MapConfig`), given in code and identical on all nodes:

```java
LegioConfig config = LegioConfig.builder()
        .map("sessions", MapConfig.builder().maxIdle(Duration.ofMinutes(30)).build())
        .map("cache-*", MapConfig.builder()                  // any map whose name starts with cache-
                .timeToLive(Duration.ofMinutes(5))
                .maxSize(100_000)
                .evictionPolicy(EvictionPolicy.LFU)
                .build())
        .build();

LegioMap<String, Token> tokens = legio.memberMap("tokens");
tokens.put("t-1", token, Duration.ofSeconds(30));       // TTL of this entry
tokens.set("t-2", token, Duration.ofSeconds(30));       // same, without returning the old value
tokens.putIfAbsent("t-3", token, Duration.ofMinutes(1));
MapStats stats = tokens.stats();                          // sum over the cluster; localStats(): this node
```

| Setting | Default | Role |
|---|---|---|
| `timeToLive` | `0` (never) | Lifetime of an entry written without a TTL. Each write without a TTL starts again from this duration |
| `maxIdle` | `0` (never) | An entry neither read nor written for this duration expires |
| `maxSize` | `0` (no limit) | Entries kept as primary by each data member |
| `evictionPolicy` | `LRU` | Entry evicted beyond `maxSize`: `LRU`, `LFU` or your own `EvictionPolicy` |
| `storage` | `HEAP` | `OFF_HEAP`: entries in native memory, outside the heap (module `legio-offheap`; see [Off-heap storage](#off-heap-storage)) |
| `encrypted` | `false` | Encrypts the map in the JVM that writes (see [Encryption](security.md#encryption)) |
| `encryptKeys` | `true` | Encrypted map: stores the HMAC of the keys instead of the keys; `false` leaves them in clear text |
| `store` | none | External storage behind the map (`MapStoreConfig`, see [Map in front of a database](#map-in-front-of-a-database)) |
| `index(attribut, type)` | none | Local index on an attribute of the values, `HASH` (equality) or `SORTED` (equality and ranges), for [queries](#queries); refused on an encrypted map |
| `nearCache(NearCacheConfig)` | none | Local cache of the entries read, in the JVM that reads (see [Near cache](#near-cache)) |
| `minClusterSize` | `0` (no protection) | Data members that a member must see to serve the protected operations of the map ([split-brain protection](cluster.md#split-brain-protection)) |
| `quorumOn` | `WRITES` | Operations protected by `minClusterSize`: `WRITES`, `READS` or `READS_AND_WRITES` |
| `conflictResolver` | `latestWins()` | Rule that decides between two diverging copies of an entry: `ConflictResolver.highest(ordre)`, `merging(fusion)` or your own ([conflicts between copies](cluster.md#conflicts-between-copies)); refused on an encrypted map |

A map name can end with `*` (`"cache-*"`, `"*"` for all maps); the exact name wins, then the
longest pattern. `put(k, v, Duration.ZERO)` writes an entry that never expires, whatever
the TTL of the map. Patterns do not apply to Legio’s reserved maps (name starting
with `__legio`, such as those of files): a `"*"` with a TTL or a maximum size does not erase
files.

- **TTL**: the expiration instant is set by the primary at write time and copied with the entry;
  primary and copies agree, including after the primary fails. Keep the clocks
  synchronized (NTP) well within the smallest TTL in use.
- **Idle time**: reads are tracked by the primary of the key. After a failover (failure,
  departure), the new primary counts the idle time from its takeover: an idle entry can
  then live up to `maxIdle` longer, never shorter.
- An expired entry is invisible at once to all operations (`get`, `size`,
  `putIfAbsent`…); a background purge then frees its memory. On each member, the purge goes round all the entries
  of the maps concerned, 10,000 per second. Above 300,000 entries it speeds up, so that a round still takes
  about 30 seconds (a minute at most when new entries keep pouring in). It never goes over a million entries
  per second: past 30 million entries per member, a round takes longer. The
  [metric](observability.md) `legio_expiry_lag_seconds` gives this time. The purge skips the maps that stay within
  their size limit and have neither an entry that can expire nor a recent removal.
- **Eviction**: approximate, like Redis or Hazelcast. The primary draws 15 entries at random and
  evicts the one that the policy designates. The limit is enforced per partition (`maxSize` divided by the
  number of primary partitions of the member, with a minimum of one entry per partition).
  After a migration, a member can temporarily exceed its limit. The background purge
  gradually applies the same eviction policy, even without a new write.
  Choose a `maxSize` much larger than the number of partitions (271). Reserve eviction for
  caches. If a backup copy misses the eviction notice during a network partition, it may
  still hold the value. On reconnection, the comparison of the copies can bring this
  value back to the primary, even without a new write from the application.
- **Statistics** (`MapStats`): entries (primaries and copies), estimated memory, reads that found a value
  or not, writes, removals, expirations, evictions, processor runs (entry processors),
  events sent to listeners, registered listeners. The counters are kept by the primary
  that executes the operation, since the node started.

### Limits of one entry

An entry can have its own lifetime and its own idle time, and its lifetime can change without the value:

```java
LegioMap<String, Session> sessions = legio.memberMap("sessions");
sessions.put("s-1", session, Duration.ofHours(8), Duration.ofMinutes(20)); // 8 h at most, 20 min without use
sessions.setTtl("s-1", Duration.ofHours(1));                              // now 1 h from now, same value
sessions.setTtl("s-1", Duration.ZERO);                                    // no lifetime any more, still 20 min idle
```

`put`, `set`, `putIfAbsent` and `putChecked` take both durations; `put`, `putIfAbsent` and `setTtl` exist in the
[common contract](#the-same-code-on-a-member-and-on-a-client) too.

| Subject | Rule |
|---|---|
| Two limits | the entry expires at the first one reached |
| Entry or map | what the write gives wins over `MapConfig`, longer or shorter; a write that gives nothing takes the settings of the map again |
| `put` with a lifetime only | the idle time of the map applies |
| Zero | no limit of this kind, whatever the settings of the map |
| Negative or `null` | `IllegalArgumentException` or `NullPointerException`, before anything is sent |
| Less than 1 ms | rounded up to 1 ms |
| `putIfAbsent` refused | the present entry keeps its two limits, and nothing is renewed |

**What renews the idle time.** Every write does, `setTtl` included, and the reads of a key: `get`, `getAll` and
`containsKey`, at any consistency level. Iterations, pages, queries, `size`, refused conditional writes and
processors that write nothing do not. Neither does a read answered by a [near cache](#near-cache): its copy
lives at most the idle time, then the next read reaches the primary. No read is sent to the backups.

**`setTtl(key, duration)`.** The lifetime counts from the call, not from the last write.

- It runs on the primary in one step: `true` if the entry was there. If it is absent, removed or already
  expired, `false` and nothing changes: `setTtl` never brings an entry back.
- The value stays, whatever its type, and so does the idle time of the entry.
- Listeners receive no event, then `EXPIRED` when the entry expires. The external store is not written to, and
  `MapStats` counts no write. A key that only the store holds is loaded first, as by `get`.
- Near caches drop their copy when the entry expires sooner. With `invalidateOnChange(false)`, a copy can
  outlive the new limit until its own ends.
- For the copies, the journal and the conflicts between copies, it is a write like any other. The caller does not
  send the value, but the primary sends it to the backups and writes it to the journal of a persistent map.
- After an `UnknownOutcomeException`, call again: the lifetime then counts from the second call.

**Copies and restarts.** The backups, the journal and the backup files hold both limits with the entry. The
lifetime keeps running during a stop. The idle time counts again from the restart, as after a failover.

**Memory.** An entry without any limit costs nothing more. With one or two limits, it is the cost of
an entry with a lifetime: about 32 bytes on the heap, and nothing more off the heap.

### Time to live in a replicated map

A [replicated map](../REFERENCE.md#distributed-structures) also accepts a lifetime per entry. It has no
`MapConfig`: without a duration, an entry never expires.

```java
ReplicatedMap<String, Rate> rates = legio.memberReplicatedMap("rates");
rates.put("EUR/USD", rate, Duration.ofSeconds(30));     // gone from every member in 30 s
rates.put("EUR/USD", newer, Duration.ofSeconds(30));    // a new deadline, 30 s after this write
rates.put("EUR/USD", fixed);                            // no more deadline
rates.putChecked("EUR/GBP", other, Rate.class, Duration.ofMinutes(5));
```

| Duration | Effect |
|---|---|
| `Duration.ZERO` | The entry never expires, as with `put(k, v)` |
| Less than a millisecond | Counts as one millisecond |
| Negative | `IllegalArgumentException`, nothing is written |

- **Deadline.** The date of the write plus the duration, fixed by the member that writes. The entry carries it
  to every member: one that joins or reconnects applies what is left of the lifetime, never a new one.
- **Rewrite.** The latest write decides both the value and the deadline. Any write without a duration makes the
  entry permanent: `put(k, v)`, but also `replace`, `compute`, `merge` or `Entry.setValue`.
- **Clocks.** Each member compares the deadline to its own clock. If two clocks are one second apart, the entry
  disappears one second apart. Keep the clocks synchronized (NTP) well within the smallest TTL in use: a
  rewrite made after the expiration on a member further behind than the TTL could lose.
- **Expiration and concurrent rewrite.** An expiration is not a write: it never erases a later write, on
  whichever side of a network cut that write was made. An expired value never comes back, even from a
  member cut off for a long time or stopped with old data.
- **Notification.** A [listener](#listen-to-a-replicated-map) receives `EXPIRED` on each member, once.
- **Memory.** An expired entry is invisible at once to every read. Within about a second, a sweep that only looks at the
  due entries frees its value. A small marker stays for 11 minutes, then nothing is left of the key. If the
  key once held a value without a TTL, the marker stays, as after a removal: a member still cut off could otherwise bring that value back.
- **Long cuts.** If two sides of a cut longer than 10 minutes write the same key, one of them without a TTL and the other, later,
  with a TTL that has expired since, the value without a TTL can appear when the cut heals.
- **Remote access.** A TTL is only available on a member, in Java. The HTTP routes `/replicated` ignore `?ttl=`, and the
  `replicatedMap` view of Nuntius has no write with a duration. Both see an entry disappear at its deadline, and
  their `put` makes it permanent.

## Type-checked writes

A map shared by several applications or languages can hold, for the same key, a
value of another type than the one the caller handles. `putChecked`, `replaceChecked` and
`removeChecked` write only if the value in place is of the given type:

```java
LegioMap<String, String> labels = legio.memberMap("labels");
labels.putChecked("k", "texte", String.class);                       // ClassCastException if "k" holds 42
labels.putChecked("k", "texte", String.class, Duration.ofMinutes(5)); // with a TTL, never null
labels.replaceChecked("k", "autre", String.class);                   // null if the key is absent
labels.removeChecked("k", String.class);
```

- **Atomicity.** The value is read on the primary (never in the [near cache](#near-cache)),
  checked in the JVM, then the write is applied only if the entry still holds exactly
  the checked bytes. If another write comes in between the two, the new value is checked in
  its turn, at most 100 times; beyond that, `LegioException` and nothing is written.
- **Refusal.** `ClassCastException`, without writing anything, when the value in place is of another type
  or cannot be read in this JVM (missing class, Java serialization disabled).
- **Cost.** One more round trip than a `put` to modify an existing value.
- `ReplicatedMap` has `putChecked`, with or without a TTL, and `removeChecked`, checked on the local copy.

The text routes of the server (`/maps`, `/map-ops`, `/replicated`) and the consoles use them with
`String.class` (see [`legio-server`](../../legio-server/README.md)).

## Map in front of a database

A map can be backed by an external storage (database, service) through two interfaces of
`io.fginc.legio.spi`, with no dependency: `MapLoader<K, V>` (`load`, `loadAll`, `loadAllKeys`) to read
what the map does not have, and `MapStore<K, V>` (`store`, `delete`, `storeAll`, `deleteAll`) to
send the writes back to it. The `mapstore` demo gives a JDBC implementation of it (`JdbcMapStore`) on H2.

```java
LegioConfig config = LegioConfig.builder()
        .map("accounts", MapConfig.builder()
                .store(MapStoreConfig.builder(new AccountsTable(dataSource)).build())   // write-through
                .build())
        .map("visits", MapConfig.builder()
                .store(MapStoreConfig.builder(new VisitsTable(dataSource))
                        .writeDelay(Duration.ofSeconds(2))                              // write-behind
                        .writeBatchSize(500)
                        .build())
                .build())
        .build();
accounts.get("alice");      // absent from memory: loaded from the table on its primary
accounts.loadAll();         // loads all the keys of loadAllKeys(), in batches, on their primaries
```

| Setting (`MapStoreConfig`) | Default | Role |
|---|---|---|
| `builder(impl)` | — | A `MapLoader` (read only) or a `MapStore` (writes too), present on each data member |
| `writeDelay` | `0` | `0`: immediate write (write-through); positive: deferred write (write-behind) of at least this delay |
| `writeBatchSize` | `500` | Entries at most per `storeAll` / `deleteAll` call in deferred writing |

- **Where.** The storage is called by the **primary** of the key, never by the calling JVM: its
  class must be on each data member, with the same configuration. It receives the keys and
  values of the application (an affinity key as is).
- **Read on demand (read-through).** An operation that finds no live value in
  memory (never read, removed, expired, evicted) and that needs the current value (all of them
  except `set`, `putTransient` and `evict`) calls `load` outside the partition lock, then keeps the value as an entry
  (TTL of the map), copied to the backups, with no event and without writing it back to the storage. If
  the memory changed during the load, it starts again. An absence is not remembered: reading
  a nonexistent key again calls `load` again. A batch (`executeOnKeys`, `loadAll`) loads its missing
  keys with a single `loadAll` per partition. A failed load makes the operation fail.
  If the key and the loaded value together exceed the size limit of an entry, the map
  refuses the load and does not keep this value.
- **Immediate write (write-through, `writeDelay` at 0).** The primary calls `store` or `delete`
  under the partition lock, after it has checked the size of the entry and before any change in
  memory. An entry that is too large is therefore refused without modifying the external storage. If
  the storage throws an exception, the map does not change, no event is sent, and the call fails
  with the message of the storage and is not replayed. An acknowledged write has therefore reached the
  storage. Every operation of the partition waits for the call. Keep the storage fast or
  choose deferred writing.

    **A write refused for lack of space may already be in the database.** If `store` succeeds and
    the primary then cannot keep the new entry in memory, the call fails and the database keeps
    the written value. A failure after `store` can also leave the database ahead. Once space is
    available, a read that does not find the key in memory can load this value. So check
    the database before you retry an operation that depends on the previous value.

- **Deferred write (write-behind).** The write completes in memory at once and the key
  enters the queue of its partition with its new value; a later write of the same
  key replaces the pending value and keeps its place (coalescing). Each member stores the keys
  of which it is primary at least `writeDelay` after their first pending write, the
  oldest first, in batches of `writeBatchSize`. A failed batch stays in the queue and is sent again after
  `writeDelay`, doubled at each failure up to one minute. A key that has a pending write
  is never loaded: its pending value is the current value.
- **A deferred write that is refused.** The primary puts the write in the queue first, then keeps the
  value in the map. If either has no room or its disk fails, the call fails and nothing changed: the value is
  not readable, no event is sent and the storage does not receive it. A disk that fails between the two
  can leave the write in the queue alone: the call then throws an `UnknownOutcomeException`, and the
  storage can receive the value. Read the key before you try again.
- **Guarantees of deferred writing.** The queue is an ordinary map,
  `__legio.mapstore/<map>`, with the same keys: it is written under the same lock as the value,
  copied to the backups with each write, moved by migrations and compared by
  anti-entropy. A pending write therefore survives whatever the value itself survives
  (failure of the primary, departure, rebalancing). **At least once** (a batch that is replayed, or written again by
  a new primary after a failure, can arrive twice: `store` must be an upsert,
  `delete` of an absent key must have no effect) and **in order per key**; the storage ends up with the
  last value of each key. A clean shutdown waits for the end of a batch in progress (at most
  `operationTimeout`) then stores the whole queue of its partitions. A batch that completes after its
  partition has changed primary (rebalancing) may have arrived after the more recent value written
  by the new primary: the member then asks the current primary to put the
  current value of these keys back in the queue, and the storage receives it again. This never stores a
  value written by `putTransient`, and never deletes a key that was only evicted, expired or cleared. A map
  protected by `minClusterSize` keeps its queue on a member without quorum ([split-brain
  protection](cluster.md#split-brain-protection)). Each member keeps in memory, per partition it serves, the order
  of the due times of the queue: a pass (every 100 ms) reads only the keys that are due, not the
  markers of the keys already stored. Limits:
  a call still in progress on a member that **failed** can arrive after the new write of the
  next primary; the console shows the queue (`__legio.mapstore/<map>`, one entry per pending
  key).
- **Expiration, eviction, `clear()`** only remove from memory, never from the storage; a later
  access reloads the key.
- **Processors, listeners.** A processor (`executeOnKey`) sees the loaded value, and its write
  goes to the storage like a `put`. Listeners receive the writes, not the loads.
- **Encrypted map.** The members do not have the encryption keys: the storage receives the stored
  bytes, `byte[]` for the key (HMAC, or serialized key if the keys stay in clear text) and `byte[]`
  for the sealed value, and must return exactly these bytes. The database never sees clear text.
  Set `encrypted(true)` in the `MapConfig` of this map on each data member.

### Act on the memory or on the storage alone

```java
LegioMap<String, Long> visits = legio.map("visits", Codec.TEXT, Codec.LONG);

visits.put("home", 42L);                      // in memory, queued for the database
visits.evict("home");                         // out of memory; the queued write is kept
visits.get("home");                           // 42
visits.putTransient("today", 7L);             // in memory only: the database never sees it
visits.flush();                               // the database now has every write confirmed so far
visits.loadAll(Set.of("home", "news"), true); // reads these keys again after a change in the database
```

| Operation | Memory | Storage | Event | Without storage |
|---|---|---|---|---|
| `evict(key)` | removes the entry, `true` if it was there | nothing | `EVICTED` | the value is lost |
| `evictAll()` | removes every entry | nothing | one `EVICTED` per entry | the values are lost |
| `putTransient(key, value)`, with a lifetime or not | writes the value | neither read nor written | `ADDED` or `UPDATED` | a `put` |
| `flush()` | nothing | receives the writes still queued | none | returns at once |
| `loadAll(keys, false)` | adds the absent keys | read | none | fails |
| `loadAll(keys, true)` | adds the absent keys, replaces the others | read | `UPDATED` for a value that differs | fails |

`evict`, `evictAll` and `putTransient` also apply to the backups, to the near caches and to the disk journal of a
persistent map. They exist on `memberMap` too, with `putTransientChecked`.

- **A queued write is never lost.** `evict`, `evictAll` and `putTransient` leave the queue as it is. After
  an eviction, a read gives the queued value, not the older one of the storage. A key removed but not yet
  deleted from the storage stays absent.
- **`evictAll` or `clear`.** Both empty the memory only. `evictAll` runs entry by entry on the primaries: one event and
  one eviction counted for each. `clear` is faster and gives no event. An entry written during
  the call may stay.
- **A transient value** is copied, persisted and expired like any other. An ordinary write of the key is
  stored as usual, and so is a value that a processor computes from it. `setTtl` keeps it out of
  the storage. Once it is evicted or expired, a read loads the value of the storage. If a [conflict
  resolver](cluster.md#conflicts-between-copies) merges two copies and the later one is transient, the merged value is not stored.
- **What `flush` guarantees.** When it returns, the storage has accepted every write that a member or a client
  saw succeed before the call, or a later value of the same key. A write made during the call may still
  wait. The members store at the same time, each one the partitions it is primary for, in batches of
  `writeBatchSize`, without waiting for `writeDelay`. If a primary leaves meanwhile, the next one goes on with the
  copy of the queue. In immediate writing nothing waits, and the call returns at once.
- **When `flush` fails.** It throws a `LegioException` if the storage refuses a batch, or if some partitions
  confirm nothing during `operationTimeout`: a silent storage, a member without quorum. Part of the writes may
  be stored. The others stay queued and are sent again as usual. Calling again is safe.
- **How long `flush` lasts.** As long as the storage takes: it has no other limit while it makes progress. Give a
  timeout to the calls of your `MapStore`. For the partitions of the calling member, they run on the
  calling thread.
- **Limit of `flush`.** If a primary changes, a call that the former primary still has in progress may end after `flush`
  returned, and put an older value back for its keys. The new primary then stores its current value again. It cannot
  do so for an entry already stored, then evicted or expired: the older value stays.
- **`loadAll(keys, replaceExisting)`** never replaces a value written while the storage is read, nor one still
  queued: they are newer. A key that the storage does not have keeps its value in memory. A value equal to
  the one in memory changes nothing, not even its lifetime. The call answers how many of the keys the map holds in the
  end. A failure can leave part of the keys loaded. `loadAll()` still loads the absent keys of `loadAllKeys()`.
- **Sizes.** The common contract accepts 64 keys per `loadAll`; `memberMap` has no limit.
- **Rights of a client.** `evict`, `putTransient` and `loadAll` need the right to write to the map. `evictAll` and
  `flush` need the operator, like `clear`. The server answers a failed `flush` with HTTP 503 and writes the cause in
  its log only.

## Persistent maps

For an embedded member, add [`io.fginc.legio:legio-persistence`](../../legio-persistence/README.md)
on each data member. The server and the console already include it.

On a POSIX file system, Legio creates the new storage directories with permissions
`0700` and their files with permissions `0600`, subject to the restrictions of the system.
This covers the logs and snapshots of maps and of Raft, the blocks and the backups, the
shuffle files of datasets that spill to disk, and the identity of the node (`node.id`, its
lock and their folder). The files that you ask Legio to write (`FileStreamSink`, CSV and
Parquet sinks, downloads) keep the usual permissions, according to the umask.
Existing paths keep their permissions. During an upgrade, check their permissions
and use the same account to access the data, or transfer its ownership.

A persistent map survives the stop of its nodes, even an abrupt one (`kill -9`, power failure). The
choice is made map by map, on each data member:

```java
LegioConfig.builder()
        .persistentMaps("orders", "audit-*")                    // LEGIO_PERSISTENT_MAPS
        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)    // LEGIO_PERSISTENCE_SYNC
        .mapConfig("invoices", MapConfig.builder().persistent(true).build())
        .build();
```

Each data member writes the copies it holds (primaries and backups) to
`<data dir>/maps`: one log per partition, where each change is appended (with a CRC32C
checksum) before it is applied in memory, then a snapshot of the partition when the
log exceeds `persistenceLogBytes`; the snapshot replaces the logs it covers. If a
snapshot cannot be written (disk full), the next one of the partition waits 1 s, then twice
as long after each failure, up to 1 min. At
startup, the node reads snapshots and logs back before it joins the cluster.

- **Guarantees according to `persistenceSync`.** `always`: a confirmed write is on the disk of
  each of its copies; a power failure loses none. The writes of a partition that arrive during an
  `fsync` share the next one, so the rate grows with the number of writers. Reading one entry (`get`,
  `getAll`, `containsKey`, the answer of a conditional write) waits for the `fsync` of its last change:
  it never shows a value that a power failure of the primary could take back. What goes through a whole
  map (`values`, pages, queries, `size`) and the listeners do not wait: they may show a write a
  few milliseconds before it is on disk. `interval` (default): the operating system
  receives the write at once, except during the periodic `fsync` of the log of its partition, when
  it waits in memory so as not to block the writer and leaves as soon as the `fsync` ends; a
  `kill -9` therefore loses only the writes made during this `fsync` (a few milliseconds). A
  power failure can lose the writes of the last `persistenceSyncInterval` (100 ms) plus
  the duration of one `fsync`. `none`: the operating system alone decides; a power failure can lose everything
  since the last snapshot, never the snapshot itself (it is synced before its
  logs are deleted).
- **Failed disk.** If an `fsync` fails, the member no longer trusts its logs: it
  refuses every write of the persistent maps (a `Refused` error that quotes the cause) until it
  restarts, and logs it at `ERROR`. Reads continue. A write refused this way
  does not come back at restart. In `always` mode, the writes that were waiting for the failed `fsync`
  are not confirmed: each caller receives an `UnknownOutcomeException`, or the partial failure of its
  `putAll`. They stay in the memory of the member, which refuses to read these entries one by one
  until it restarts; a listing or a listener may show them. The redundancy status covers whole partitions.
  As long as the member refuses these writes, its copies no longer count as active
  in `clusterInfo()`, even if the disk has space again. The partitions concerned
  keep the cluster in `AT_RISK`. The first synchronization error keeps its
  stack trace. If the refusals continue, the logs emit at most one reminder per minute.
  Check the disk, restart the member concerned and wait for the return to `SAFE`
  before you stop the next one.
- **Truncated end of log, damaged bytes.** A record cut off at the end of a log (interruption
  during the write) is ignored. A damaged record elsewhere stops the read-back of its
  partition at that point. The member reports the affected partitions. The storage tries to
  move the damaged log and the following ones to `maps/corrupt/`. If the move fails,
  it tries to delete the file. Read the warnings to learn the path of
  each moved file, the successful deletions and the failures of both operations.
  If the cleanup remains impossible, the startup can fail. After recovery, the other
  available copies complete the data during catch-up.
- **Restart of a node.** The member records its first sign of life on disk before
  it serves writes, even if the process stops before the first periodic update.
  At restart, it finds its copies again and catches up with the other members (the last
  write wins). If the cluster ran without it for longer than `tombstoneTtl` (10 min by
  default), it does not serve its copies again: the
  removals made during its absence could have been forgotten by the others, and its entries
  would come back. It deletes them if the other members hold them for sure, otherwise it
  [sets them aside](#copies-set-aside). Until it has decided, it neither gives nor receives any copy. `clear()` of a
  persistent map leaves one tombstone per entry, like `remove`: a member that was absent
  during the `clear()` and came back within the delay does not bring the entries back.
- **Shutdown of the whole cluster.** Each member notes on disk the data members it
  runs with (its “baseline”; a dead member stays in it for one minute, a clean departure leaves it at
  once). At restart, however long the shutdown lasted, it waits for these members without
  owning any partition: as long as none has come back, no map is served, and the persistent
  maps are served only once all have come back. Each copy then pulls those of all the
  members, owners or not, before the first read: when all come back within
  `persistenceRecoveryTimeout`, a read never returns a version
  older than a confirmed write, even if the first member to come back is the one that
  stopped first. A member whose data is more than `tombstoneTtl` behind the most
  recent of the others [sets it aside](#copies-set-aside), whether those are still waiting or already ready to serve. For `tombstoneTtl` after the recovery, the tombstones
  of the persistent maps are not purged, to give all the copies time to converge.
- **Replaced machine.** After a shutdown of the whole cluster, a member with an empty data directory
  can start with the others. Give it the same `nodeId` as the old one, otherwise the others wait for
  the old one until `persistenceRecoveryTimeout`. It stops serving the persistent maps as soon as it
  sees a member that is reading its data back, then receives the copies from it. Started alone, it cannot know
  that others have data: it serves empty maps. So do not open the application until the
  others are there, and start them within five minutes. The clocks of the machines must be
  on time.
- **Absent members.** After `persistenceRecoveryTimeout` (5 min, `LEGIO_PERSISTENCE_RECOVERY_TIMEOUT_MS`),
  the members present serve without the absent ones. The partitions whose copies were all on
  absent members, or on machines that came back with an empty disk, are lost. All the members then
  refuse them: their operations fail with a message that names the members that held them. The
  refusal survives the restart of the members. It ends on its own as soon as one of these holders comes back with its
  disk: it keeps its copies, even old ones, and the others take them before they serve these
  partitions. Otherwise an operator accepts the loss, on any member that keeps persistent
  maps: `legio.acceptDataLoss()` or `POST /cluster/persistence/accept-loss`; they
  start again empty. A backup is refused as long as lost partitions remain. `legio.persistence()` and `GET /cluster/persistence` give the stage (`RECOVERING`,
  `WAITING`, `SERVING`), the expected members, the lost partitions and the deadline.
- **Last member to stop.** Start it first, or within `persistenceRecoveryTimeout` after the others. It may
  have confirmed writes alone. Without it, the others serve older values and do not know that writes
  are missing: no partition is lost, since each has a copy. If it comes back after they have served for less
  than `tombstoneTtl`, its writes are merged again. Beyond that, its copies are [set aside](#copies-set-aside).
- **Backup and restore.** In embedded mode, add [`legio-backup`](../../legio-backup/README.md)
  to the member that starts the operation. The server and the console already include it.
  `legio.backupMaps(dir)` writes a consistent copy of all the
  persistent maps of the cluster to a new or empty folder of the member that calls it: the cluster
  goes `PASSIVE` for the duration of the copy (writes are refused), then returns to its state; the
  backup contains all the writes confirmed before it and none after. If the member that
  runs the backup dies, leaves the cluster or restarts during the copy, the other members put
  the cluster back in its previous state. Only one backup at a time: a second one, started from
  another member, is refused. The deferred-write queues (`MapStore` in write-behind) are neither
  backed up nor restored: a write still pending at the time of the backup is in
  the backed-up map, but a restore does not send it again to the external database. One file per
  partition (records checked by CRC32C), then a manifest written last.
  If a primary is still synchronizing or its copy is incomplete,
  the backup fails without publishing a manifest. Wait for the end of the migration and start again
  in an empty folder.
  The restore checks all the files before the first write. Keep the folder intact
  during the two reads. A failure during the second read or the send can leave
  partially restored data. The message indicates the confirmed partitions and those that may
  have been applied. After you fix the cause, run the restore again.
  `legio.restoreMaps(dir)` merges the backup into a cluster with the same number of partitions,
  like a migration: in an empty cluster, the maps become what the backup contains again;
  in a running cluster, an entry written since then keeps its more recent version, and an entry
  removed since then (`remove`, `clear()`) stays removed as long as its tombstone is
  kept, that is `tombstoneTtl`. Beyond that, the tombstone is purged and the restore brings back the version
  of the backup. To get a backup back exactly, restore into a new cluster.
  Before any write, the restore checks that each map of the manifest is persistent on
  the target. A single incompatible map makes the whole restore fail. To import
  these maps in memory only on purpose, use in Java
  `legio.restoreMaps(dir, RestoreMode.ALLOW_VOLATILE_MAPS)`. These maps will be lost after a
  full restart and excluded from the next backup.
  To include SQL definitions in the [archive](../../legio-backup/README.md#sql-catalog),
  enable `--jdbc-persistent-catalog` and persist each managed table with `--persistent-maps` on both clusters.
  The SQL provider verifies definitions before merging rows and publishes the catalogue after data acknowledgements.
  JDBC permissions and credentials stay local to the destination.
  By name, under `LEGIO_BACKUP_DIR`: `legio.backupMaps("nightly")`, `POST
  /cluster/persistence/backup?name=nightly` (default name `backup-<heure UTC>`), `POST
  /cluster/persistence/restore?name=nightly`, `legio backup nightly`, `legio restore nightly`;
  in the console, `backup <directory>` and `restore <directory>`. An encrypted map is backed up
  sealed: restoring it requires the same keys.
- **Monitoring.** `GET /cluster/persistence` and the `persistence` command of the console also give the
  log of the member: bytes of log and of snapshots, `fsync` (count, total and
  longest duration), snapshots written and date of the last one, entries read back at startup and duration. `/metrics`
  exposes them as `legio_persistence_*` (`phase`, `lost_partitions`, `log_bytes`, `snapshot_bytes`,
  `syncs_total`, `sync_seconds_total`, `sync_max_seconds`, `snapshots_total`,
  `last_snapshot_timestamp_seconds`, `recovery_seconds`).
- **Conflict rules.** The copies converge through the same merges as migrations: a map
  that has its [`ConflictResolver`](cluster.md#conflicts-between-copies) sees it called on the concurrent versions.
- **Expiration, eviction.** An entry keeps its absolute expiration time; `maxIdle` starts again from the
  restart (reads are not logged). The local log records the expirations
  and the evictions. The member that recorded an eviction discards the key when it reads the log back.
  Another copy that missed the eviction can still bring it back after a network partition.
- **Indexes, listeners, near cache.** Indexes are rebuilt at the first query; the read-back
  triggers no listener.
- **Map in front of a database, encrypted map.** The deferred-write queue of a persistent map
  (`__legio.mapstore/<map>`) is persistent with it. An encrypted map is written sealed: the
  disk never sees clear text.
- **Internal maps.** Patterns never designate the `__legio.*` maps; the metadata of
  files therefore stays in memory.

### Copies set aside

A member that comes back too late does not serve the copies of its disk again. Two rules decide what becomes of them.

- **Nothing removed comes back on its own.** The member starts again from the copies of the others.
- **A confirmed write is not destroyed for lack of proof.** The member deletes its copies only if, for each
  partition, a member it still ran with holds a copy and has served without interruption since. This is the
  case of a single machine that is down for a while in a cluster that goes on.

In every other case, the member moves its copies to `<data dir>/maps/set-aside/<UTC time>/`. Examples: it was the
last one alive before a full shutdown, the members that serve have restarted since, every holder of a partition
was down, `backupCount` is 0, or a network cut isolated it more than a minute before it died. It logs an `ERROR` that gives
the directory, then a warning at each start as long as the directory exists.

Legio never deletes this directory, and never reads it back. It takes as much space as the copies did: plan for it
on the volume. If the disk refuses to create it, the member does not start and deletes nothing. To check
the writes and merge them into the cluster, follow the
[recovery guide](../guides/persistence.md#recover-copies-set-aside). Then delete the directory.

One case is not covered: a member isolated by the network for less than a minute before it dies. Its copies are
deleted if it comes back after `tombstoneTtl`, with the writes that it confirmed alone during this minute.

### Write rates

Measurements on an Apple M4 Pro (3 nodes in one JVM, one backup copy, 100-byte values):

| `persistenceSync` | 1 client | 16 clients |
|---|---|---|
| non-persistent map | 7,200 writes/s | 70,700/s |
| `none` | 6,000/s | 62,700/s |
| `interval` | 1,000/s, p99 18 ms | 50,700/s, p99 0.5 ms |
| `always` | 92/s, p50 9 ms | 275/s, p50 51 ms |

On macOS, `fsync` also flushes the cache of the disk (`F_FULLFSYNC`, 4 to 12 ms) and blocks the writes
to the same file during that time. In `interval` mode, the writes of a partition whose log is
in the middle of an `fsync` therefore wait in memory instead of blocking (the `interval` row of the table
dates from before that): at the level of the log alone (one member, 271 partitions, 100-byte values,
busy shared machine), `interval` goes from 2,900–8,900 writes/s to 31,000–36,000 for one
client, and from 36,000–57,000 to 126,000–345,000 for 16, as much as `none` or more. Read-back at startup: one million entries (154 MB) in 1 s.

## Off-heap storage

The [`legio-offheap`](../../legio-offheap/README.md) module (Foreign Function & Memory API)
keeps the entries of the chosen maps in native memory: the garbage collector no longer sees them, and a
member holds gigabytes of entries with a small heap. Add the module (`io.fginc.legio:legio-offheap`,
already in `legio-server` and its image), then name the maps, map by map:

```java
LegioConfig.builder()
        .map("sessions", MapConfig.builder()
                .storage(MapConfig.Storage.OFF_HEAP)       // off-heap
                .maxSize(5_000_000)                        // evicts at the limit instead of refusing
                .build())
        .offHeapMaps("cache-*")                            // LEGIO_OFFHEAP_MAPS
        .offHeapMaxBytes(4L << 30)                         // LEGIO_OFFHEAP_MAX_BYTES: 4 GiB per member
        .build();
```

The other maps stay in the heap. The core finds the store through `ServiceLoader`; without the module, a
node that is asked for off-heap maps refuses to start and says what is missing.
Give the same setting to all data members. Reads copy the value into the heap,
as usual; what needs only the keys (`size()`, `localKeySet()`, `clear()`) copies no value. An off-heap map can also be [persistent](#persistent-maps).

**Limit.** `LEGIO_OFFHEAP_MAX_BYTES` bounds the native memory of these maps on a member (primary
and backup copies). **By default there is no limit**: this memory is not in the heap,
`-Xmx` does not bound it, and only the memory of the machine or of the container stops it (the process is
then killed). Set it, and leave room for it next to the heap (in Kubernetes, see
`offHeap.maxBytes` of the [chart](../../charts/legio/README.md#off-heap-maps)). Past 7/8 of the limit, each
write to a map that has a `maxSize` evicts two entries of its partition; at the limit, it
evicts in its partition until it finds the room. A map without a `maxSize` then refuses the write
(`LegioException`: “Off-heap store full … give *map* a maxSize … or raise LEGIO_OFFHEAP_MAX_BYTES”);
a removal always goes through. `ClusterInfo` (`OFF-HEAP` table), `/info`, the web console (“Hors tas” (Off-heap) card)
and the metrics `legio_offheap_used_bytes`, `legio_offheap_reserved_bytes`, `legio_offheap_max_bytes`
show the memory of each member. Demo: `./gradlew :legio-examples:run -Pdemo=offheap`.

**Persistence and refusal.** When an off-heap map is persistent, the member reserves the space
before it logs the new value. An attempt refused for lack of space is therefore not
replayed at restart. If the member must evict an entry before it retries, the eviction is
logged before the new value. The [write-through MapStore](#map-in-front-of-a-database)
always writes to the database before the local storage.

**Recovery of an old log.** The versions that logged before they reserved the memory
may have recorded a refused value without distinguishing it from an accepted write. The upgrade
cannot identify these records afterwards. If a member has refused an off-heap
write on a persistent map, proceed as follows before you put it back in service.

1. With the member stopped, keep a full copy of its data directory, and of its persistence
   directory if that one is separate.
2. Check the keys concerned on a copy isolated from the cluster and from its clients, against the
   writes confirmed by the application. Raising the limit can allow the startup while
   making a refused value visible.
3. If there is a difference, restore a verified [backup](#persistent-maps) into an empty cluster with the
   same number of partitions. A restore by merge can keep a rejected value that has
   a more recent version. Replay the writes confirmed since this backup. Without a reliable
   source, keep the member isolated for reconciliation. Do not truncate the log, which can also
   contain later valid writes.

Measured on 10 million entries (128-byte values): 4 MiB of heap instead of 3 GB, 235 bytes
per entry instead of 319, and over 30 s of reads and writes, pauses of at most 12 ms
(0.1 s in total) instead of 300 ms (3 s in total), for a throughput of the same order. The node returns the
memory when it stops. `OffHeapPartitionStore` can still be used on its own, as the `partitionStore` of all
the maps of a node.

## Processing on the primary (entry processors)

An `EntryProcessor` is code sent to the primary of the key, which reads and modifies the entry in place,
under the lock of its partition: an atomic read-modify-write in a single round trip,
with no compare-and-set loop and no value that travels there and back.

```java
LegioMap<String, Integer> stock = legio.memberMap("stock");
int left = stock.executeOnKey("apples", entry -> {
    int n = entry.exists() ? entry.value() : 0;
    if (n == 0) throw new IllegalStateException("plus de pommes");  // nothing is written, the exception comes back here
    entry.setValue(n - 1);                                          // kept on return, then copied to the backups
    return n - 1;                                                   // returned to the caller
});
Map<String, Integer> some = stock.executeOnKeys(Set.of("pears", "plums"), processor);  // one request per member
Map<String, Integer> all = stock.executeOnEntries(processor);                          // each entry, on its primary
```

- **Where.** On the primary, with the partition lock held: no other write of the partition gets in
  between the read and the write. Keep the processor short; it must neither wait nor call the
  cluster (no map operation inside it). The backups receive the **written value**, with
  the epoch of the primary, never the processor. The consistency level of the map (`withConsistency`)
  applies as for a `put`: `QUORUM` and `ALL` reconcile the copies before the processor runs and
  wait for their acknowledgments after it.
- **Code.** Like a task (`Mandatum`): Java serialization, captured variables included. The
  primary deserializes the processor, the key and the value: their classes must be on its
  classpath, or come from a deployed application (`legio.applications().processor("billing-v1", p)`).
  A deployed processor requires `legio-compute` on each potential primary.
  The result comes back through the configured serializer.
- **Failures.** An exception from the processor writes nothing and is rethrown in the caller (a
  checked exception wrapped in a `LegioException`). `executeOnKey` runs the processor at
  most once: if its response is lost (primary failed after it applied it, or silent for
  `callTimeout`), the caller throws an `UnknownOutcomeException` instead of running it again.
  `executeOnKeys` and `executeOnEntries` do not run it again either: each member processes its share for at most a
  quarter of `callTimeout`, returns what is done, and the rest starts again at once, from the key where
  it stopped (a batch of several million entries therefore does not make the call expire). A
  member that received its share and does not answer makes the call throw an `UnknownOutcomeException`; only a
  share that could not be sent is sent again.
- **Several keys.** `executeOnKeys` processes each key, present or not, atomically for that key
  alone; `executeOnEntries` visits each partition once on its current primary (an entry
  removed before its turn is skipped, an entry added during the iteration may or may not be visited). The
  `null` results are not in the returned map. If the processor fails on some keys, the
  others keep their changes and the method throws a `LegioException` (first cause, the
  following ones as `suppressed`).
- **Encrypted map**: refused before anything is sent, the members do not have the key.
- `MapStats.processorRuns()` counts the processors run by each primary (web console:
  “Traitements” (Processors) card).

### Entries that match a predicate

`removeAll(predicate)` and `executeOnEntries(processor, predicate)` act on the entries that match, found by
the members that hold them. No key comes to the caller to choose them.

```java
// on a member: Java predicate and processor, results of the processor by key
LegioMap<String, Order> orders = legio.memberMap("orders");
long removed = orders.removeAll(Predicates.equal("status", "closed"));
Map<String, Long> totals = orders.executeOnEntries(processor, Predicates.equal("status", "paid"));

// everywhere, Nuntius included: text, and the number of entries
io.fginc.legio.api.LegioMap<String, String> states = legio.map("states");
long blocked = states.removeAll(new MapPredicate("this = 'blocked'"));
long closed = states.executeOnEntries(new Compute.Processor(Compute.Mutation.SET, "closed"), new MapPredicate("this = 'paid'"));
```

- **Atomicity.** Per key, never for the whole call. The primary chooses an entry, then tests the
  predicate again under the lock of the partition, right before the change: an entry that another write
  changed in between is left alone if it no longer matches. The predicate therefore runs up to twice per entry
  and must be a pure and fast function of the entry.
- **Which entries.** An entry present during the whole call is examined once, even if its partition
  changes member meanwhile. One that is added, or starts to match, during the call may or may not be handled.
  Only the live entries in memory count: a key that only the [external store](#map-in-front-of-a-database)
  holds is neither loaded nor removed.
- **Index.** A condition of `Predicates`, or a `MapPredicate`, uses the [indexes](#queries) of the map as a
  query does. Without a usable index, each member scans the entries it is primary for.
- **Same effects as one key at a time.** Listeners, near caches, external store, backups, lifetimes,
  statistics and consistency level: as `remove` and `executeOnKey`. Testing an entry does not renew its idle time.
- **Failures.** An exception of the predicate or of the processor leaves its entry unchanged; the others
  go on, then the call throws a `LegioException` with the number of entries and the first causes. If the call
  stops after it changed something, or may have, it throws an `UnknownOutcomeException`: a member did not
  answer, the store refused a write, not enough copies answered. Any other exception means that nothing changed.
- **Never run twice.** A request that a member may have received is not sent again. After an
  `UnknownOutcomeException`, calling `removeAll` again is safe. Calling `executeOnEntries` again runs the processor again
  on the entries that still match: choose a predicate that the change makes false, such as `status = 'paid'` above.
- **Memory and size.** A member holds at most 10,000 keys and about 1 MiB of values at a time per call.
  It answers after a quarter of `callTimeout` or 1 MiB of results, one entry more at most, and the rest starts
  again from there. The caller of the Java form holds every non-`null` result: return `null` when there is nothing
  to know. The common form only returns a number.
- **What a client may send.** Text, never code: a `MapPredicate` of 4,096 characters and 32 comparisons at
  most, and the processors `SET`, `APPEND` and `REMOVE` of `Compute.Processor`. Java predicates and processors run from
  a member, with their classes on the primaries. An entry that matches but is not text is left unchanged and the
  call ends with a `ClassCastException`, once the others are handled.
- **Rights over HTTP.** Both need the operator, as `clear` does, because they can reach the whole map;
  `executeOnEntries` also needs a server with a token. A client with `rw` on the map gets 403: it can
  read pages and use `removeAll(keys)`.
- **Encrypted map**: refused before anything is sent, the members do not have the key.

## Affinity keys

A key falls into the partition that its bytes give, the same in all maps. A key that
implements `AffinityKey` goes where its affinity goes: the orders of a customer join the customer,
in the same partition, therefore on the same primary and the same backups. A processor, a
`submitToKeyOwner` task or an `executeOnKeys` on related keys then stay on a single member.

```java
record OrderKey(String orderId, String customerId) implements AffinityKey {
    public Object affinityKey() { return customerId; }
}
customers.put("C-7", customer);                      // partition of "C-7"
orders.put(new OrderKey("O-1", "C-7"), order);       // same partition
orders.partitionOf(new OrderKey("O-1", "C-7"));      // == customers.partitionOf("C-7")
orders.ownerOf(new OrderKey("O-1", "C-7"));          // current primary (Optional<Member>)
executor.submitToKeyOwner("customers", "C-7", ctx -> /* reads the orders of C-7 locally */);
```

- **Rules.** Only the bytes of the affinity count, serialized like a key: a plain key equal
  to the affinity (`"C-7"`) is in the same partition. An affinity that is itself an `AffinityKey`
  is followed (at most 16 steps; a loop is refused). `null`: no affinity. Two keys are
  equal only if their bytes are; the affinity only chooses the partition. Many keys for
  a single affinity make a big partition: pick an affinity with many values (a customer,
  not a country).
- **Storage.** The key is stored behind a 9-byte header (`0x3D`, the placement hash
  and its complement), read by all members without the classes of the application. The other keys do not
  change. A replaced serializer (`LegioConfig.Builder.serializer`) must not write a key
  that starts this way (the built-in serializer never writes one).
- **Encrypted map** that protects its keys: the header carries an HMAC of the hash of the affinity, the same
  in all maps. The keys with equal affinities stay together across encrypted maps; a plain
  key of such a map does not join them (its HMAC depends on the map). The members see which
  entries share an affinity, never which one.
- No transaction over several keys yet: affinity is the condition for one, not the guarantee.

## Queries

For a first embedded cluster, add [`legio-query`](../../legio-query/README.md)
to the caller and to each data member. The server and the console include it.
The core alone is enough for the operations on a key and for simple iteration.

A query runs **where the data is**: each data member tests, in parallel with the
others, the entries of which it is primary, and returns only what it is asked for. Nothing else
crosses the network: neither the entries that do not match nor, for a projection or an
aggregation, the entries themselves.

```java
import io.fginc.legio.query.Aggregators;
import static io.fginc.legio.query.Predicates.*;

LegioMap<String, Person> people = legio.memberMap("people");
Collection<Person> adults = people.values((id, p) -> p.age() >= 18);           // any code
Set<String> parisians    = people.keySet(equal("city", "Paris"));             // can use an index
Set<Map.Entry<String, Person>> young = people.entrySet(and(equal("city", "Lyon"), between("age", 18, 25)));
List<String> names       = people.project(Projection.attribute("name"), greaterThan("age", 90));
long count               = people.aggregate(Aggregators.count(), in("city", "Lille", "Brest"));
double meanAge           = people.aggregate(Aggregators.avg("age"));
Map<String, Long> byCity = people.aggregate(Aggregators.groupBy("city", Aggregators.count()));
```

- **Predicates.** An `EntryPredicate` lambda (key, value) tests anything; the conditions of
  `Predicates` (`equal`, `notEqual`, `in`, `greaterThan`, `greaterOrEqual`, `lessThan`, `lessOrEqual`,
  `between`, `and`, `or`, `not`) name an **attribute**: record component, getter (`name()`,
  `getName()`, `isName()`), public field or key of a `Map`, dotted path for a nested object
  (`"address.city"`), `"__key"` for the key, `"this"` for the value. Numbers are compared by
  their value whatever their type (`30`, `30L` and `30.0` are equal), exactly, except a
  `double` attribute (or `float`, widened to `double`) against a decimal constant that no `double` holds
  (`new BigDecimal("0.1")`): it is first rounded to the nearest `double`, as `==` and `<` in
  Java would see it; a `BigDecimal` or a `long` is still compared exactly; the other values by their
  natural order, against a value of the same class only; a `null` attribute satisfies
  no condition (so it satisfies its `not`).
- **Projections and aggregations.** `project` returns one value per selected entry, computed on its
  primary (`Projection.attribute("name")` or a lambda). `aggregate` folds the entries of each
  partition on its primary and combines here one partial result per partition: `Aggregators.count`,
  `longSum`, `doubleSum`, `avg`, `min`, `max`, `distinct`, `groupBy(attribut, agrégateur)`, or your own
  `Aggregator` (zero, add, combine, result). The entries whose attribute is `null` are
  ignored (except by `count`).
- **Indexes.** Declared per map on each member (`MapConfig.builder().index("city", IndexType.HASH)`,
  `.index("age", IndexType.SORTED)`). Each member indexes the partitions of which it is primary: it
  builds them within the second in which it becomes primary (or at the first query that needs them), keeps them up to
  date at each change of the partition (write, removal, expiration, eviction, copy received
  in a migration), and forgets them when the partition leaves. An `equal`/`in` condition uses a
  hash or sorted index, a range a sorted index; `and` intersects the indexes of its conditions, `or` unites
  those of all its branches. The index only gives candidates, which the query tests in full:
  without an index, the answers are the same, by scan. Cost: each write of an indexed map
  deserializes the value on its primary.
- **What a query sees.** Each partition is read once, at one instant, on the member that is
  its active primary (a primary that is synchronizing after a migration is waited for). A partition
  whose primary changed before it was read is asked again from its new primary, up to
  `operationTimeout`: the result covers each partition exactly once, even during a failure
  or a migration. It is not a snapshot of the whole map: a write made during the query
  may or may not be in it. A response of a member stays bounded (8 MB, or half of `callTimeout`): the
  remaining partitions are asked again at once.
- **Code.** Like a processor: Java serialization, captured variables included; the members
  deserialize the predicate, the projection or the aggregator, the keys and the values: their classes
  must be on their classpath. The projected values and the partial results come back through the
  configured serializer. An exception from the code makes the query fail and is rethrown in the caller.
  The code must be a pure function of the entry: it can run on any member.
- **Encrypted map**: queries refused before anything is sent (the members only have sealed values),
  indexes refused at configuration. Read the entries (`entrySet()`) and filter in your JVM.
- `queries` demo: on three nodes and 40,000 products, `category = tools` (5,000 results) answers in
  ~4 ms with the index against ~16 ms by scan, and `tools` between 1 and 5 (200 results) in ~2 ms
  against ~16 ms.

## Entry listeners

A listener is notified of each change of a map, wherever it is made:

```java
LegioMap<String, Integer> stock = legio.memberMap("stock");
ListenerRegistration registration = stock.addEntryListener(new EntryListener<>() {
    @Override
    public void onEvent(EntryEvent<String, Integer> e) {      // ADDED, UPDATED, REMOVED, EXPIRED, EVICTED
        log.info("{} {} : {} -> {}", e.type(), e.key(), e.oldValue(), e.newValue());
    }

    @Override
    public void onLost(EventsLost loss) {                     // some events of a partition will not come
        log.warn("{} événement(s) perdus sur la partition {}", loss.count(), loss.partition());
    }
}, true);                                                     // true: with the old and the new value
registration.close();

stock.addLocalEntryListener(e -> recompute(e.key()), false);  // the keys of which this node is primary
```

- **From where.** The primary of the key publishes the event when it makes the change: write,
  removal, expiration (purge or read of an expired entry), eviction. `addEntryListener`
  receives those of the whole map, over the network; `addLocalEntryListener` those of the partitions of which its
  node is primary, without the network, at the time of the change (nothing on a “lite” member).
- **Order and delivery.** The listener is called on a thread of its node, one event after
  the other, in the order of the changes of each key. Each event has a position in the stream of
  its partition (epoch of the primary, number): an event received twice is discarded, a late
  event is waited for (`callTimeout`), and those that will not come are reported by `onLost`.
  Nothing is lost silently, except the event of a write that its primary neither sent nor
  replicated before it failed: the write is lost with it.
- **Change of primary.** A departure or an arrival loses nothing: the leaving member sends its
  last events before it leaves, and the one that takes a partition receives the subscriptions
  with the copy. After a failure, the new primary starts again from the last position it knows
  (copied with the writes): the listener receives what follows, or an `onLost` for the gap.
- **At least once.** A write retried after a change of primary (the client got
  no response) produces a second event, with the same new value.
- **Bounded queues.** The primary keeps at most 10,000 events and 64 MiB of keys and values per
  unreachable or slow subscriber; beyond that, the oldest are removed and the subscriber receives `onLost`
  for each affected partition, even if it no longer changes. On the subscriber side, a listener that is
  10,000 calls or 64 MiB behind no longer acknowledges the batches it receives: the primary keeps them, then
  reports what it had to remove. A local listener that is as far behind receives `onLost` for the
  events it could not keep, once it has caught up.
- **Encrypted map.** The events leave sealed and are opened in the JVM of the listener, which has
  the keys: it receives the keys and values in clear text. With `encryptKeys` (the default), the
  original key is only in the sealed value: the events therefore carry the value even if
  the listener does not ask for it (it is not handed to the listener).
- **Statistics.** `MapStats.events()` counts the events sent (one per listener reached),
  `MapStats.listeners()` the registered listeners; the web console displays them.
- **Limits.** `clear()` does not publish an event per entry. A partition that changes primary
  while the listener is being registered starts at its first received event. An expiration is published
  by the primary, once; if the primary crashes just after publishing it, the next one can publish it again.
  A backup copy left without news of its primary purges an entry one minute after its end, without
  an event. An event whose key or value cannot be read here is logged and reported by `onLost`.

### One key or a predicate

With a key or a predicate, the primary tests each change and sends only the selected ones: the others
use no queue and no network.

```java
LegioMap<String, Order> orders = node.memberMap("orders");
orders.addEntryListener("order-7", e -> show(e.newValue()), true);               // one key, present or not
orders.addEntryListener(Predicates.where("status = 'late'"), e -> alert(e.key()), false);   // the late orders
```

A key can be absent when you register it. The listener follows it when it is created, removed and created
again. A predicate sees the matching entries as a map of their own:

| Old value | New value | Event | Values sent with `includeValue` |
|---|---|---|---|
| absent or does not match | matches | `ADDED` | the new one |
| matches | matches | `UPDATED` | both |
| matches | does not match | `REMOVED` | the old one |
| matches | none: removed, expired or evicted | `REMOVED`, `EXPIRED` or `EVICTED` | the old one |
| does not match | does not match, or none | nothing | |

The events are the same without `includeValue`. A value that does not match is never sent, so a `REMOVED`
does not mean that the entry has left the map: read the key to know.

- **Losses.** A filtered listener has its own numbered stream. A change it did not select is never reported
  lost, and a loss it does report counts selected changes only. The copies receive this number with
  the writes: a new primary knows how many selected events are missing. The count is -1 when the listener
  stayed cut off long enough for the members to forget it.
- **Which predicates.** On a member, any `EntryPredicate`, sent with Java serialization as for a query.
  Registering throws a `LegioException` if a member cannot read it. It runs on the primary
  during the write, under the lock of the partition: keep it fast, and a pure function of the entry. If it throws,
  the write succeeds and the listener receives one event lost.
- **Cost.** Each write tests every filtered listener of its map. For several keys, one predicate such as
  `__key = 'a' or __key = 'b'` costs less than one listener per key.
- **Encrypted map.** A listener on a key works. A predicate is refused, because the members only have
  sealed values.

### Listen from a client

The common contract has the same three forms, on the map, on a key and on a `MapPredicate`. They work
on a member and with Nuntius:

```java
LegioMap<String, String> cities = legio.map("cities");           // a member, or Nuntius.connect(uri, token)
Registration paris = cities.addEntryListener(new MapPredicate("this = 'Paris'"), new MapListener<>() {
    @Override
    public void onEvent(MapEvent<String, String> e) {
        show(e.type(), e.key(), e.newValue());
    }

    @Override
    public void onLost(int partition, long count) {              // -1: unknown, also after a reconnection
        reload();
    }
}, true);
paris.close();
```

- **Predicate as text.** A client sends no code: a `MapPredicate` holds the `where` of a
  [query](#queries), at most 4,096 characters and 32 comparisons. `__key` and `this` are the texts written by
  the codecs. Quote their constants: `this = '42'`.
- **Older server.** Without the capability `map-entry-listener/1`, the call throws an
  `UnsupportedCapabilityException`.
- **Reconnection.** The events made while the client is disconnected are not kept. Nuntius connects
  again, to another server if needed, and calls `onLost(-1, -1)`: read again the entries you follow. If the server refuses
  for good, for example because the token was withdrawn, `onEnd` is called and nothing comes after.
- **Limits.** Each listener is one open stream. A server accepts 8 per identity and drops the oldest
  events of a client more than 256 events behind, which is reported by `onLost`.
- **Not a durable subscription.** A listener lives as long as its member or client. A reader that must
  catch up on what it missed can use a topic, which keeps its last messages.

`watch(map, key)` uses the same filter: only the changes of that key reach the server and the client.

### Listen to a replicated map

A [replicated map](../REFERENCE.md#distributed-structures) has the same three forms, on a member and in the common
contract. The predicate is a Java function on a member, a `MapPredicate` in the common contract.

```java
ReplicatedMap<String, Rate> rates = legio.memberReplicatedMap("rates");
ListenerRegistration all = rates.addEntryListener(e -> show(e.type(), e.key(), e.newValue()), true);
rates.addEntryListener("EUR/USD", e -> recompute(), false);                      // one key, present or not
rates.addEntryListener((pair, rate) -> rate.late(), e -> alert(e.key()), false); // the late rates
all.close();
```

**The events are those of the local copy.** They say what the reads of this member show, not what the other members do.
With Nuntius, the copy is the one of the server that holds the stream.

| Event | When |
|---|---|
| `ADDED`, `UPDATED`, `REMOVED` | The copy shows another value than before, after a write made here or received from another member |
| `EXPIRED` | The [deadline](#time-to-live-in-a-replicated-map) has passed: within about a second, or just before the event of a write that comes first |
| None | A change that shows nothing new: same bytes written again, older write received late, message received twice, repair between copies |

- **Order.** One order for the whole copy: the one in which it applied the changes. Two members can receive different
  sequences: two writes made one after the other on one member can arrive in the other order on another. They end on the
  same content once the copies have converged.
- **Values replaced on the way.** If a key changes twice before the first change reaches this member, only the second one is
  told. It is not a loss: the copy never showed the first value.
- **Merge after a cut.** The member tells the difference between what it showed and what won. A write made during the cut
  can therefore be told as `ADDED` here, then as `UPDATED` or `REMOVED` if the other side wins.
- **Expiration.** Each member tells it once, on its own clock, even if it is cut off from the others, with the
  last value it showed. A member that joins tells nothing of the entries that expired before.
- **Late member.** The listener receives the changes that follow its registration, including the entries that a new
  member is still receiving. To follow the content, register first, then read the map.
- **Slow listener.** Each one has its own queue and its own task. It delays neither the writes nor the other listeners.
  With 10,000 events or 64 MiB waiting, the next events are dropped until it has caught up. It then receives `onLost`
  with their number, and the events that follow. The partition is always -1.
- **Predicate.** It runs in the task of the listener. If it throws, `onLost` reports the change. The count of the events
  dropped by a full queue includes those that the predicate would not have selected.
- **`clear`.** One `REMOVED` per entry, unlike a partitioned map.
- **From a client.** Capability `replicated-entry-listener/1`. The rules of [the previous section](#listen-from-a-client)
  apply. After a reconnection to another server, the events continue from another copy, which can be a little behind:
  read the map again.

## Query cache

A query cache is a local, read-only view of the entries that match a predicate. The members send the matching
entries once, then each change of them. A read is a lookup in your JVM, without a request.

```java
LegioMap<String, String> orders = legio.map("orders");           // a member, or Nuntius.connect(uri, token)
try (QueryCache<String, String> late = QueryCache.open("late", orders, new MapPredicate("this = 'late'"))) {
    if (!late.awaitReady(Duration.ofSeconds(10))) return;        // every matching entry is here
    String order = late.get("order-7");                          // null: not late
    Map<String, String> all = late.entries();                    // a copy of the whole view
    if (late.state() == QueryCache.State.STALE) warn(late.status().staleFor());
}
```

Add [`io.fginc.legio:legio-query-cache`](../../legio-query-cache/README.md) to the application that opens the
view. The members need nothing more. On a member, `memberMap` also gives a view of Java objects, with a condition
written in Java:

```java
LegioMap<String, Order> orders = node.memberMap("orders");
var large = QueryCache.<String, Order>open("large", 50_000, f -> orders.follow((id, o) -> o.amount() > 1000, f));
```

| State | Meaning | A read |
|---|---|---|
| `LOADING` | the entries are not all here yet | throws `IllegalStateException` |
| `READY` | every matching entry is here | answers |
| `STALE` | changes may be missing; the view loads again by itself | answers with the last known entries |
| `CLOSED` | closed, or ended for the reason in `status().cause()` | throws `IllegalStateException` |

- **What enters and leaves.** An entry enters when its value starts to match, and leaves when it no longer
  matches, is removed, expires or is evicted. `clear` empties the view. An entry loaded from the `MapStore` enters
  like a write. An expired entry can stay visible for a few seconds, until its primary purges it.
- **Read consistency.** A view follows the map with a delay: the time of a network trip, more when the members
  or the reader are busy. The changes of one key come in their order. Changes of different keys are not ordered,
  and `entries()` is not a snapshot of the map at one moment. A write is not visible to its author at once.
  Read the map itself (`get`) when you need the latest value.
- **Stale view.** A change of primary, a lost event, a cut, the loss of the read quorum or a slow reader makes the view
  `STALE`. Only the partitions in doubt are loaded again, from their primary, for as long as it takes. A client that reconnects loads
  everything again, from any ready server.
- **A cut is not noticed at once.** A view that receives nothing more stays `READY` until its member notices that
  the others are gone, or for 10 seconds on a client.
- **Memory of the reader.** A view holds at most 10,000 entries by default, or the `maxEntries` you give. The bound
  counts entries, not bytes: multiply it by the size of an entry. One entry too many closes the view and frees it, with the reason in
  `status()`. It never answers with part of the entries. Two views, even with the same name, each hold their
  own entries.
- **Memory of the members.** Each open view has the queue of an [entry listener](#entry-listeners) on every data member:
  10,000 changes and 64 MiB at most. Past that, the member drops the oldest and the view loads again. The member on
  which you open the view, or the server of a remote view, holds as much at most when the reader is slow.
- **Cost.** Opening a view, and loading it again, reads every entry of the partitions concerned: indexes are not
  used. Each write tests the predicate on the old and the new value, under the lock of the partition. A remote view uses
  one of the 8 event streams of its caller.
- **Close it.** `close()` stops the updates on every member and frees the entries. A view that you
  drop without closing it is closed when the garbage collector finds it, with a warning in the log.
- **Predicate that fails.** The entry is left out, and `status().unreadable()` counts it. So does a value
  that the codec cannot read.
- **Encrypted map.** A view is refused, because the members only have sealed values.

The view stands on `LegioMap.follow(predicate, follower)`, which gives the state then each difference to your own
`MapFollower`. Use it to keep the entries in another structure. The Python client has it too, not the view.

## Near cache

An embedded member that configures a local cache must add [`io.fginc.legio:legio-nearcache`](../../legio-nearcache/README.md).
The Spring Boot starter already provides it.

An application that reads a map far more than it writes it (a “lite” member, a reference store of
prices, permissions, parameters) keeps in its memory the entries it has read: the next
read no longer goes through the network. The setting only concerns the JVMs that read; the data
members do not need it.

```java
LegioConfig.builder()
    .liteMember(true)
    .map("catalogue", MapConfig.builder()
        .nearCache(NearCacheConfig.builder().maxSize(50_000).build())
        .build())

LegioMap<String, Produit> catalogue = legio.memberMap("catalogue");
catalogue.get("p7");                                   // primary, then kept here
catalogue.get("p7");                                   // local memory, no network
NearCacheStats stats = catalogue.nearCacheStats();     // hits, misses, invalidations, resets
```

| Setting (`NearCacheConfig`) | Default | Role |
|---|---|---|
| `maxSize` | `10 000` | Entries kept; beyond that, eviction |
| `evictionPolicy` | `LRU` | The least recently read entry of its partition leaves; `LFU` or your own `EvictionPolicy` chooses among the 16 least recent of the partition |
| `timeToLive` | `5 min` | Maximum duration of an entry in the cache since it was read; `0`: no limit |
| `maxIdle` | `0` (never) | An entry not read again in the cache for this duration leaves |
| `cacheMisses` | `false` | Also remembers the absent keys |
| `invalidateOnChange` | `true` | Subscribes the JVM to the changes. With `false`, `timeToLive` becomes mandatory and the lifetime of the value is still respected. |

- **What goes through the cache.** `get` and `containsKey` of a key, at the default level or `ONE`.
  `QUORUM` and `ALL`, queries, `entrySet`, `size`, processors and statistics always
  go to the members, like the read that decides a [type-checked write](#type-checked-writes)
  or the comparison of `replace(k, ancienne, nouvelle)` and `remove(k, v)` of an encrypted map. A cache hit does not count as a read on the primary
  (`MapStats.hits`, idle time, LRU eviction of the map).
- **Expiration.** The primary gives the remaining lifetime of the value, limited by the
  idle time of the entry. The cache counts it down from the moment the request leaves and also
  checks its own limits. A local read does not extend the deadline set by the primary.
  If the old primary communicates no duration, the JVM returns the value without keeping it.
- **Invalidation.** At the first read, the JVM subscribes to the event stream of the map (the same
  as the [listeners](#entry-listeners), without the values). Each change made by a
  primary (write, removal, expiration, eviction, processor, `clear`) removes the key from the
  cache, usually in less than a millisecond on a local network. The whole partition is removed
  when the stream shows a gap, when a new primary takes the partition, when a primary
  merges copies (return from a network partition, comparison of the copies, repair on
  read) and when the map is cleared. A write made by the JVM removes its own copy before it
  leaves and on return: it reads back what it wrote.
- **Read/write race.** A read reserves its key before it leaves; an invalidation that
  arrives before the response cancels the reservation, and the value read is not kept. A response
  from a primary of an epoch older than that of the stream (table lagging behind) is not kept.
- **Guarantee.** Eventual consistency: a read served by the cache returns a value that the map has
  had, possibly late. The lag is bounded by the arrival of the invalidation, or of the
  reset of the partition (at most `callTimeout` after the stream comes back, re-registered every
  second); and, whatever happens, by `timeToLive`, a safety net for a loss that no stream
  shows (a primary that fails with a write neither replicated nor announced, a `clear` during a
  migration). No monotonic read from one JVM to another.
- **Encrypted map.** The cache is below the encryption layer: it keeps the sealed values and
  the HMACs of the keys, never the clear text; each hit reopens the value (AES-GCM).
- **Split-brain protection.** A map that protects its reads (`quorumOn` `READS` or
  `READS_AND_WRITES`) serves nothing from the cache as long as the JVM does not see `minClusterSize`
  data members: the cache of the map is emptied and the read fails with `QuorumException`, as
  without a near cache. With `WRITES` (default), reads are not protected and the cache serves.
- **MapLoader.** The cache is above the normal read path: a value loaded by the
  primary is kept like any other. A load publishes no event: with
  `cacheMisses`, a key remembered as absent then loaded elsewhere (row added to the database without going
  through Legio, `loadAll` started by another JVM) is seen only after `timeToLive`.
- **Statistics.** `nearCacheStats()`: entries, bytes, hits, misses, invalidations, partition
  resets, evictions, expirations, and `hitRatio()`.
- **Limits.** Values are kept serialized: each hit deserializes (no “objects as
  is” option yet for immutable values). A partition of which two members claim to be
  primary after a network partition (epochs in disagreement) is no longer kept in the cache until the next
  takeover of the partition: its reads go to the primary.
