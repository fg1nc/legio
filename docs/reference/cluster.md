[Legio guides](../README.md) / [Reference](../REFERENCE.md) · [Français](cluster.fr.md)

<!-- Keep in sync with cluster.fr.md. -->

# Cluster

What the cluster does when a member is missing or comes back: repair, network partition, conflicts, states, topology, lite members and CP mode.

## Background repair

The primary periodically compares its copy of each partition with the active backups.
Each partition is cut into 64 ranges, each with a digest. If the digests are identical, the nodes
transfer no entry. Otherwise, they exchange the data of only the ranges whose digests differ,
including the deletions that are still retained. The nodes work on the stored
bytes, even for encrypted maps.

`LegioConfig.builder().antiEntropyInterval(Duration.ofSeconds(30))` sets the pause
after each round. Use `Duration.ZERO` to stop the periodic comparisons.
A round runs on its own thread, never two at a time. Each write updates the digest of its range,
so a round reads no entry from a partition whose copies match, however many writes it took.
The digest covers the version of each entry (date, writer, expiration), not its value. Once every
ten rounds, each partition is read in full on both sides, values included, which also catches an
entry changed in the storage without going through Legio (damaged disk, file modified by hand):
allow ten intervals for that repair. That reading goes by slices of at most 1,000 entries, between
which the reads and writes of the partition go on.
`legio_anti_entropy_round_seconds` ([metrics](observability.md)) gives the duration of a round. Plan a retention
period for deletions that is longer than the network cuts and the repair time.
A value of which no copy remains cannot be rebuilt.

Run `./gradlew demo -Pdemo=merkle` to watch a lost entry come back
on a backup without a read of the map.

## Split-brain protection

Without a setting, both sides of a network partition keep writing, and the return merges the
copies, the last write winning key by key. For a map that must not diverge,
`minClusterSize` requires a minimum number of data members: a member that sees fewer refuses
the protected operations of the map with a `QuorumException`.

```java
LegioConfig config = LegioConfig.builder()
        .map("orders", MapConfig.builder().minClusterSize(3).build())           // protected writes
        .map("accounts", MapConfig.builder()
                .minClusterSize(3)
                .quorumOn(MapConfig.QuorumOn.READS_AND_WRITES)                 // reads too
                .build())
        .build();

LegioMap<String, Order> orders = legio.memberMap("orders");
orders.hasQuorum();                    // false: this member sees fewer than 3 data members
try {
    orders.put("o-1", order);
} catch (QuorumException e) {          // nothing was written; e.seen(), e.required(), e.map()
    ...
}
```

- **What a member sees**: the data members of its own list (lite members do not
  count), alive or suspect, itself included: those where the partition table places the
  copies. A member leaves that count once it is declared dead, and comes back as soon as it is heard again.
  If it stops answering, it is declared dead after `suspicionTimeout` (5 s): this delay already avoids
  counting a member in a GC pause as absent. If its process is killed, its machine refuses connections:
  it is declared dead in about one second when requests are addressed to it.
- **Choosing N**: the strict majority of the data members (3 out of 5, 2 out of 3): two sides of a
  network cut cannot both have it. The map also refuses as long as N members have not joined
  the cluster at startup, and as soon as stopped members bring the count below N.
- **What is refused** (`quorumOn`): `WRITES` (default) protects every modification, `clear()` and
  entry processors (even those that only read); `READS` protects `get`, `containsKey`, `size`,
  iteration and [queries](maps.md#queries), as well as [near cache](maps.md#near-cache) hits;
  `READS_AND_WRITES` protects both. Never refused:
  statistics, `localKeySet()`, listeners, and internal traffic (backup copies, migrations,
  hints, Merkle repairs, expiration).
- **Who checks**: the caller, before it sends and at each new attempt (`QuorumException`,
  nothing is sent); then the primary that applies the operation, under the partition lock. A
  primary without quorum refuses an operation on a key (`LegioException`: “refused: the primary
  … sees 2 data members, the map needs 3”); for a batch, a query or `size`/`clear`, it returns
  its partitions, and the caller fails with a `QuorumException` as soon as its own view lacks members,
  otherwise after `operationTimeout`.
- **Guarantee**: a protected operation is applied only on a member that sees at least N data
  members at the moment it applies it. With N at the strict majority, once the network cut is
  observed, the minority side acknowledges no write of a protected map, and on return the map
  contains exactly the writes of the majority side.
- **Detection window**: during the first seconds of a network cut, until each
  side has declared the other dead, both sides still count each other and accept writes; the
  return merges them like those of a map without protection. A shorter `suspicionTimeout`
  reduces the window, at the price of false deaths on a slow network. For a strict guarantee, use
  [CP mode (Raft)](#cp-mode-raft).
- **With the rest**: `PASSIVE` refuses writes before any count; `FROZEN` does not change the
  count (it follows the member list, not the frozen table); an absent member whose
  reservation (`LEGIO_BASELINE_DELAY_MS`) keeps its partitions does not count; the
  `QUORUM` and `ALL` levels count the copies of a partition, this setting counts the members of the cluster: the
  two add up.
- **Unprotected maps**: on return from a network cut, the copies merge (transfer of the copies,
  then background Merkle comparison) and, for each key written on both sides, the version with the highest
  HLC timestamp wins: the write of the other side is lost without an error, unless the map has its
  own [conflict resolver](#conflicts-between-copies).
- **External storage** ([MapStore](maps.md#map-in-front-of-a-database)): a member without quorum for
  writes does not drain the write-behind queue of the map, even at shutdown: the other side may have
  stored more recent values of the same keys. The queue stays copied and drains on return, once
  merged. It does not load a key either for an operation that it refuses.
- **Observing**: `LegioMap.hasQuorum()`, `ClusterInfo.quorums()` (`QUORUM` table of `info`,
  `quorums` field of `GET /info`), “Quorum” card of the web console, gauges
  `legio_quorum_protected` and `legio_quorum_missing`, and a warning in the logs
  (`Quorum lost for map orders: this member sees 2 data members, it needs 3`).
- Give the same setting to all members: each one applies its own.

`./gradlew demo -Pdemo=split-brain` cuts five nodes 2 | 3: the side of two refuses the writes of
`orders` and still reads, the side of three writes, and on return all of them read its values.

## Conflicts between copies

The copies of an entry diverge after a network partition without protection, during the seconds when a
failure is not yet observed, or when a copy missed writes. By default, the last
write wins (highest HLC). A `ConflictResolver` per map chooses otherwise:

```java
LegioConfig config = LegioConfig.builder()
        .map("carts", MapConfig.builder()
                .conflictResolver(ConflictResolver.<String, Set<String>>merging((a, b) -> {
                    Set<String> all = new TreeSet<>(a);                // union of the two carts
                    all.addAll(b);
                    return all;
                }))
                .build())
        .map("bids", MapConfig.builder()
                .conflictResolver(ConflictResolver.<String, Integer>highest(Integer::compare)) // the highest bid
                .build())
        .build();
```

- **Where it applies**: wherever two copies meet: transfer of the copies of a partition
  (return from a network cut, recovery after a failure, arrival of a node), handover of a copy by a
  member that leaves it, background Merkle comparison, read repair of `QUORUM` and `ALL` reads. A
  write of the primary sent to its backup copies is not a conflict: it replaces the copy,
  as any write replaces the value it was made on.
- **Rules of the resolver**: `resolve(clé, plusAncienne, plusRécente)` (key, older, newer) receives the two live and
  different versions (value, HLC, author), always in this order (HLC, then author), and returns
  the value to keep. It must be **associative**, **idempotent** and **deterministic** (no clock, no
  randomness, no member state), and its value must serialize the same way on every member (sorted
  collections, records): the copies meet two by two, in any order, sometimes
  several times. A union, a maximum, per-member counters are suitable; an average is not.
  Commutativity is not required: Legio always passes the two versions in the same order.
- **Version of the result**: a value equal (`equals`) to one of the two keeps its version; a
  new value takes the version and the expiration of the more recent one, so that a later
  write always replaces it. The result therefore depends on the set of copies, not on the
  order in which they meet. If the resolver throws an exception, or a value cannot be read, the last
  write wins and a warning is logged.
- **Deletions**: a resolver does not see deletions. With a resolver, a live
  value wins over a deletion, whatever their dates (the deletion is the empty
  value of the merge), except the expiration mark of the same write, which wins. A key deleted
  on one side of a network cut therefore comes back if the other side keeps it; likewise, a write that
  shrinks the value (removing an item) merges with a copy that has not seen it. The
  writes that only grow the value (`merge`, `compute`) lose nothing; to remove
  from a merged value, keep the removal in the value (observed-remove set).
- **Effects**: a merge that changes the copy of a member publishes no entry event (the
  [listeners](maps.md#entry-listeners) do not see it); it sends subscribers the `RESET` of the
  partition, so that the [near caches](maps.md#near-cache) forget it. The [indexes](maps.md#queries) see
  the merged value. For a write-behind map ([MapStore](maps.md#map-in-front-of-a-database)),
  the value kept is put in the queue and stored; with write-through, it reaches the
  storage only at the next write of the key.
- **Cost**: without a resolver (or with a named `latestWins()`), nothing changes, down to the last step; with one, only
  the copies that differ deserialize the two values, under the partition lock: keep
  the resolver fast and do not call the cluster from it.
- **Limits**: give the same resolver to all data members, which need the classes
  of the values; a member without a resolver keeps the last write and the copies can stay
  different. An encrypted map cannot have one (the members see only sealed
  values): `MapConfig.build()` refuses it. `ReplicatedMap` keeps the last write; CRDT counters and
  sets have their own merge. No network message changes.

`./gradlew demo -Pdemo=conflicts` fills the same cart on both sides of a network cut: on return,
the map with a resolver keeps all the items, the one without a resolver only the last cart.

## Cluster state

Read it with `legio.clusterState()` or `state` in legio-console. Use `legio.setClusterState(ClusterState.FROZEN)` or `state FROZEN` to suspend migrations, `PASSIVE` to forbid writes as well, and `ACTIVE` to resume. Wait until the state has spread to every member before you intervene. The setting is in memory.

Over HTTP, `GET` and `PUT /cluster/state` of [`legio-server`](../../legio-server/README.md#without-a-token) require
the operator token. Without configured authentication, `GET` is open and `PUT` answers only on the loopback interface.

The data of `ClusterInfo` is always available. To display the table below,
add `runtimeOnly("io.fginc.legio:legio-reports:$legioVersion")` to the embedded member.
Without this module, `toString()` gives a short identifier such as `ClusterInfo[shop]`.

```java
System.out.println(legio.clusterInfo().join());
```

```
Cluster 'shop', version <version>, 271 partitions, 1 backup, redundancy SAFE
  MEMBER                           ROLE  STATE  PRIMARIES  BACKUPS  ENTRIES     BYTES  BACKUP ENTRIES  BACKUP BYTES  BLOCKS  BLOCK BYTES
  10.0.0.11:5701 (3f2a9c1e) local  data  ALIVE        136      135      512  48.0 KiB             498      46.7 KiB       2     10.0 KiB
  10.0.0.12:5701 (7b0d44a2)        data  ALIVE        135      136      498  46.7 KiB             512      48.0 KiB       2     10.0 KiB
  10.0.0.13:5701 (c91e0b5f)        lite  ALIVE          0        0        0       0 B               0           0 B       0          0 B
  MAP     ENTRIES     BYTES
  orders     1010  94.7 KiB
```

- `legio.info()` answers at once, without the network: members, partition table and storage of the
  local node only (`?` for the others). `legio.clusterInfo()` also asks each data
  member what it stores and the state of its copies; a member that does not answer within
  `callTimeout` is displayed as `?`, its copies count as missing, and the call does not fail.
- **Redundancy**: `SAFE` when each partition has its `LEGIO_BACKUP_COUNT + 1` `ACTIVE` copies;
  `AT_RISK` with the number of partitions that have fewer (too few data members, member
  absent or silent, copy still `SYNCING`), and the number of file blocks that lack a
  copy (`blocksAtRisk`, [details](files.md#copies-of-a-file)); `NO_DATA_MEMBER` without a data member.
- **Copies and epochs**: each `PartitionInfo` gives the epoch of the partition (it increases at
  each change of its copies) and the state of each known copy (`copies`): `SYNCING`
  (fetching its data), `ACTIVE`, `LEAVING` (former holder that is still handing over). Each
  `MemberInfo` gives the generation of the member (start time of its process, higher at
  each restart) and its incarnation.
- Entries and bytes (serialized keys and values, deletions excluded) are counted on the
  primary copies (`ENTRIES`, `BYTES`, and the maps) and on the backup copies separately.
- `BLOCKS` and `BLOCK BYTES`: blocks of the files that the member keeps, primary and backup copies,
  already counted in the previous columns (see [Block statistics](files.md#block-statistics)).
- The result is made of immutable records (`ClusterInfo`, `MemberInfo`, `PartitionInfo`,
  `MapInfo`, `MigrationInfo`); the detail per partition (primary and copies) is in
  `ClusterInfo.partitions()`, not in the table. Labels are in English, like the logs.
- `legio-server`: `curl localhost:8080/info` in JSON, `curl 'localhost:8080/info?format=text'` as a table.
- In both consoles, `info` queries all members. The aliases `info --cluster` and
  `info -c` remain available. The interactive embedded console displays a local summary at startup.

## Topology

Each node can say where it runs: its zone (data center, availability zone), its rack
in the zone, and its machine (the host, or the Kubernetes node). The copies of a partition then go
to different hosts, then different racks and zones, as far as the members
allow: with `LEGIO_BACKUP_COUNT=1` and at least two zones, the loss of a whole zone
takes away only one copy of each partition.

```bash
LEGIO_ZONE=eu-west-1a LEGIO_HOST=machine-7 java -jar legio-server.jar
```

```java
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .topology(Topology.of("eu-west-1a", "machine-7"))   // or new Topology(zone, rack, host)
        .build());
```

- **No leader.** Each member computes the same table from the same member list: the primary
  stays the first of the rendezvous hashing ranking, each backup copy is the best ranked
  of the members that share the fewest hosts, then racks, then zones with the copies already
  chosen. The primaries therefore do not move when the topology is declared.
- **Without a topology, nothing changes**: the table is exactly the one from before. A single zone with
  distinct hosts also gives the same table.
- **All or nobody.** The topology counts only if all data members declare one.
  Otherwise it is ignored (`info().placement().undeclared()` names the members without a topology, a
  warning is logged).
- **Degraded placement.** With fewer zones (or hosts) than copies, two copies necessarily
  share a zone: the partition is counted in `placement().degradedPartitions()`, a
  warning is logged, and the placement stays the best possible (distinct hosts first). A
  single declared zone is not a degradation.
- **Where to see it**: `TOPOLOGY` column and `Placement:` line of `info()` / `info` command of the
  console, `placement` and `topology` in `GET /info`, “Topologie” (Topology) card of the web console,
  metrics `legio_placement_topology_aware`, `legio_placement_degraded_partitions`,
  `legio_placement_undeclared_members`, `legio_topology_zones`, `legio_topology_hosts`.
- The topology travels in the reserved member attribute `legio.topology`; it counts in the 32
  attributes of a member. Changing it moves copies, like the arrival of a member.
- Kubernetes: the Helm chart declares the node of each pod as the host, and its zone when the label
  `topology.kubernetes.io/zone` is on the pod (see [the chart](../../charts/legio/README.md#topology)).
- Limit: zones of very different sizes put more load on the members of the small zones. With
  two zones, one of which has a single member, that member receives a copy of almost every partition:
  keep zones of similar sizes.

Demo: `./gradlew :legio-examples:run -Pdemo=topology`.

## “Lite” member

A “lite” member is part of the cluster (member list, partition table) and sends each
operation directly to the node that owns the key, but stores no partition: its startup
and its shutdown move no data. It is the right choice for an application that restarts
often (deployments, autoscaling): it embeds Legio as a “lite” member
(`LegioConfig.builder().liteMember(true)`), and the data lives on stable data members,
for example `legio-server` containers. `legio.localMember().lite()` gives the role of the node.

At least one data member is needed: in a cluster that has only “lite” members, each
operation fails after `operationTimeout` with “No data member in the cluster”.

## CP mode (Raft)

For the CP structures, install [`legio-cp`](../../legio-cp/README.md) on all voters and all
calling members. With automatic selection, this includes all the data members
that may replace a voter. The server and the console include this module.
Each member configured with a positive `cpMemberCount` or with `cpVoters` must have
[`legio-raft`](../../legio-raft/README.md). The modules `legio-cp` and `legio-coordination`
bring it at runtime. On a storage voter that replicates only the
engine registry, add `legio-raft` to the core. Storage without CP stays unchanged.

The rest of Legio favors availability (AP): during a network partition, each side keeps
writing and the copies reconcile afterwards. CP mode is for the places where two members must never
disagree, for example a lock that protects an external resource: its structures stay
correct despite failures and network partitions, at the price of a majority of reachable CP members. Without a
majority, they are unavailable, never wrong.

```java
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .cpMemberCount(3) // or LEGIO_CP_MEMBERS=3, the same value on all members
        .build());
legio.cp().enabled();     // true
legio.cp().groups();      // the Raft groups seen by this member: role, term, leader, CP members
```

To choose the voters by identifier, use `cpVoters("A", "B", "D")` or
`LEGIO_CP_VOTERS=A,B,D` on each member. This mode includes the members without partitions and fixes the composition of the groups.
It enables the registry used by [Dataset jobs with recovery](../../legio-dataset/README.md#resume-a-job-after-the-loss-of-c).
All voters must meet at formation. No automatic replacement
takes the place of a lost voter. The following rules describe the automatic mode.

- **CP members.** The first `cpMemberCount` data members that arrived in the cluster (startup
  order, then uuid) hold the Raft groups; the other members, “lite” ones included, use
  the structures by sending each operation to the leader. 3 CP members tolerate the loss of one, 5 the loss
  of two.
- **Formation.** The groups form when the first members have agreed on their list
  for one second and all data members have announced their Raft identifier (reserved
  attribute `legio.cp`, invisible in `memberAttributes()`). A member that has seen formed groups
  joins them and never forms others, even when restarted on its disk: a network cut that isolates the
  CP members leaves the other side without groups, hence without CP writes, until the network returns.
  Start the CP members together, on a network without a cut: members that have never seen a
  formation (two halves of a cluster started separately, for example) form their own groups.
- **Failure.** A lost leader is replaced in 1 to 2 s by election (with pre-vote: an isolated member
  does not disturb the others when it comes back). A CP member that is dead or gone is removed, then replaced by
  the first data member that is not one, one change at a time.
- **Disk.** With [persistent maps](maps.md#persistent-maps), the term, the vote and the log of
  each group go under `<persistenceDir>/raft`, synced before each response: a restarted CP
  member takes its place again. Without a disk, a restarted member comes back empty, like a new member,
  and the lost member is replaced. A write interrupted at the end of the log (power cut
  before the acknowledgment) is ignored at restart; any other damage (wrong CRC in the middle of the log, unreadable
  vote or snapshot file) and any write or sync error stop the
  group on this member, for good: it no longer votes, no longer acknowledges, no longer leads, its role in
  `legio.cp().groups()` becomes `FAILED` and the logs say why (ERROR level). The other CP
  members continue without it; repair the disk, then restart the member.
- **Snapshots.** A group takes a snapshot and cuts its log when it has applied
  `LEGIO_CP_SNAPSHOT_ENTRIES` entries or their encoded size reaches the larger of 16 MiB and
  the last snapshot’s state size, whichever happens first. A member that falls behind the
  retained entries receives the snapshot in chunks of 64 KiB.

Demo: `./gradlew demo -Pdemo=cp-raft`.

### CP locks, counters and semaphores

With CP members (`cpMemberCount`), `legio.cp()` gives three structures held by Raft,
usable from any member (CP member or not); without CP members, these methods throw
`IllegalStateException`. Two others, the [atomic reference](#atomic-references) and the
[count down latch](#count-down-latches), have their own sections:

```java
CpSubsystem cp = legio.cp();

FencedLock lock = cp.lock("commandes");
long jeton = lock.lock();                // fencing token, strictly increasing
try {
    stockage.ecrire(enregistrement, jeton); // the storage refuses a token smaller than the highest one seen
} finally {
    lock.unlock();
}

CpAtomicLong numeros = cp.atomicLong("numeros");
long n = numeros.incrementAndGet();      // the other operations: “Atomic counters” below

CpSemaphore connexions = cp.semaphore("connexions");
connexions.init(10);                     // the first init wins, the others change nothing
if (connexions.tryAcquire(1, Duration.ofSeconds(2))) {
    try { /* ... */ } finally { connexions.release(1); }
}
```

- **Fencing token.** No lock guarantees that its holder still holds it when it acts:
  a long GC pause or a network cut can make it lose the lock while it believes it
  holds it. `lock()` therefore returns a token (the Raft index of the command that grants the lock) that increases
  strictly from one owner to the next: pass it with each write to the guarded resource,
  which remembers the highest token seen and refuses smaller ones. `tryLock(Duration)` returns
  `FencedLock.INVALID_FENCE` (0) if the lock stays taken.
- **Reentrant** for the same thread of the same member (same token, one `unlock()` per `lock()`).
- **CP sessions.** Locks and permits belong to the CP session of the member, opened at
  first use and maintained in the background (a heartbeat every third of the TTL, as long as the
  member holds something or has used the session within the last TTL). If the member dies or stays
  cut off from the majority of the CP members for `cpSessionTtl` (30 s by default,
  `LEGIO_CP_SESSION_TTL_MS`), the session expires: its locks are free, its permits return to the
  semaphore, and a late `unlock()` throws `IllegalMonitorStateException`. A clean shutdown
  (`shutdown()`) closes the session at once. A leader election expires no session:
  the time without a leader does not count. The TTL is measured on the time of the Raft log, which each
  leader advances with its monotonic clock: a wall clock set ahead or
  behind (by hand, by NTP) neither freezes nor speeds up the expiration. A `lock()` or an `acquire()` that fails (timeout exceeded while
  the command may have been applied, thread interrupted) leaves nothing taken: the member gives back in the
  background what may have been granted to it. The session carries a randomly drawn secret: another
  member cannot release its locks.
- **Applied only once.** Each command carries (session, sequence): a command sent again
  after a failure (the leader fell before answering) is applied once.
  If every reply to `unlock()` or `release()` is lost, the member throws `UnknownOutcomeException`.
  Calling again starts a new command and may release a second hold or more permits.
  Check `getLockCount()` for a reentrant lock. A semaphore’s free count alone cannot identify its holders.
- **Cost.** Each write is a Raft command (a round trip to the majority); `get()`,
  `isLocked()` and `availablePermits()` are linearizable reads without a log entry. A
  thread that waits for a lock or for permits takes its place in a queue, in the group: a single
  command, whatever the wait, and it is served in arrival order as soon as the lock or
  the permits are released (no polling).

### Lock ownership and interruption

A thread can ask what it holds, and stop waiting when its task is cancelled:

```java
FencedLock lock = legio.cp().lock("commandes");
try {
    long jeton = lock.lockInterruptibly();
    try {
        stockage.ecrire(enregistrement, jeton);   // lock.getFence() == jeton, lock.getLockCount() == 1
    } finally {
        lock.unlock();
    }
} catch (InterruptedException e) {
    // nothing is held: do not call unlock()
}
```

| Call | The thread holds the lock | The thread does not hold it, or its session expired |
|---|---|---|
| `isLockedByCurrentThread()` | `true` | `false` |
| `getLockCount()` | the number of `unlock()` it still owes | `0`, even if another thread holds the lock |
| `getFence()` | the token its acquisitions returned | `IllegalMonitorStateException` |
| `unlock()` | releases one acquisition | `IllegalMonitorStateException` |
| `isLocked()` | `true` | `true` if another owner holds the lock |

- **Confirmed by the cluster.** A thread that this member knows holds nothing gets its answer without network. Otherwise
  the three inspection methods confirm the hold with a linearizable read. A member that was cut off for too long
  therefore learns that its lock is gone. Without a majority, the hold can be neither confirmed nor
  denied: they throw a `LegioException`.
- **Not a protection.** The lock can be lost just after the answer. Only the token, checked by the resource, stops a late write.
- **Interruption.** `lockInterruptibly()` ends in one of two ways. Either it returns the token, and the thread
  holds the lock. Or it throws `InterruptedException`, and this call holds nothing. When the grant and the interruption come
  together, the first one received by the waiting thread wins. If it is the grant, the lock is held and the interrupt flag stays set.
- **Giving back.** After the exception, the member takes the wait out of the queue, or gives the lock back if the
  cluster had just granted it. It does so in the background, again after a failure, until the group confirms it or the session expires.
  If the same thread takes the lock again before that, it can get a token it already had, since nobody owned the lock in between.
- **Nested acquisition.** An interrupted nested `lockInterruptibly()` leaves the earlier acquisitions as they were.
- **Other methods.** An interruption during `lock()` or `tryLock(Duration)` gives the wait back too, but throws a `LegioException`,
  with the interrupt flag set. `unlock()` releases the lock even in an interrupted thread, so it is safe in a `finally`.
- **From Nuntius.** These methods belong to a thread of a member, so a client does not have them. A client locks with
  `openSession`: the owner is the session, whatever the thread. `tryLock` returns the token, to keep for each write, and its wait is
  shorter than the lease. An interrupted call throws `InterruptedException`, but the server goes on and may
  take the lock for the session: close the session to give it back. The operations are in [Collections and services](services.md).
- **Upgrade.** The CP log and snapshots of version 0.9.0 open without conversion. The inspection methods need version 0.10.0
  or later on every CP member.

`./gradlew demo -Pdemo=cp-lock`: two members compete for a lock that guards a resource; the
holder is killed (`kill -9`), the other one gets the lock after the TTL with a higher token, and the
resource refuses the delayed write that carries the old token. The new holder then inspects its lock while a
cancelled task leaves the queue.

### Semaphore permits

`init` gives a semaphore its permits once. Three operations then change them while it is in use:

```java
CpSemaphore connexions = legio.cp().semaphore("connexions");
connexions.init(10);
connexions.reducePermits(6);             // 4 at once, as soon as enough come back
connexions.increasePermits(6);           // the members that wait go on at once
int pris = connexions.drainPermits();    // takes what is free: nothing new starts
connexions.release(pris);
```

`acquire()`, `tryAcquire()`, `tryAcquire(Duration)` and `release()` take or give back a single permit.

| Operation | Effect | Refused, with no change |
|---|---|---|
| `increasePermits(n)` | Adds `n` permits, which belong to nobody. The queue of the waiting members is served at once, in arrival order | Before `init`, or when the total would exceed `Integer.MAX_VALUE` |
| `reducePermits(n)` | Removes `n` permits, without waiting and without taking any back from its holders | Before `init`, or when the semaphore has fewer than `n` permits |
| `drainPermits()` | Takes every free permit for the calling member and returns their number, 0 or more | Never: returns 0 when nothing is free, before `init`, or while an earlier `acquire` waits |

- **Total.** The total counts the free permits and those the members hold. It stays between 0 and
  `Integer.MAX_VALUE`. Only `init`, `increasePermits` and `reducePermits` change it. A change by 0 does nothing,
  a negative argument throws `IllegalArgumentException`, and a refused change throws `IllegalStateException`.
- **Reduction below the permits in use.** The holders keep theirs. `availablePermits()` falls below 0, and the
  permits given back fill that gap before anyone acquires again.
- **Members that wait.** An `acquire` keeps its place in the queue, even when it asks for more permits than the
  semaphore now has. It ends when permits are added, or at its timeout. Those behind it wait too.
- **Session.** Drained permits are held like the others: they come back when the session of the member
  expires, into the total of that moment. Added permits stay when the member that added them leaves.
- **Failures.** A command sent again after a leader change is applied once. When the answer of `increasePermits`
  or `reducePermits` is lost for good, `UnknownOutcomeException` says that the change is applied once or not at
  all: read `availablePermits()` before you try again. A failed `drainPermits` keeps nothing: the member gives
  back in the background what it may have taken.
- **Through HTTP.** A session of [Nuntius](services.md) offers the same three operations, with the capability
  `cp-semaphore-permits/1`.
- **Data of version 0.9.0.** The CP log and snapshots of version 0.9.0 open without conversion. The three
  operations need version 0.10.0 or later on every CP member: a member of version 0.9.0 cannot apply them.

`./gradlew demo -Pdemo=cp-semaphore`: jobs on three members share a limit that is raised, lowered below the
number in use, then suspended.

### Atomic counters

A `CpAtomicLong` starts at 0 and offers the operations of `java.util.concurrent.atomic.AtomicLong`,
changes computed by a function, and a variant of each that does not block.

```java
CpAtomicLong stock = legio.cp().atomicLong("stock");
stock.set(100);
long avant = stock.getAndDecrement();          // 100, the value is now 99
long remplace = stock.getAndSet(80);           // 99, the value is now 80

// never below zero, whatever the other members do in the meantime
long reste = stock.alterAndGet(n -> Math.max(0, n - 30));     // 50
String etat = stock.apply(n -> n == 0 ? "vide" : "en vente"); // reads, changes nothing

// without blocking the thread; chained, therefore in this order
CompletableFuture<Void> vente = stock.decrementAndGetAsync()
        .thenCompose(n -> n < 10 ? stock.setAsync(100) : CompletableFuture.completedFuture(null));

try {
    stock.decrementAndGet();
} catch (UnknownOutcomeException incertain) {
    long relu = stock.get();                   // applied once, or not at all: read before deciding
}
```

| Operations | What one call sends |
|---|---|
| `get`, `apply` | One linearizable read, without a log entry |
| `set`, `getAndSet`, `addAndGet`, `getAndAdd`, `incrementAndGet`, `decrementAndGet`, `getAndIncrement`, `getAndDecrement`, `compareAndSet` | One Raft command |
| `alter`, `alterAndGet`, `getAndAlter` | One read and one command, again after each conflict; no command if the function returns the value it was given |

- **Failures.** A change that returned is applied once, even if the leader falls just
  afterwards. A change that was sent and gets no answer from a majority within `operationTimeout`, or whose
  thread is interrupted, throws `UnknownOutcomeException`: it is applied once or not at all,
  possibly shortly after the exception. Any other `LegioException` means that the value was not changed.
- **Functions.** They run in the JVM of the caller and are never sent: the other members need
  neither their class nor their determinism, and the log only holds numbers. The value read is replaced
  if it has not changed, otherwise the function **runs again** on the fresh value after
  a short random pause. It must therefore be short and have no side effect. After an `operationTimeout`
  of conflicts, `CpConflictException` says that nothing was applied. Once a replacement was sent
  without an answer, the function runs no more: the call throws `UnknownOutcomeException`.
  For an addition, prefer `addAndGet`, which never conflicts.
- **Asynchronous calls.** `getAsync`, `setAsync`, `alterAndGetAsync` and the others return a
  `CompletableFuture` at once. No thread of the calling member waits for the answer, except one virtual
  thread per call that takes a function. At most 1,024 calls are in progress on one member
  (`CpAtomicLong.MAX_ASYNC`), over all its counters: one more fails at once, with nothing
  sent. Two calls in progress may apply in either order: chain them if the order matters. Cancelling
  the future does not withdraw the command.
- **From Nuntius.** [`client.openSession(...)`](../../legio-nuntius/README.md#remote-compute-and-cp-sessions)
  reaches `get`, `set`, `addAndGet`, `getAndAdd` and `compareAndSet` over HTTP. An increment is
  written `addAndGet(name, 1)`. `getAndSet`, the functions and the asynchronous
  variants need a member of the cluster.

### Atomic references

`legio.atomicReference(name, codec)` gives a `LegioReference<T>`: one value, replaced as a whole, that
all callers see the same way. The same code runs on a member, a lite member and a
[Nuntius client](../../legio-nuntius/README.md#atomic-reference). Without a codec, the value is text. On a
member, `legio.cp().atomicReference(name, codec)` gives the same reference.

```java
record Grid(int version, String author) {}
Codec<Grid> grids = Codec.of(
        grid -> grid.version() + ":" + grid.author(),
        text -> new Grid(Integer.parseInt(text.split(":", 2)[0]), text.split(":", 2)[1]));

LegioReference<Grid> active = legio.atomicReference("price-grid", grids);
Grid seen = active.get();                          // null until the first write
Grid next = new Grid(seen == null ? 1 : seen.version() + 1, "node-7");
try {
    if (!active.compareAndSet(seen, next)) {
        // another caller replaced the grid first: read it, then decide again
    }
} catch (UnknownOutcomeException lost) {
    boolean mine = next.equals(active.get());      // true: applied. false: not applied so far, or replaced since
}
```

| Operation | Answer | What one call sends |
|---|---|---|
| `get()` | the last value written, or `null` | One linearizable read, without a log entry |
| `set(value)` | nothing | One Raft command |
| `getAndSet(value)` | the value replaced, or `null` | One Raft command |
| `compareAndSet(expected, update)` | `true` if the value was replaced | One Raft command |

- **Initial value and `null`.** A reference holds `null` until its first write. `null` is allowed
  everywhere: `compareAndSet(null, x)` writes only if there is no value, and `set(null)` erases the
  value. The empty text is a value, different from `null`. The codec never receives `null`.
- **Comparison.** `compareAndSet` compares the **encoded bytes** (the UTF-8 text given by the codec), never
  `equals` nor the identity of the objects: two JVMs then always agree. Of several concurrent replacements of
  the same value by distinct ones, exactly one succeeds. Only the current value counts: a value that went from A to B,
  then back to A, matches A. Put a version in the value if that matters.
- **Codec.** It must be deterministic, and the same for all the users of a reference. If it can write one value in
  several ways (the fields of a `HashMap`, a date of writing), `compareAndSet` may answer `false` for an
  equal value. If it drops a detail, two different values match. When it cannot read
  the old value, `getAndSet` throws after the replacement took place.
- **Size.** At most 64 KiB of encoded text (`LegioReference.MAX_BYTES`), the size of one chunk of a Raft snapshot:
  each change goes through the log of every CP member, which also keeps every value in memory. A longer value
  throws `IllegalArgumentException` before anything is sent. Put large data in a map or
  a file, and its key in the reference. The names follow the rules of the maps.
- **Failures.** The member sends a command again after a lost answer, for `operationTimeout`: it is applied
  once and keeps its first answer, so `compareAndSet` never answers `false` for a replacement it made. Without
  an answer from a majority, or if its thread is interrupted, a change throws `UnknownOutcomeException`: it is
  applied once or not at all, possibly shortly after. Read the value before you try again, and make each value unique (a
  version, an author) to recognize yours. Any other `LegioException` means that
  the value was not changed. A read without a majority throws a `LegioException`.
- **From Nuntius.** The client needs the operator token and a server that offers
  [`atomic-reference/1`](maps.md#capabilities-of-a-server). Otherwise the first operation throws
  `UnsupportedCapabilityException` and changes nothing. With several servers, each operation goes to one that
  is ready and is never sent twice by the client: an HTTP answer lost during a change throws `UnknownOutcomeException`.
- **Without CP members**, the call throws `IllegalStateException`: at once on a member, at the
  first operation on a client.

There is no variant with a function nor an asynchronous one: loop on `get` and `compareAndSet`.

Demo: `./gradlew demo -Pdemo=cp-reference`.

### Count down latches

`legio.countDownLatch(name)` gives a `LegioCountDownLatch`: a count that all the cluster shares, and whose
waiters go on together once it reaches zero. The same code runs on a member, a lite member and a
[Nuntius client](../../legio-nuntius/README.md#countdown-latch). On a member,
`legio.cp().countDownLatch(name)` gives the same latch.

```java
LegioCountDownLatch loads = legio.countDownLatch("loads-2026-12-31");
loads.trySetCount(3);                               // before the three loads start

// each load, once, when its work is done:
loads.countDown();

// whoever needs the three loads:
if (!loads.await(Duration.ofMinutes(5))) {
    // a load is late, or its member died before it counted: loads.getCount() are missing
}
```

| Operation | Answer | What one call sends |
|---|---|---|
| `trySetCount(count)` | `true` if this call set the count, `false` if it was not zero | One Raft command |
| `countDown()` | nothing | One linearizable read, then one Raft command if the count is not zero |
| `getCount()` | what is left to count | One linearizable read, without a log entry |
| `await(timeout)` | `true` at zero, `false` once the time has passed | One linearizable read, then a wait on the leader, without a log entry |

- **Initial count.** The count is zero until `trySetCount`, and `await` then returns `true` at once: set the
  count before anyone waits. It goes from 1 to `Integer.MAX_VALUE`, and `countDown` never takes it below zero.
- **Rounds.** At zero, `trySetCount` can open another round under the same name. The rounds do not mix: a
  caller waits for the end of the round it found open, even if the next one opens at once, and a
  `countDown` delayed by a failure never counts in a later round than the one it found open. A call made after the
  next round has opened belongs to that one: with parties that can be late, use one name per round, as the date above.
- **Wait.** From 0 to 300 seconds, on every member and client. A change of leader does not end it. If no
  majority answers for `operationTimeout`, `await` throws a `LegioException`, which can come later than its limit.
  Beyond 300 seconds, call it again: with one name per round, no end can be missed.
- **Failures.** The member sends a command again after a lost answer, for `operationTimeout`: it is applied
  once and keeps its first answer. Without an answer from a majority, or if its thread is interrupted, a change
  throws `UnknownOutcomeException`: it is applied once or not at all, possibly shortly after. Do not call
  `countDown` again then: if the first call counted, the second would count for another party, and release the
  callers too early. Any other `LegioException` means that the count was not changed.
- **Dead members.** The count belongs to nobody. What a member counted stays when it dies, and nobody counts in its
  place: always give `await` a limit that suits the work. A round nobody ends stays open, in memory, on every CP
  member: to close it, call `countDown` until `getCount()` is zero, which releases its waiters.
- **Restart.** With persistent CP groups an open round outlives a restart of the whole cluster. In memory only, it is
  lost with the last CP member, and the count is zero again: a caller still waiting may then go on.
- **From Nuntius.** The client needs the operator token and a server that offers
  [`count-down-latch/1`](maps.md#capabilities-of-a-server). Otherwise the first operation throws
  `UnsupportedCapabilityException` and changes nothing. A wait holds one HTTP request, which the client never sends
  twice: if its server stops, `await` throws a `LegioException`.
- **Without CP members**, the call throws `IllegalStateException`: at once on a member, at the
  first operation on a client.

Demo: `./gradlew demo -Pdemo=cp-latch`.

### CP maps and transactions

`legio.cp().map(nom)` gives a `CpMap<K, V>`: a small map replicated by Raft, which all
members see the same way. It is not a `LegioMap` (which stays AP and distributed): each CP member
holds the whole map in memory and each write goes through the leader, so reserve it for small
data that must never diverge (balances, configuration, assignments).

```java
CpMap<String, Long> comptes = legio.cp().map("comptes");
comptes.put("alice", 100L);                  // returns the old value
comptes.compareAndSet("bob", null, 0L);      // expected null: absent key
comptes.transact(tx -> {                     // several keys, all or nothing
    long a = tx.get("alice");
    tx.put("alice", a - 10);
    tx.put("bob", tx.get("bob") + 10);
});

Long deja = comptes.putIfAbsent("carol", 50L); // null: this call opened the account, otherwise its balance
comptes.set("carol", 60L);                   // like put, without bringing back the old value
comptes.delete("carol");                     // like remove, without bringing back the old value
```

- **Operations.** `get`, `containsKey`, `size` and `keySet` are linearizable reads (ReadIndex,
  without a log entry); `put`, `putIfAbsent`, `set`, `remove`, `delete` and `compareAndSet` are writes,
  one Raft command each. Keys and values
  go through the serializer of the node; two values are equal when their bytes are.
- **One creator per key.** `putIfAbsent` writes only an absent key and returns `null`. If the key is present, it
  changes nothing and returns the value it has. The group decides when it applies the command, there is no read before: among
  concurrent calls, from any members, exactly one gets `null`. A removed key is absent again.
- **Writes without an answer.** `set` and `delete` do what `put` and `remove` do, and the old value does not
  travel: the group answers one byte. Prefer them when the values are large and the old one is of no use.
- **Optimistic transactions.** Each read of a transaction brings back the value and the version of
  the key (the log index that wrote it); the writes stay in the transaction. At the end,
  a single command carries the versions read and the writes: the group applies it whole if
  no version has changed, otherwise refuses it whole, and the transaction starts again after a short
  random pause, up to 20 times (`transactAndGet(essais, ...)`), then throws
  `CpConflictException`. Transactions are serializable. A transaction that only reads
  does not go through the log.
- **Pitfalls.** The function can run several times: no side effect. An exception cancels it
  (nothing is applied) and propagates. Its reads can come from different instants: if they
  look inconsistent, the validation fails and it starts again; act only after it returns.
- **Several maps.** All CP maps live in the same Raft group (`legio.cp.maps`):
  `tx.on(autreMap)` extends the transaction to another map, validated with it.
- **Idempotence.** Each write carries a transaction identifier. Without a response in time, it
  is submitted again with the same identifier (3 times) and the group applies it only once, with the
  response of the first time: a `putIfAbsent` whose response was lost still returns `null`, never its own value.
  The group keeps the response for 5 minutes, within the limit of 10,000 responses and 4 MiB (the response of a `put`
  contains the replaced value). Beyond that, the oldest ones are forgotten: a repeated submission
  whose response may have been forgotten applies nothing.
- **Unknown outcome.** In that case, and if no submission gets a response, the write throws
  `UnknownOutcomeException`: it is applied once or not at all, possibly shortly after. Read the key before you
  call again: a second call is a new write, and a second `putIfAbsent` can find the value of the first.
  A value of its own for each caller (a name, a UUID) tells them apart.
- **From Nuntius.** [`client.openSession(...)`](../../legio-nuntius/README.md#remote-compute-and-cp-sessions)
  reads and writes the maps that hold text, or a type that a `Codec` writes as text. `putIfAbsent`, `set` and `delete` need a server
  with the capability `cp-map-writes/1`. A transaction is written as a list of expected and new values.
- **Upgrade from 0.9.0.** The log and the snapshots on disk open unchanged, once
  [every member runs this version](../guides/upgrade.md).

Demo: `./gradlew demo -Pdemo=cp-transactions`.
