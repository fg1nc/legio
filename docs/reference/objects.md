[Legio guides](../README.md) / [Reference](../../REFERENCE.md) · [Français](objects.fr.md)

<!-- Keep in sync with objects.fr.md. -->

# Distributed objects

`legio.objects()` lists the named objects of a cluster, measures one of them, and destroys it. The same calls work on a
member and with Nuntius.

## Try it

```java
static void retire(Legio legio, String queue) {
    DistributedObjects objects = legio.objects();
    for (var object : objects.list(DistributedObjects.QUEUE).objects()) {
        long waiting = objects.statistics(object).cluster().get("elements");
        System.out.println(object.name() + ": " + waiting);
    }
    objects.destroy(DistributedObjects.QUEUE, queue);   // true: it held something
    objects.destroy(DistributedObjects.QUEUE, queue);   // false: nothing is left, calling again is harmless
}

try (LegioNode node = LegioNode.start(); Legio client = Nuntius.connect(uri, operatorToken)) {
    retire(node, "orders-2025");
    retire(client, "orders-2026");
}
```

Run `./gradlew demo -Pdemo=objects` to see a queue destroyed and its name used again.

| | Data member | Lite member | Nuntius, one server | Nuntius, several servers |
|---|---|---|---|---|
| `list`, `statistics`, `destroy` | yes | yes | yes | yes |
| Condition | none | none | operator token, a server that offers `objects/1` | the call goes to a server that offers `objects/1` |

## Types

An object has a type and a name. Two objects of different types may share a name: destroying the queue `orders` leaves the
map `orders`. An object exists while it holds something. Opening a handle creates nothing.

| Type | Object | `cluster` measures | `local` measures |
|---|---|---|---|
| `map` | `map(name)` | entries, memory, hits, misses, writes, removals, listeners and the others of `stats()` | the same, for the member that answers |
| `queue`, `topic`, `ring-buffer` | `queue`, `topic`, `ringBuffer` | `elements`, `capacity`, `bytes`, `oldest-sequence`, `next-sequence` | none |
| `multimap` | `multiMap` | `keys`, `bytes` | none |
| `list` | `list` | `elements`, `bytes` | none |
| `replicated-map` | `replicatedMap` | none | `entries`, `listeners` |
| `set` | `crdtSet` | none | `elements`, `listeners` |
| `counter` | `counter` | none | `total`, `listeners` |
| `lock` | lock of a CP session | `holds`, `waiters` | none |
| `semaphore` | semaphore of a CP session | `available`, `held`, `waiters` | none |
| `atomic-long` | CP counter | `value` | none |
| `atomic-reference` | `atomicReference` | `bytes` | none |
| `count-down-latch` | `countDownLatch` | `count` | none |
| `cp-map` | CP map | `entries`, `bytes` | none |

`DistributedObjects` has a constant per type. The types from `queue` to `counter` need the module
[`legio-collections`](../../legio-collections/README.md), the last six need CP members. A cluster that lacks them does not
list them and refuses their names with an `IllegalArgumentException`. A server newer than the client may list other types.

**Local or cluster.** `cluster()` measures the whole object: every member gives the same answer. `local()` is what the member
`observer()` alone knows, its own copy or what it did since it started: another member gives other values. Never add
one group to the other. The structures that every member copies have local measures only, because their copies agree
[a little later](services.md#counters-and-sessions).

**Complete or not.** `list().complete()` is `false` when a part of the cluster did not answer: objects may be missing. `statistics`
throws a `LegioException` in the same case, instead of a partial number.

## What a destruction does

`destroy` removes the content from every member, from the backups and from the disks. **It cannot be undone.** The name can be used
again at once, for an empty object.

`destroy` returns once every copy has confirmed: any member can then stop without bringing the content back. Replicated maps, sets and
counters have a copy on every member. For them it returns once each member has confirmed or could not be reached, and the
latter learn of the destruction from the others.

| Subject | After the destruction |
|---|---|
| Handles already open | still valid, on every member and client. The next write creates a new object, and its writer sets the capacity again |
| Listeners | still registered, they follow the new object |
| Item listeners of a queue or a set | one removal per element destroyed |
| Entry listeners of a map or a replicated map | a map gives no event, as for `clear`. A replicated map gives one removal per key |
| Topic listeners and feeds | with the first message of the new topic, a loss whose number is unknown (-1) |
| Readers of a ring buffer | `SequenceGoneException` for the former positions. No sequence is given twice |
| A traversal of a list in progress | `ConcurrentModificationException`, as when another program changes the list |
| [Query caches](maps.md#query-cache) open on the map | emptied, then they follow the new map |
| A read or a write in progress | done before the destruction, and then destroyed, or done after it, in the new object |
| A wait for an element | goes on, and receives an element of the new object |
| A lock or permits in use, or waited for | `IllegalStateException`, nothing changes |
| A latch above zero | `IllegalStateException`, nothing changes: its waiters would take the destruction for the end of the count. Count it down instead. At zero nothing is left to destroy |
| Fencing tokens | keep growing after the destruction |
| An open transaction that read the CP map | refused when it commits |
| The database behind a map | untouched, like its writes still pending. A later read may load the value again |

`destroy` answers whether the object held something. Call it again after a failure: what is already destroyed stays destroyed.

| Failure | Meaning | What to do |
|---|---|---|
| `UnknownOutcomeException` | a copy did not confirm in time: a part of the object may be left | call again |
| `IllegalStateException` | the lock or the semaphore is in use, or the latch is above zero | release it, or count it down |
| `IllegalArgumentException` | unknown type, invalid name, or a name reserved by Legio | correct the call |
| another `LegioException` | refused, nothing changed: older member still there, passive cluster, [too few members](cluster.md#split-brain-protection), missing right | lift the cause |

## Nothing comes back

A copy that missed the destruction, because its member was cut off or stopped, does not bring the content back when it returns.
What it holds is compared with the destruction, and dropped.

| Family | What survives of the writes made on the other side of a cut |
|---|---|
| Maps, replicated maps, sets | those made after the destruction, as for any [removal](cluster.md#conflicts-between-copies) |
| Queues, topics, lists, multimaps, ring buffers, counters | none made in the former object, even later: they contain its former elements |
| Locks, semaphores, latches, atomic values, CP maps | no such write exists: without a majority a CP member changes nothing |

For maps, queues, topics, lists, multimaps and ring buffers, the destruction is remembered for `tombstoneTtl`, 10 minutes by default, like
a removal. A member that stayed stopped for longer [discards its own copy](maps.md#persistent-maps). A member that ran cut off for longer
can bring entries back: after such a cut, call `destroy` again. For replicated maps, sets and counters
the destruction is remembered for as long as the cluster runs: it costs a few dozen bytes per destroyed name.

The dates come from the clocks of the members. Keep them synchronised: an entry written by a
member whose clock is ahead may count as written after the destruction.

A backup file made earlier still holds the content. Restored while the destruction is remembered, its entries are refused, as for
[removed entries](maps.md#persistent-maps). Restored later, it brings the map back.

## Rights and trace

Over HTTP, the three operations need the operator token, whatever the rights given to a client on the map. Without a
configured token, `list` and `statistics` answer on the loopback interface and `destroy` is refused.

`destroy` takes one exact name. No character is a pattern: `orders*` destroys the object called `orders*` and no other.
Names that start with `__legio` are neither listed nor destroyed.

The [administration audit](../guides/audit.md) records `object.destroy`, without the name. The member that ran it writes the type and the
name in its log.

## Over HTTP

Nuntius uses the capability `objects/1`, which the server [announces](maps.md#capabilities-of-a-server). It reaches every type
of the table above, with the same results as a member. An older server changes nothing and gives an
`UnsupportedCapabilityException`. The routes are in the [HTTP contract](../../clients/openapi.yaml), under `/portable/object/`.
The Python client offers the same operations with `client.objects()`.

During an update of the cluster, `destroy` is refused until every data member has a version that knows it. For the CP types, update every
CP member before the first `destroy`: until then a `list` can be incomplete.

## Not covered

- Jobs, schedules, detached computations and streams have owners and running tasks. Use `cancel`, `removeJob` and `cancelStream`.
- [File trees](files.md) have their own deletion.
- A JCache cache keeps [`destroyCache`](../../legio-jcache/README.md).
