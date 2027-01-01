<!-- Keep in sync with README.fr.md. -->

# legio-offheap

[Français](README.fr.md)

Map entries outside the Java heap, in native memory, through the Foreign Function & Memory API
(`java.lang.foreign`): the garbage collector neither scans nor copies them, so a member
keeps gigabytes of entries with a small heap and short pauses.

- **Depends on**: [`legio-core`](../legio-core/README.md) (exposed as `api`). No external
  library. JPMS module `io.fginc.legio.offheap`.
- **Java 25**, like all of Legio. **Optional**: only an application that keeps off-heap maps
  adds it; the core stays without dependencies. No JVM flag is necessary (no `--enable-native-access`:
  the module calls no restricted method), and `-XX:MaxDirectMemorySize` does not apply.

## Usage

Use the [version of the cluster](../docs/REFERENCE.md#gradle-dependency-and-publishing).

```kotlin
dependencies { implementation("io.fginc.legio:legio-offheap:$legioVersion") }
```

The module on the classpath (or the module path) is enough: the core finds its provider
(`OffHeapStores`) through `ServiceLoader`. Then name the maps to keep off-heap, and bound the
native memory of each member:

```java
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .map("sessions", MapConfig.builder().storage(MapConfig.Storage.OFF_HEAP).maxSize(5_000_000).build())
        .offHeapMaps("cache-*")          // LEGIO_OFFHEAP_MAPS
        .offHeapMaxBytes(8L << 30)       // LEGIO_OFFHEAP_MAX_BYTES: 8 GiB at most (default: no limit)
        .build());
```

The other maps stay in the heap; an off-heap map can also be persistent (the journal stays
on disk, the copy in memory is native). **Without `offHeapMaxBytes`, nothing bounds this memory**
except the machine or the container: set it. Past 7/8 of the limit, a map that has a `maxSize`
evicts; at the limit, a map without `maxSize` refuses the write, and a removal always goes through. The node
closes the store when it stops and gives all its memory back. See the section
[Off-heap storage](../docs/reference/maps.md#off-heap-storage) of the reference.

For persistent maps, use matching versions of `legio-core` and `legio-offheap`.
The store reserves the memory before the append to the journal. A custom store that can throw
`StoreFullException` must implement `PartitionStore.putAfter` and refuse before it calls
`beforePublish`. See also the [recovery of an old journal](../docs/reference/maps.md#off-heap-storage).

To put all the maps of a node off-heap, `OffHeapPartitionStore` also serves as a
`partitionStore`:

```java
long max = 8L << 30;
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .partitionStore(n -> new OffHeapPartitionStore(n, max))
        .build());
```

`reservedBytes()`, `usedBytes()` and `maxBytes()` tell what it holds.

## What is kept and how

| | Heap (default) | Off-heap |
|---|---|---|
| Key, value, version (HLC, author), expiration, last access and reads | Java objects | one native record of a 56-byte header + key + value, rounded up to 8 |
| Index | one `HashMap` per partition and map | native hash table, open addressing, 16 bytes per slot, filled from 1/8 to 3/4 |
| Cost per entry beyond the key and value bytes (measured) | ≈ 175 bytes | ≈ 90 bytes |
| Java objects per entry | 6 to 7 | none (one object per partition and map) |

- **Memory.** Per partition and per map, a log of records in chunks of
  4 KiB to 1 MiB depending on the size of the map, and a separate chunk for an entry of more than 256 KiB.
  Replacing or removing an entry leaves a dead record; an entirely dead chunk is given back
  to the system at once, and the chunks of a map in a partition are compacted when half of
  their bytes are dead. Removing a map, emptying a partition (it has migrated elsewhere) or closing the
  store gives its memory back at once.
- **Limit.** `maxBytes` bounds the native memory held (chunks and indexes). A write that
  asks for more first compacts the map in the partition, then throws `io.fginc.legio.spi.StoreFullException`
  without changing anything: the entry keeps its previous version. Compaction can exceed the limit
  by one chunk while it empties those that it frees.
- **Threads.** One read-write lock per partition: the reads of a partition run in
  parallel, the writes are exclusive. Memory is freed only under the write lock
  of its partition, and each chunk has its own shared arena: an access to a freed chunk throws an
  exception instead of reading memory that was given back.
- **Copies.** A read copies the key and the value into the heap; key comparisons, counts,
  statistics, accesses and compaction work on the native memory. `forEach` copies the entries
  in slices of 1 MiB under the lock, then calls the action outside the lock: the whole partition is in
  the heap only if the action keeps it.

## Measurements

`./gradlew :legio-offheap:bench -Pstore=heap|offheap -Pentries=10000000 -PvalueBytes=128 -Pheap=8g`
loads the store, then reads (80%) and replaces (20%) entries for 30 s on 4 threads, each on
its own partitions. Pauses are measured by the notifications of the garbage collector (G1, JDK 25); the
`-Xlog:gc` log is in `build/bench-<store>-gc.log`. The machine has 14 cores and is shared (load of 30 to 50 during
the measurements): the throughput varies by ±25% from one pass to the next.

| 16 B keys, 128 B values | Heap, `-Xmx8g` | Off-heap, `-Xmx1g` |
|---|---|---|
| 10 million entries: heap after loading | 3,046 MiB | 4 MiB (+ 2,236 MiB native) |
| Bytes per entry (heap + native) | 319 | 235 |
| Mixed throughput, 3 passes | 9.2 / 9.1 / 7.8 M op/s | 8.2 / 9.5 / 5.8 M op/s |
| Pauses in 30 s of mixed load | 25 to 27, 2.9 to 3.7 s in total, max 276 to 300 ms | 56 to 93, 0.10 to 0.16 s in total, max 11 to 12 ms |
| Loading: pauses | 7, ≈ 1 s in total, max ≈ 200 ms | 4, < 20 ms in total |

| 20 million entries | Heap, `-Xmx14g` | Off-heap, `-Xmx1g` |
|---|---|---|
| Heap after loading | 6,101 MiB | 4 MiB (+ 4,404 MiB native) |
| Mixed throughput | 5.2 M op/s | 7.4 M op/s |
| Pauses in 30 s of mixed load | 22, 3.7 s in total, max 366 ms | 73, 0.11 s in total, max 29 ms |
| Loading: pauses | 10, 4.0 s in total, max 664 ms | 7, 63 ms in total, max 48 ms |

The remaining off-heap pauses are those of the temporary objects (copies of the values read) in a
one-gigabyte heap. The throughput stays of the same order as on the heap: a read copies the value, a
write copies it again off-heap, but there are no objects to allocate for the index and no copy by the
garbage collector.

## Tests

- `OffHeapPartitionStoreContractTest`, `OffHeapLimitedContractTest`: the common contract of the stores
  (`io.fginc.legio.testing.PartitionStoreContract`, in the test fixtures of the core, also passed by the
  on-heap store and the journal of the persistent maps), including 20 seeds of 3,000 random
  operations compared with an ordinary `Map`, without a limit and with a limit that forces compaction.
- `OffHeapMemoryTest`: memory given back (map removed, partition emptied, store closed), fragmentation
  bounded under 200,000 writes and removals, refusal beyond the limit without changing anything, access to
  a freed chunk refused.
- `OffHeapConcurrencyTest`: 4 writers and 4 readers on the same partitions for 3 s
  (writes, removals, `removeMap`, `clear`); no value read is torn or freed.
- `OffHeapSimulationTest` (task `:legio-offheap:simTest`, outside `test`): simulated cluster
  (5 seeds by default, `-Dlegio.sim.seeds=N`, `-Dlegio.sim.firstSeed=F`) with
  failure, expiration, eviction, arrival and departure of members; all the data is reread
  exactly and the memory of each store is given back when its member stops. Counter-check: the
  same scenario fails with a store that loses the tombstones.
