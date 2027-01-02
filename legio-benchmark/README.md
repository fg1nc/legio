<!-- Keep in sync with README.fr.md. -->

# legio-benchmark

[Français](README.fr.md)

This module runs the same operations on Legio and on another product, feature by feature,
with JMH: Hazelcast Community Edition for a cluster, Caffeine for a cache in a single JVM.
To measure Legio alone, see [`legio-bench`](../legio-bench/README.md).

## Run

From the repository root, with a JDK 25:

```sh
./gradlew :legio-benchmark:benchmarkLocal        # Spring cache of a single JVM, against Caffeine: 10 minutes
./gradlew :legio-benchmark:benchmarkCollection   # queues, logs, sets, counters, replicated maps: 1 hour
./gradlew :legio-benchmark:benchmarkMap          # the maps: 2 and a half hours
./gradlew :legio-benchmark:benchmark             # everything, one after the other
```

Each round waits until the machine is quiet, ten minutes at most. To start it in the evening and let
the bench wait for its moment, give it more time:

```sh
./gradlew :legio-benchmark:benchmark -Pbenchmark.wait=480
```

| Option | Effect | Default |
|---|---|---|
| `-Pbenchmark.rounds` | Full rounds | 5 |
| `-Pbenchmark.wait` | Wait for a quiet machine before each round, in minutes | 10 |
| `-Pbenchmark.quiet` | Processors that the other programs may use | 1.5 |
| `-Pbenchmark.results` | Folder of the history | `legio-benchmark/results` |
| `-Pbenchmark.quick` | Checks in twenty minutes that everything works; its figures are worth nothing and go to `build/quick` | |
| `--args="MapOperations.get -p bytes=100"` | JMH arguments, for one family: a single measurement, a single parameter | everything |

## Read the results

Each run creates a dated folder in `legio-benchmark/results`, which Git ignores:

- `summary.md` compares the two products, then Legio with its previous measurement on this machine.
  The "Better" column names a product only if all its rounds beat all those of the other;
- `scores.csv` keeps the figures for the next runs, `round-*.json` the JMH details,
  `logs` the logs of the members.

Compare two runs only on the same machine. The header gives the processors used by the
other programs: above two, measure again.

## What is compared

| Feature | Legio | Hazelcast | Note |
|---|---|---|---|
| Map | `memberMap` | `IMap` | Same guarantees |
| Queue | `memberQueue` | `IQueue` | Same guarantees |
| Bounded log | `memberTopic` | `Ringbuffer` | Same guarantees |
| Replicated map | `memberReplicatedMap` | `ReplicatedMap` | A copy on each member, eventual convergence |
| Counter | `counter` | `PNCounter` | Eventual convergence on both sides |
| Set | `memberSet` | `ISet` | **Different guarantees**: a copy on each member and eventual convergence for Legio, one owner and one backup copy for Hazelcast |
| List | — | `IList` | Not compared yet: Legio has `list(name)` |
| Compute | — | — | To come |

In a single JVM, `benchmarkLocal` goes through the Spring `Cache` interface, the one behind `@Cacheable`,
with `LegioCacheManager` on one side and `CaffeineCacheManager` on the other. **The two do not return the
same thing**: Legio keeps the serialized value and returns a new object at each read, Caffeine
returns the object it received.

| Measurement | Content |
|---|---|
| `MapOperations.get`, `set`, `put`, `increment` | One caller at a time: response time |
| `MapOperations.mixed`, `concurrentIncrement` | 64 callers: throughput, and response time under this load |
| `MapLifecycle.million` | One million entries of 100 bytes: memory per entry, copy included |
| `MapLifecycle.expiry` | 200,000 entries that live for ten seconds: write, then delay until the memory is released, three minutes at most. Neither of the two returns an expired entry |
| `MapLifecycle.eviction` | 400,000 writes to a map limited to 60,000 entries |
| `MapLifecycle.failure` | A member lost under load, killed (`KILLED`) or frozen with its connections open (`FROZEN`): stop, recovery, writes confirmed then lost |
| `LocalCache.get`, `put`, `getOrLoad`, `concurrentMixed` | An everyday object (record with five fields) among 100,000 |
| `LocalCache.content` | Share of reads served by a cache ten times smaller than the data, and memory per entry |
| `CollectionOperations` | Queues (empty, or with 1,000 items waiting) and logs: one caller, then 64. `queueAddAll` and `queueDrainTo`: batches of 10, 100 and 1,000 items |
| `CollectionCopies` | Replicated maps, sets and counters: one caller |

## Garbage collectors

This measurement concerns Legio alone. It compares Serial, G1 and ZGC on three data members: how long
they stop, and what the callers see of it.

```sh
./gradlew :legio-benchmark:benchmarkCollectors   # members of 4 GiB, three processors: 1 h 30
legio-benchmark/chart.sh                         # members of 1 GiB capped at 0.25 processor, in Docker: 1 h 45
```

Each round fills the maps, then sends operations alone, then operations with distributed computations.
The operations follow a timetable: their time counts from the moment they were due, so a pause
also delays those that queue behind it.

The chart requests 0.25 processor without capping it: a pod may use more when the node is free.
`LEGIO_BENCH_CPUS=2 legio-benchmark/chart.sh` changes the cap.

| Option | Effect | Default |
|---|---|---|
| `-Pbenchmark.rounds` | Full rounds | 3 |
| `-Pcollector.names` | Collectors | `Serial,G1,Z` |
| `-Pcollector.jvm` | JVM options of a member | `-Xmx4g -XX:ActiveProcessorCount=3` |
| `-Pcollector.entries`, `-Pcollector.accounts` | Entries under load, accounts that the computations read | 9,000,000, 500,000 |
| `-Pcollector.rate` | Operations per second, four reads for one write | 20,000 |
| `-Pcollector.computations` | Computations at the same time | 2 |
| `-Pcollector.seconds` | Length of a phase | 120 |

`chart.sh` takes the same options with `-D` in place of `-P`, and has its own defaults for the load.

The `collectors-…` folder contains `summary.md`, the figures of each round (`collectors.csv`), and the pauses
(`.gc`) and logs of each member. Set aside the rounds in which `processors of other programs` is high:
ZGC works beside the program and suffers more than the others when processors are short. `noise of the bench`
gives the longest delay of the load process itself: a wait below it proves nothing.

## Common rules


- For a cluster, three data members and one load process, each in its own JVM, on the loopback;
  2 GiB of heap, G1, three visible processors per member and four for the load. The load
  process keeps no data, except for `CollectionCopies`: Hazelcast refuses a replicated
  map to a member without data.
- The native API of each product, one synchronous backup copy, reads on the owner
  member, no local cache. Default settings for the rest, failure detection included.
- For Hazelcast, the JVM options of its documentation and the two settings that its performance
  guide recommends for byte arrays. Its usage report is turned off.
- A new cluster for each measurement. The first product changes at each round.

`-p backups=0` removes the backup copy of the maps: compared with the normal measurement, it gives the price of
this copy.

## Limits

A single machine runs all the processes: the bench compares the products, it does not tell what they
give on a real network. Each caller waits for its reply before the next call: a pause
therefore delays few operations, and the longest waits are underestimated.

## Add a feature

Add the operation to `Grid` and to its two implementations, then a JMH class whose name starts
with that of the family (`Map…`, `Collection…`, `Local…`). `check` compiles the bench without running it: an
API change that breaks it shows up at build time.
