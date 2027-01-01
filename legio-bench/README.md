<!-- Keep in sync with README.fr.md. -->

# Legio measurements

[Français](README.fr.md)

The [JDBC and CDC bench](../docs/guides/jdbc-cdc-bench.md) measures the writes and checks the recovery on three JVMs.

## Distributed ranking over one million cities

With a JDK 25 that includes JFR, from the repository root, run the
[standalone bench](src/ranking/java/io/fginc/legio/bench/Ranking.java).

```sh
./gradlew :legio-bench:ranking
```

Three JVMs communicate over the loopback. The lite coordinator submits the actions
to the two data members. The bench prints the plans, checks the top 10 without a cache
with `countBy(...).entries().takeOrdered(10, ...)`, then starts the count again to
cache the totals on the members. It then compares `takeOrdered`,
`takeOrderedAsync` and `collect` on the same totals. The two Java control sorts
run afterwards, outside the measurement, on the collected results and on the expected
totals, which are computed independently.

The source spreads 1,510,000 orders over 32 partitions. Each city receives one
order, the first half receives a second one and `city-0` receives 10,000 more.
The sort breaks ties by ascending name, in the order of `String.compareTo`.
The four results match. After `city-0` (10,002), the nine cities with two
orders have the suffixes `1`, `10`, `100`, `1000`, `10000`, `100000`, `100001`,
`100002` and `100003`.

### Record of December 23, 2026

Apple M4 Pro, macOS arm64, Temurin 25.0.5.1, four visible
processors and a 2 GiB maximum heap per JVM. All the values are in **bytes**.

| Action | Received by the coordinator | Initial heap | Observed heap peak | Shuffle written | Shuffle read remotely |
|---|---:|---:|---:|---:|---:|
| Count and top 10 without cache | 14,463 | 12,078,832 | 23,613,168 | 34,280,173 | 17,024,093 |
| Count and caching | 15,040 | 12,271,536 | 14,368,688 | 34,277,800 | 17,024,093 |
| `takeOrdered` on cache | 7,457 | 12,337,496 | 13,386,072 | 7,631 | 3,814 |
| `takeOrderedAsync` on cache | 5,223 | 12,371,512 | 13,420,088 | 7,631 | 3,814 |
| `collect` on cache | 22,899,137 | 12,299,792 | 240,037,848 | 0 | 0 |

- The coordinator adds up the bytes read from sockets during each action
  (JFR `jdk.SocketRead` events that end in this interval). This includes the
  control messages and excludes the TCP headers. The bench fails if a ranking
  receives at least one byte per city, a threshold far below the size of the serialized names.
- The last two columns add up the differences of `DatasetStats` on the data
  members, excluding replication and the return of the results. On cache, each of the 32 tasks
  offers at most ten candidates to the merge. The plan without cache allows
  adaptive coalescing of the partitions and can run fewer tasks.
- The used heap of the coordinator is read after a GC request, then every
  5 ms and at the end of the action. Shorter peaks can escape the record.
  The figures of one pass vary with the GC and the background traffic. The memory of the
  two data members, the memory of the cache and the native memory are not measured.
- When the temporary cluster closes, the coordinator can report the departure of the
  last data member. This message comes after the checks.

## JMH measurements

`./gradlew :legio-bench:jmh` runs one fork per case, two seconds of warm-up and
three measurements of one second. To reproduce the short record below, use

```sh
./gradlew :legio-bench:jmh --args="-f 1 -wi 1 -i 2 -w 300ms -r 300ms -jvmArgs -Xmx3g"
```

Apple M4 Pro, macOS arm64, Temurin 25.0.5.1. One thread, 16 keys
in rotation, sockets on the loopback. The times include the cost of the map
for the set/get cycle of the three serializers. Read and write of 100 MB and
sum of one million entries on one member. Preparation is excluded from the measurements.

These short averages were taken while other tests were running. To compare a PR,
run both revisions again on the same idle machine with the full profile.

| Operation | Bytes | Format | Members | µs/op |
|---|---:|---|---:|---:|
| aggregate | — | — | 1 | 30682.517 |
| get | 100 | — | 1 | 0.116 |
| get | 100 | — | 3 | 57.998 |
| get | 10000 | — | 1 | 0.574 |
| get | 10000 | — | 3 | 87.508 |
| get | 1000000 | — | 1 | 23.201 |
| get | 1000000 | — | 3 | 363.431 |
| merge | 100 | — | 1 | 0.300 |
| merge | 100 | — | 3 | 280.960 |
| merge | 10000 | — | 1 | 2.598 |
| merge | 10000 | — | 3 | 316.702 |
| merge | 1000000 | — | 1 | 186.664 |
| merge | 1000000 | — | 3 | 1494.306 |
| put | 100 | — | 1 | 0.150 |
| put | 100 | — | 3 | 196.103 |
| put | 10000 | — | 1 | 1.462 |
| put | 10000 | — | 3 | 245.859 |
| put | 1000000 | — | 1 | 102.953 |
| put | 1000000 | — | 3 | 1536.706 |
| read | — | — | 1 | 2165.880 |
| roundTrip | — | compact | 1 | 0.306 |
| roundTrip | — | custom | 1 | 0.239 |
| roundTrip | — | java | 1 | 0.694 |
| set | 100 | — | 1 | 0.148 |
| set | 100 | — | 3 | 165.976 |
| set | 10000 | — | 1 | 1.160 |
| set | 10000 | — | 3 | 193.976 |
| set | 1000000 | — | 1 | 52.184 |
| set | 1000000 | — | 3 | 718.478 |
| write | — | — | 1 | 6160.913 |
