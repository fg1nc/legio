<!-- Keep in sync with jdbc-cdc-bench.fr.md. -->

# JDBC writes and CDC capture on three JVMs

[Français](jdbc-cdc-bench.fr.md)

From the root of the repository, with a JDK 25, run the three scenarios separately.
The [program](../../legio-bench/src/jdbcCdc/java/io/fginc/legio/bench/JdbcCdc.java) creates a temporary cluster
on the loopback interface and stops its members at the end of each command.

```sh
./gradlew --console=plain :legio-bench:jdbcCdc
./gradlew --console=plain :legio-bench:jdbcCdc --args='200 6 compare'
./gradlew --console=plain :legio-bench:jdbcCdc --args='failover'
```

## Throughput and delivery delay

The three data members have 13 partitions and one backup copy. The first JVM
runs the JDBC client and the CDC reader. The timestamps therefore use the same monotonic
clock. The second JVM hosts the JDBC gateway, the third one the automatic capture.
The bench compares two Legio tables with the same schema and the same keys. Only the second one
is captured. The cost includes the concurrent reader and its replicated acknowledgments.

A single connection sends prepared `INSERT` statements, one by one, then in batches of 20. After
40 warm-up rows per variant, four rounds of 200 rows alternate the order of the
tables. To change these two parameters, add for example `--args='400 6'`.
The program checks the JDBC counts, the keys and values of the events, the duplicates
and the catch-up of the 13 partitions. Under a high load, the log bounded to 512
records per partition can expire. The test then reports a failure.

## Grouped reads

The `compare` mode alternates two readers on **the same captured table**. The `single`
reader queries the partitions one by one. The `grouped` reader groups the reads
of the positions and of the images by owner. The acknowledgments stay individual.
Here are the medians of [six rounds of 200 rows](../../legio-bench/jdbc-cdc-readers-011.csv).

| Rows per call | Reader | Rows/s | CDC p50 (ms) | CDC p95 (ms) | Final catch-up (ms) |
| ---: | :--- | ---: | ---: | ---: | ---: |
| 1 | single | 178.56 | 9.02 | 22.38 | 5.69 |
| 1 | grouped | 174.29 | 6.91 | 16.12 | 3.78 |
| 20 | single | 403.31 | 33.67 | 62.15 | 8.90 |
| 20 | grouped | 362.08 | 31.78 | 63.26 | 5.22 |

The 4,960 rows were checked, with no remaining lag. Grouping reduces the
median delivery delay and the catch-up time. The write throughput decreases
in this trial, by 2% for single calls and by 10% for batches. The p95 for batches increases
slightly. The grouped reader stays optional.

The command without an argument now compares a table without capture and a table
with a grouped reader. Over [four rounds](../../legio-bench/jdbc-cdc-grouped-011.csv), the median throughput
goes from 130.82 to 120.66 rows/s for single calls and from 380.72 to 343.22 for batches.
The bench checked 1,680 rows per table and a lag of zero. The load of the host
varies between runs. Compare the variants within each trial.

## Reference before the grouped reader (f6a826f)

Linux, OpenJDK 25.0.5, four shared processors, two visible processors and 512 MiB
of maximum heap per JVM. The figures below are the medians of the four measurements of
each column of the [CSV file](../../legio-bench/jdbc-cdc-011.csv). The warm-up is excluded.

| Rows per call | Capture and reader | Rows/s | Call p50 (ms) | Call p95 (ms) | CDC p50 (ms) | CDC p95 (ms) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: |
| 1 | Without | 84.0 | 9.8 | 23.7 | — | — |
| 1 | With | 63.9 | 15.1 | 34.4 | 41.1 | 102.5 |
| 20 | Without | 263.0 | 67.3 | 145.9 | — | — |
| 20 | With | 140.2 | 124.0 | 267.8 | 90.2 | 214.3 |

- **Throughput** in rows per second, including the preparation of the parameters, until the
  last JDBC call returns. The final catch-up is measured separately in `drain_ms`.
- **Call** in ms for a whole `executeUpdate` or `executeBatch`. Each round
  contains only ten batches, so the p95 per batch is the maximum of the round.
- **CDC** in ms between the start of the call and the arrival of each row in the processing
  function. A row can arrive before its batch returns. This delay includes
  the sequential read of the partitions and excludes the final acknowledgment of the reader.

With the capture, batches give here 2.2 times the throughput of single calls. In return,
the median delivery delay goes from 41 to 90 ms. Compared with the table without capture,
batches lose 47% of median throughput. The drop appears in all four rounds.
For single calls, the median drops by 24% but the direction of the difference changes with
the round. This small sample therefore does not establish a stable overhead for single calls.

The two tables each contain 1,680 rows, warm-up included.
The 13 cursors reached the end of their log. The JVMs share the hardware,
the loopback interface and a single producer. Repeat the measurement with the row sizes,
the concurrency and the network of the target deployment.

## Loss of the primary and of the collector

The `failover` scenario chooses a key whose primary is the JVM in charge of the
capture. It checks an insertion, then forcibly stops this JVM. The timer
runs from the stop request to the reconstruction of the row on the same subscription,
after `RESET`, `UPSERT` and `READY`. The JDBC connection stays open on the gateway.
The test then requires the reader to observe the update and the deletion.

Two trials gave 3,725 ms (partition 11) and 3,548 ms (partition 6).
The first one came before the integration of the new queue, the second one included it. The time includes the detection of the departure and the reconstruction of an
image of one row. This test measures neither the recovery of a large table, nor the fate
of a write in flight. [The recovery](../../legio-stream-client/README.md#resume-the-capture-on-another-member)
restores the current state. Several intermediate changes can merge into one.

With the grouped reader, a new trial gave 1,064 ms (partition 6).
The same subscription received the reconstruction, then the update and the deletion.
