[Legio guides](../README.md) / [Reference](../REFERENCE.md) · [Français](datasets.fr.md)

<!-- Keep in sync with datasets.fr.md. -->

# Datasets

To submit a plan from a cluster member, add
[`legio-dataset-client`](../../legio-dataset-client/README.md) and use
`DatasetClient.connect(node)`. The client prepares the plan and contacts
a Dataset coordinator. It can also serve as the entry point for SQL.

On each executor, add [`legio-dataset`](../../legio-dataset/README.md) and enable it with
`LegioConfig.builder().service(Datasets.SERVICE).build()`. Storage members
can keep the maps without an engine. The [first count with three JVMs](../../legio-dataset/README.md#count-a-map-without-storing-a-partition)
works with a single executor that holds no partition. For the recovery of tracked jobs,
still enable Dataset on all data members.

Each stage uses the executors that have all its [required capabilities](member-capabilities.md#capabilities-provided-by-connectors).
For example, a Parquet read on `legio:` needs Parquet and Files on
the same executor. The other Dataset members stay available for computation
on maps. See [the five-JVM trial](../../scripts/qualification/first-cluster/README.md#placement-with-five-jvms).

`Datasets.on(legio)` describes data processing in the style of Spark, without a driver:
**lazy** transformations on a map or a collection, computed by the members when an
action asks for a result.

```java
record Order(String customer, double amount) {}

KeyedDataset<String, Double> totals = Datasets.on(legio)
        .<String, Order>fromMap("orders")             // one partition per cluster partition
        .values()
        .toKeyed(Order::customer, Order::amount)
        .reduceByKey(Double::sum);                    // shuffle: sum on each side
totals.explain();                                     // the stages, nothing runs yet
totals.saveToMap("totals");                           // action: starts the job and waits

Map<String, Integer> words = Datasets.on(legio)
        .fromCollection(lines, 4)
        .flatMap(line -> Arrays.asList(line.split(" ")))
        .toKeyed(word -> word, word -> 1)
        .reduceByKey(Integer::sum)
        .collectAsMap();

long evens = Datasets.on(legio).range(0, 1_000_000, 8).filter(n -> n % 2 == 0).count();
```

- **Sources.** `fromMap(name)` reads a map where it lives (each partition on its primary),
  `fromMap(name, keys)` reads only these keys of it, whatever its size,
  `fromCollection(elements, slices)` splits a collection, `range(start, end, slices)` numbers.
- **Transformations.** `map`, `filter`, `flatMap`, `mapPartitions`, `keyBy`, `toKeyed`, `distinct`,
  `repartition`; on a `KeyedDataset`: `mapValues`, `filter`, `keys`, `values`, `entries`,
  `reduceByKey`, `groupByKey`, `partitionBy`, `join`. You choose the partitioning of a shuffle with
  `Partitioning.likeMaps()` (that of the maps, the default for a map) or `Partitioning.hash(n)`.
- **Actions.** `collect`, `count`, `reduce`, `foreach`, `collectAsMap`, `saveToMap`, each with its
  `…Async` variant, which returns a `CompletableFuture`.
- **Aggregations.** `commandes.statistics(Commande::centimes)` computes in one pass
  `count()`, `sum()`, `min()`, `max()` and `avg()`. The average divides the global sum by
  the total count. The synchronous actions `sum`, `min`, `max` and `avg` also accept
  a projection to a `long`. On an empty input, only the sum is zero; the other actions
  and `statistics` return an empty optional. An overflow of an intermediate sum or
  count makes the computation fail. Extrema alone sum nothing.
  `countBy(Commande::client)`, then, on data that is already keyed, `countByKey()`,
  `statisticsByKey(Commande::centimes)` and `aggregateByKey(Etat::depuis, Etat::fusionner)`
  stay distributed and lazy. Each row produces a serializable state and the associative
  merge runs before and after redistribution. An absent key produces no row.
- **Stages.** The plan is cut at each shuffle; the transformations between two shuffles run
  in one pass over each partition. `explain()` shows this split.
- **Sets.** `a.union(b)` keeps every occurrence. Two raw collections
  share a stage without redistribution. For the other plans, each side is redistributed
  round-robin, with no ordering guarantee. `a.intersection(b)` keeps one occurrence of each
  common value according to its serialized form, like `distinct()`. Each side removes
  duplicates by key with the same partitioning, then the join happens in place.
  Both operations stay lazy and require two sources from the same node.
- **Locality.** Each task runs where its input is: a partition read from a map on its
  primary, a shuffle partition on the member that keeps the most bytes of its blocks (at most
  twice its share of a stage’s tasks, so as not to overload a member). A `likeMaps()`
  shuffle whose keys stay in their partition is therefore read without going through the network.
  `Datasets.on(node).localStats()` counts, per member, the shuffle bytes written, read locally and read
  remotely.
- **Co-partitioning.** Two maps with the same key have each key in the same partition:
  `fromMap("clients").join(fromMap("soldes"))` does no shuffle, each task joins its partition
  of the two maps on its primary. A side already distributed like the join (a map, the result of a
  `reduceByKey`, `groupByKey`, `partitionBy` or `join` with the same partitioning, then `mapValues` or
  `filter`) is read in place; only the other side is shuffled. `toKeyed` or `keyBy` can change the
  keys and force a shuffle. `explain()` shows what moves.
- **Join a small table without moving the large one.** `grande.broadcastJoin(petite)` copies `petite` once
  to each member that computes the join, and reads `grande` where it is. The result is that of `join`.
  `broadcastLeftJoin` also keeps the entries of `grande` with no match, like `leftJoin`. No variant keeps
  those of `petite`: use `leftJoin` or `fullJoin`.

    ```java
    commandes.keyBy(Commande::pays).broadcastJoin(pays);                                   // 16 MiB at most
    commandes.keyBy(Commande::produit).broadcastJoin(produits, BroadcastLimit.bytes(100L << 20)); // 100 MiB
    ```

    The limit applies to the serialized keys and values, plus 8 bytes per entry. It is checked before any
    copy: beyond it, the action fails with the size found, or starts again as an ordinary join with
    `BroadcastLimit.withFallback(true)`. Plan for this size on the heap of each member, plus 20 bytes per entry at
    most, for each join of each running job. The copy is freed at the end of the job, even after a failure or
    a cancellation.

- **Failures.** The member that starts the action coordinates the job, whose state lives in the cluster: if this
  member goes down, another one resumes the job where it was. Shuffle outputs lost with a
  member, or whose file can no longer be read, are recomputed from the plan (lineage). Each partition of the result counts once,
  but a function can run several times: make `foreach` and the writes idempotent.
  `repartition` and `union` send each element to the bucket of its rank in its partition: a
  recomputed partition must return its elements in the same order. This is the case for maps (read by
  key), collections, files and caches; for a JDBC query, add an `ORDER BY`,
  and keep functions deterministic before these operations.
- **Sorted shuffle, spilling to disk.** Each map task sorts its output by key. It keeps it
  in memory as long as the node’s budget allows (`DatasetOptions.SHUFFLE_MEMORY`, 64 MiB by default,
  `LEGIO_SHUFFLE_MEMORY`); beyond that, it writes sorted batches to files (`DatasetOptions.SHUFFLE_DIR`, by default
  the temporary directory, `LEGIO_SHUFFLE_DIR`) then merges them into one file per output. The reduce
  tasks merge the sorted blocks and combine one key at a time: `reduceByKey`,
  `groupByKey` and `join` keep in memory only the values of one key, plus a range of each
  block read: the blocks are read in chunks, as the merge progresses, within the task’s share of the same
  budget (`shuffleMemory / taskConcurrency`, from 4 KiB to 1 MiB per block). A reduce partition
  can therefore exceed the heap. The blocks are merged in the order of the map partitions, whichever
  member keeps them: `reduceByKey` folds the values of a key in the order of the dataset, like
  `reduce`, and an associative function is enough (a concatenation gives the same result everywhere). The files of a job are deleted when it ends, the directory when the node stops.
- **Limits.** Functions are copied by Java serialization (same rules as for distributed
  computation). The result of a `collect` is returned whole to the submitter and must fit in its heap.
  Tasks group up to 256 KiB of records per entry in a reserved map, outside
  the job state. A larger record is written alone and must fit in one map entry.
  `groupByKey` keeps all the values of a key. An encrypted map cannot be read by tasks.
- **Job tracking.** `datasets.jobs()` lists the jobs of the whole cluster, from any
  member, most recent first: those that are running and those finished within about the last 10 min. Each
  `DatasetJob` gives its submitter, its coordinator (another member if it took over the job), its
  status (`RUNNING`, `SUCCEEDED`, `FAILED`), its dates, its error, and for each stage what it reads
  and writes, its tasks done out of the total (one per partition, or per group of small partitions and
  per chunk of a skewed partition when adaptive execution corrected the stage) and how many
  each member ran. Progress
  advances by wave of tasks (the job state is written at the end of each wave); a failed job
  no longer shows tasks done. Each call reads the states of all members again: query it
  every few seconds at most. The web console shows the same list (**Calculs** (Compute), **Exécutions** (Runs) tab).
- **Shared variables.** `datasets.broadcast(valeur)` writes a value once into the cluster;
  the functions that capture it carry only its identifier and each member reads it once,
  then keeps it in memory (`Broadcast.value()`, `destroy()` or `try` to remove it). An
  `Accumulator` (`datasets.counter()`, `datasets.accumulator(zéro, fusion)`) receives `add` calls in the
  functions; each task adds to its copy, and the member that created it merges the copies at the end
  of each action. Only the retained execution of each partition counts: a partition recomputed
  after a failure is not counted twice, a failed job adds nothing.

```java
try (Broadcast<Map<String, String>> pays = Datasets.on(legio).broadcast(paysParClient)) {
    Accumulator<Long> rejetées = Datasets.on(legio).counter();
    Map<String, Double> parPays = Datasets.on(legio)
            .<String, Order>fromMap("orders")
            .values()
            .filter(o -> {
                if (o.amount() < 0) rejetées.add(1L);
                return o.amount() >= 0;
            })
            .toKeyed(o -> pays.value().get(o.customer()), Order::amount)
            .reduceByKey(Double::sum)
            .collectAsMap();
    long ignorées = rejetées.value();                // read here, once the action is done
}
```

- **Cache.** `cache()` (or `persist()`) on a `Dataset` or a `KeyedDataset` returns the same
  dataset, kept in the cluster once computed: the first action computes it and each task
  stores its partition in a reserved map (`__legio.service:dataset/cache.<id>`), placed in
  partition `p` of the cluster; the following actions read it back on the primary of that partition,
  in memory, instead of redoing the lineage. The storing is done by the tasks: it continues if the
  member that started the action goes down. A partition that is lost (all its copies gone) or incomplete
  is recomputed by lineage then stored again: never a wrong result. `unpersist()` deletes
  the stored partitions. **Cost**: the serialized size of the dataset, times `1 + backupCount` (the
  copies of the maps), in the heap of the members until `unpersist()`; one write per 256 KiB stored
  at the first action. A cached dataset has at most as many partitions as the cluster.

```java
Dataset<Order> grosses = Datasets.on(legio).<String, Order>fromMap("orders").values()
        .filter(o -> o.amount() > 900)
        .cache();
long n = grosses.count();                                  // computes and stores
Map<String, Double> parClient = grosses                    // reads the stored partitions back
        .toKeyed(Order::customer, Order::amount).reduceByKey(Double::sum).collectAsMap();
grosses.unpersist();
```

- **Speculative execution.** By default, a job starts no speculative copy.
  Use `Datasets.on(legio).forPureFunctions()` only if all the functions of the job,
  sources and join branches included, are deterministic and have no external effect.
  This declaration applies to the jobs built from this view. Map reads,
  write actions, `foreach` and the filling of the cache stay excluded from speculation.
  An old plan stays without a declaration. Upgrade the coordinators before you send
  plans declared pure. Recovery after a failure stays possible in both cases.
  When 75% of the partitions of a stage are done, a task that has been running
  for more than 1.5 times the median duration of the others (and at least 1 s) is started again on another
  member. The first answer for a partition counts, the other copy is canceled and its output is
  never read; the accumulators count the partition once. A task that reads an in-memory map
  runs only on its primary and is not copied.
- **Adaptive execution.** Before it starts a stage that reads only shuffles, the coordinator
  looks at the real size of their blocks: the small partitions kept by the same member are
  read by a single task (64 MiB at most, keeping at least one task per member and per core), and
  a partition five times larger than the median (and of at least 64 MiB) is cut by key into
  chunks computed on several members. All the values of a key stay in the same chunk:
  `reduceByKey`, `groupByKey` and `join` stay exact; each chunk reads the whole partition again and
  keeps its keys (more network, less computation per task), and a single very hot key is not
  cut. The decision is written in the job state: the member that takes over the job follows it. After a
  shuffle, `mapPartitions` can therefore see grouped or cut partitions.
  `Datasets.on(node).adaptiveStats()` counts, on the coordinating member, the copies started and the winning ones,
  the adapted stages, the grouped and cut partitions.

```java
LegioConfig config = LegioConfig.builder()
        .option(DatasetOptions.MAX_SPECULATIVE_COPIES, 4)            // four simultaneous copies per round
        .option(DatasetOptions.ADAPTIVE, AdaptiveExecution.DEFAULT
                .withSpeculation(1.5, 0.75, Duration.ofSeconds(1))   // multiple, share done, minimum delay
                .withTargetPartitionBytes(64L << 20)                 // target size of a grouped task
                .withSkew(5, 64L << 20))                            // skewed partition: 5 × the median, 64 MiB
        .build();                                                    // AdaptiveExecution.OFF: neither one
```

Variables: `LEGIO_DATASET_SPECULATION`, `LEGIO_DATASET_SPECULATION_MULTIPLIER`,
`LEGIO_DATASET_SPECULATION_QUANTILE`, `LEGIO_DATASET_SPECULATION_MIN_DELAY_MS`,
`LEGIO_DATASET_MAX_SPECULATIVE_COPIES`,
`LEGIO_DATASET_ADAPTIVE`, `LEGIO_DATASET_TARGET_PARTITION_BYTES`, `LEGIO_DATASET_SKEW_FACTOR`,
`LEGIO_DATASET_SKEW_MIN_BYTES`. Only the member that coordinates a job reads these settings.

- **External sources and destinations.** `datasets.read(source)` reads a `DataSource` (one partition
  per *split*: a file, an id range, a row group) and `dataset.write(sink)` writes to a
  `DataSink`, once per partition even if a partition runs twice, then returns the number
  of elements written. The elements are `Row` objects (named columns). `where(Filter)` describes a declarative
  filter (a column compared to a constant, `isNull`, `isNotNull`, `and`, `or`, `not`): the source applies what it
  can, the rest becomes an ordinary filter, and `explain()` shows what is pushed down.
  The files must be visible to all members: a shared disk or a `legio:` URI.
  Three optional modules provide the connectors, each described in its README:
  [`legio-dataset-csv`](../../legio-dataset-csv/README.md) (`CsvSource`, `CsvSink`),
  [`legio-dataset-jdbc`](../../legio-dataset-jdbc/README.md) (`JdbcSource` split by ranges, `JdbcSink`
  transactional per partition) and [`legio-dataset-parquet`](../../legio-dataset-parquet/README.md)
  (`ParquetSource`, `ParquetSink`, accepted types, row groups skipped thanks to their statistics, read caps).

```java
ParquetSchema schema = ParquetSchema.of(
        ParquetSchema.required("id", ParquetType.INT64),
        ParquetSchema.optional("city", ParquetType.STRING),
        ParquetSchema.required("amount", ParquetType.DOUBLE));
sales.write(ParquetSink.to("/data/sales", schema));                    // part-00000.parquet…

long lyon = Datasets.on(legio)
        .read(ParquetSource.of("/data/sales"))
        .where(Filter.and(Filter.ge("id", 18_000L), Filter.eq("city", "Lyon")))  // row groups skipped
        .count();
List<Row> amounts = Datasets.on(legio)
        .read(ParquetSource.of("/data/sales").columns("id", "amount"))     // city is not read
        .collect();

JdbcConnector db = JdbcConnector.url("jdbc:postgresql://db/ventes", "legio", "DB_PASSWORD");
Datasets.on(legio)
        .read(JdbcSource.table(db, "orders").partitionedBy("id", 0, 1_000_000, 16))
        .where(Filter.gt("amount", 500.0))                                // WHERE amount > ? in the database
        .write(CsvSink.to("legio:/exports/grosses-commandes"));
```

## Run an export again after a stop

`dataset.write(sink)` is a new export at each call. If the caller stops before the end, or does not get the answer,
calling it again may write the rows twice. Give the export an id to run it again safely:

```java
Dataset<Row> totals = Datasets.on(legio)
        .read(ParquetSource.of("legio:/sales/2026-03-31"))
        .where(Filter.gt("amount", 0.0));

long written = totals.write("sales-2026-03-31", CsvSink.to("legio:/exports/2026-03-31"));
```

Run the same line again, from any member, until it returns. The destination ends up with each partition once, whether the
previous run stopped during the job, between two renamed files, or after a commit whose answer was lost. Once the export is
finished, running it again changes nothing and returns the same count. `writeAsync` and `writeTracked` take the id too.

- **The id** has 1 to 128 letters, digits, `-` or `_`. It names one export to one destination: the same
  directory, or the same commit table for JDBC. Derive it from what is exported, not from the time of the call.
- **The rows must be the same.** The elements are computed again at each run, and the partitions already written are kept.
  Read inputs that no longer change, with functions that give the same result for the same input. If the rows
  changed in between, the destination holds a mix of both runs, and nothing reports it. To place the rows alike each
  time, the job reads no cache and neither groups nor cuts partitions by their size.
- **What is refused.** The same id with another number of partitions, another file format in the same directory or,
  for JDBC, another table. An invalid id, or a sink that is not repeatable, is refused before anything is written.

The guarantee is **one visible effect for a sink that keeps the contract**, not for any sink. The three connectors of Legio keep it:

| Sink | What readers see | What remembers the export |
| --- | --- | --- |
| `CsvSink`, `ParquetSink` | The files appear one by one at the end. The export is complete when `_SUCCESS` is there. | `_SUCCESS`, a text file that names the export and the 1,000 before it in the directory. Keep it as long as one of them may run again. |
| `JdbcSink` | The rows appear partition by partition, each in one transaction. The export is complete when `write` returns. | The rows of the commit table for this id. Keep them as long as the export may run again. |

A directory shows one export at a time. Without `overwriting()`, a second export is refused. With it, the
second replaces the first, and running the first again does not bring it back. The files of the first stay, with
`_SUCCESS`, until the second has written all of its own: a job that fails before that changes nothing. The second then
removes them and shows its files. During that short time, files are missing and `_SUCCESS` is absent, but the files of both
are never there together. If the caller stops at that point, run the export again with its id to finish it. While
the second is being written, the disk holds both. Exports prepared in a directory before
another one finished there are refused, even when run again: give them a new id. Do not run two exports at
the same time in one directory with `overwriting()`: one of them, or both, may fail.

Your own sink takes part when it returns `true` from `DataSink.repeatable()`. Its `prepare`, `write` and `commit` must
then accept to be called again with the same id, after a stop at any point. The Javadoc of `DataSink`
gives the contract, and `DataSinkContract`, in the test fixtures of `legio-dataset-client`, checks it:

```kotlin
dependencies {
    testImplementation(testFixtures("io.fginc.legio:legio-dataset-client:$legioVersion"))
}
```

## Distributed streams on Dataset

To add up the positive payments, start from the Legio source. Here, the map
`payments` holds amounts in cents written as text.

```java
Dataset<String> payments = Datasets.on(legio).<Integer, String>fromMap("payments").values();
long total = payments.stream()
        .map(Long::parseLong)
        .filter(amount -> amount > 0)
        .mapToLong(Long::longValue)
        .sum();

long equivalent = payments.map(Long::parseLong).filter(amount -> amount > 0).sum(Long::longValue);
```

`Dataset<T>.stream()` returns a lazy and reusable [`DistributedStream<T>`](../../legio-dataset-client/src/main/java/io/fginc/legio/dataset/api/DistributedStream.java).
Each terminal operation starts a synchronous computation.
On this map, each primary reads its partitions at the time of the computation, converts,
filters and sums in place. The caller combines one subtotal per partition
that kept at least one value. A new run can see recent writes.

| View | Call | Return |
|---|---|---|
| `DistributedStream<T>` | `filter(Dataset.Predicate<? super T>)` | `DistributedStream<T>` |
| `DistributedStream<T>` | `map(Dataset.Function<? super T, ? extends R>)` | `DistributedStream<R>` |
| `DistributedStream<T>` | `mapToLong(Dataset.ToLongFunction<? super T>)` | `DistributedStream.OfLong<T>` |
| Both views | `count()` | `long`, zero on an empty input |
| `OfLong<T>` | `sum()` | `long`, zero on an empty input |
| `OfLong<T>` | `average()` | `OptionalDouble`, empty when there is no value |
| `OfLong<T>` | `min()`, `max()` | `OptionalLong`, empty when there is no value |

The average divides the global sum by the global count. An overflow
of an intermediate or final sum makes `sum()` and `average()` fail, as on
Dataset. The functions must tolerate being run again. A capture that is not serializable
fails when the computation is prepared. The classes must be available and allowed
on the executing members, including the enclosing classes of the lambdas.

- `parallelStream()` spreads the work inside the calling JVM. On the entries
  of a map, the values travel to it to be processed.
- `Dataset.stream()` processes a finite set. The view does not take over a Java Stream
  that is already built. It offers no sort, no `distinct` and no `collect`. No global
  order is guaranteed, so `limit` and `findFirst` stay absent.
- [`Streams.on(legio)`](streaming.md#streaming) processes events continuously with windows.

The [demo](../../legio-examples/src/main/java/io/fginc/legio/examples/dataset/DistributedStreamDemo.java)
compares the three sums with `./gradlew demo -Pdemo=distributed-stream`.
