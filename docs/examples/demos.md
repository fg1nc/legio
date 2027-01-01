[Legio guides](../README.md) / Examples · [Français](demos.fr.md)

<!-- Keep in sync with demos.fr.md: the same themes and demos, in the same order. -->

# Run the demos

One short, readable demo per key feature of Legio. Each demo starts its own nodes (most often 2 or 3 in the
same JVM, sometimes more or in child JVMs, on free ports of 127.0.0.1, in a cluster of its own), shows one feature, checks what it
prints, then stops its nodes.

The demos run from a copy of the repository, with a Java 8 or newer to start Gradle, which downloads the rest, JDK 25 included.

```bash
git clone https://github.com/fg1nc/legio.git
cd legio
./gradlew demoWeb                   # browse and run the demos in the browser
./gradlew demo                      # lists the demos by theme (or ./gradlew :legio-examples:run)
./gradlew demo -Pdemo=redundancy    # runs one demo
./gradlew demo -Pdemo=all           # runs them all
./gradlew demo -Pdemo=map -Plogs=info   # with all the node logs (warnings only by default)
```

What a demo shows is printed as plain lines on standard output. The node logs go to standard error.
After `./gradlew devInstall`, `legio-demo redundancy` runs the same demo without Gradle.
The Arrow demo needs a [Python environment](#cpython-and-arrow).

For an interactive demo in the browser, see [Rostra](rostra.md). To call a server with no JVM on
the client side, see the [HTTP clients](http-clients.md).

## Local web gallery

From the repository root, run `./gradlew demoWeb` or, once installed, `legio-demo --web`.
Open the address `http://127.0.0.1:…` printed in the terminal. The gallery works offline and
listens on that local address only, on a free port. Its interface is in French.

1. Search for a demo by name, class or keyword. You can also filter by theme.
2. Choose **Perte d’un nœud** (`redundancy`). Click the steps of the scenario to preview the
   cluster, then **Lancer la démo** to start three real local nodes.
3. When the demo ends, select **Panne** to find the number of partitions at risk, then
   **Récupération** to check the 1,000 entries read back. The view replays the states seen in the
   program output, even when the cluster was `AT_RISK` only briefly.
4. Look at **Étapes**, **Sortie** or **Code Java**. The messages of the program keep their
   original language. The node logs and the error traces stay in the terminal.

The gallery accepts one demo of the catalogue at a time, in a separate JVM, for two minutes at
most (30 minutes for Rostra). **Arrêter** stops the JVM and its child processes. **Relancer**
replaces the previous results. Closing a tab leaves the demo running. Use `Ctrl+C` in the
terminal to stop the gallery and the demo. For Arrow, set [`LEGIO_PYTHON`](#cpython-and-arrow)
before you start the gallery.

## Catalogue

The demos are sorted by theme, as in the list of `./gradlew demo` and in the gallery.
Each name runs with `./gradlew demo -Pdemo=<name>`. The classes are in the package
`io.fginc.legio.examples` of the module [`legio-examples`](https://github.com/fg1nc/legio/tree/main/legio-examples/src/main/java/io/fginc/legio/examples).

### Maps and caches

| Name | Class | What it shows | Duration |
|---|---|---|---|
| `map` | `map.MapDemo` | Distributed map: `put` on one node, `get` on the other; `putIfAbsent`, `compute` and `merge` atomic across nodes; record and enum values | < 1 s |
| `entry-processor` | `map.EntryProcessorDemo` | `executeOnKey`: two nodes take 200 apples at the same time and none is lost; an exception in the processor goes back to the caller and nothing is written; `executeOnKeys`, `executeOnEntries` | < 1 s |
| `affinity` | `map.AffinityDemo` | Affinity keys: a customer and their five orders in the same partition, on the same primary; a `submitToKeyOwner` task totals them from local memory; `executeOnKeys` on the five; after a node leaves, each order is still with its customer | < 1 s |
| `queries` | `map.QueryDemo` | Queries on 40,000 products and three nodes: lambda predicate, indexes added and removed live, hash and sorted index against a full scan (measured times), projection, aggregations (`count`, `avg`, `max`, `groupBy`), complete answers after a node leaves | ~8 s |
| `listeners` | `map.EntryListenerDemo` | Entry listeners: every change in order (add, update, removal, expiry), local listeners, nothing lost while a node leaves | ~4 s |
| `expiry` | `map.ExpiryDemo` | TTL of an entry, idle time of a map, eviction above a maximum size, `MapStats` | ~3 s |
| `near-cache` | `map.NearCacheDemo` | Near cache: a lite member reads 500 products 20 times, with and without a near cache (time per read, hit ratio); a price changed on another node is seen after the invalidation; `clear` elsewhere empties the cache | ~2 s |
| `replicated-map` | `structures.LocalPrices` | `memberReplicatedMap`: the second member reads the price 3 from its local copy | < 1 s |
| `mapstore` | `map.MapStoreDemo` | Map in front of an H2 table (`JdbcMapStore`, plain JDBC): load on demand at first access, immediate write visible in the table, a write rejected by a `CHECK` constraint without changing the map, 1,000 deferred writes on 50 keys arriving in a few batches, `clear()` that keeps the table, `loadAll()`, clean shutdown that stores the queue | ~2 s |
| `offheap` | `map.OffHeapDemo` | Off-heap maps (`legio-offheap`): native memory bounded per member, heap and garbage collector spared, eviction or refusal at the limit | ~15 s |
| `serializers` | `serial.SerializerDemo` | Compact records and enums, custom `TypeSerializer`, schema evolution between two versions of a record, Java serialization refused | < 1 s |
| `spring-cache` | `spring.SpringCacheDemo` | Spring cache on Legio: two Spring contexts, each with its node, and a third member in another JVM; a product read in 500 ms then in 1 ms, by the other instance too; ten simultaneous `@Cacheable(sync = true)` calls on both instances for a single computation; a price computed again after its one-second lifetime; `@CacheEvict` seen by the other instance; 1,000 reads served by the near cache; `kill -9` of the third member, 50 products read back with no database query | ~9 s |
| `jcache` | `cache.JCacheDemo` | JCache (`javax.cache`, provider found by `Caching.getCachingProvider()`): a quote computed by node 1 and read by node 2 without computing it again (measured times); a session that expires after 1 s, a listener on node 2 that prints its creation and expiry; 1,000 increments by 8 threads on two nodes with an `EntryProcessor` run on the primary; `kill -9` of the third node, the 1,000 entries read back | ~20 s |

### Data structures

| Name | Class | What it shows | Duration |
|---|---|---|---|
| `multimap` | `structures.CustomerOrders` | `multiMap`: two members add orders to one customer, a repeated order is refused, then the key disappears with its last value | < 1 s |
| `list` | `structures.DeliverySteps` | `list`: two members change the same steps by index, a duplicate is kept, and a traversal cut by an insertion is told to start again | < 1 s |
| `set` | `structures.SharedTags` | `memberSet`: each member finds the two colours added separately | < 1 s |
| `queue` | `structures.WorkQueue` | `memberQueue`: the queue refuses a second job, then gets its capacity back after consumption. `addAll` and `drainTo` move many jobs at once | < 1 s |
| `topic` | `structures.NewsFeed` | `memberTopic`: “first” read again by sequence, then the subscription resumed on another member at “second”. A listener goes on at “third”, published without waiting | < 1 s |
| `ring-buffer` | `structures.SensorReadings` | `ringBuffer`: one reader follows every reading, another reads too slowly, is told which readings are gone, and resumes | < 1 s |
| `counter` | `structures.SalesCounter` | `counter`: the contributions +9 and −2 give 7 on both members, then the observation of a write on one member guards the read on the other | < 1 s |
| `ids` | `structures.OrderedIds` | `nextId()`: three distinct identifiers, sorted by date | < 1 s |
| `objects` | `structures.ObjectLifecycle` | `objects()`: two members list and measure a map and a queue of the same name, the queue is destroyed once, then a handle opened before fills a new one | < 1 s |

### Strong consistency (CP)

| Name | Class | What it shows | Duration |
|---|---|---|---|
| `cp-raft` | `cp.RaftDemo` | CP mode: 5 members, 3 of them CP members; the leader of the Raft group `metadata` stops, the two others elect a new leader in a higher term without losing a committed entry, then take a former non-CP member as third CP member (`legio.cp().groups()`) | ~7 s |
| `cp-lock` | `cp.CpLockDemo` | `FencedLock` of CP mode: three CP members, a fourth node (child JVM) takes the lock that guards a store and writes to it with its token; `kill -9` of that node: its CP session expires after its TTL (3 s), node 1 gets the lock with a larger token, the store refuses the delayed write that carries the old token, then node 1 inspects its lock (`getFence`, `getLockCount`) while a cancelled task of node 2 leaves the queue (`lockInterruptibly`) | ~9 s |
| `cp-semaphore` | `cp.SemaphorePermitsDemo` | CP semaphore whose permits change while it is in use: jobs on 3 members share a partner’s connections; `increasePermits` lets the waiting jobs go, `reducePermits` interrupts nobody and leaves fewer than 0 free permits until enough come back, `drainPermits` suspends new jobs | ~7 s |
| `cp-latch` | `cp.CountDownLatchDemo` | CP count down latch: 4 members, 3 of them CP members, wait with `legio.countDownLatch(...).await(...)` for three loads done on several members, and go on together at the third; the Raft leader stops during the second night and nobody misses the end; the third night a load never counts and the wait ends at its limit | ~9 s |
| `cp-reference` | `cp.AtomicReferenceDemo` | CP atomic reference: 4 members, 3 of them CP members, publish a price grid at the same time with `legio.atomicReference(...).compareAndSet(...)` and a single one succeeds; the Raft leader stops, the next grid is published through the new leader, and a publication based on the first grid is refused | ~7 s |
| `cp-transactions` | `cp.CpTransactionsDemo` | CP maps: 3 CP members in other JVMs; 2 other members open 10 accounts together with `putIfAbsent`, each account is opened once; 4 clients on these 2 members make transfers between the accounts with multi-key transactions (`legio.cp().map(...).transact(...)`); the Raft leader is killed (`kill -9`), the transfers resume after the election, the total stays exact and each acknowledged transfer is applied once | ~13 s |

### Failures and recovery

| Name | Class | What it shows | Duration |
|---|---|---|---|
| `redundancy` | `cluster.RedundancyDemo` | A node killed (`kill -9`), the data stays: `clusterInfo()` SAFE → AT_RISK → SAFE | ~2 s |
| `topology` | `cluster.TopologyDemo` | Declared topology (zone, host): six nodes in three zones, the two copies of each partition in two zones; a whole zone killed (`kill -9` of its two nodes), 1,000 entries all read back, copies spread over the two remaining zones | ~4 s |
| `restart` | `cluster.RestartDemo` | A node restarts on its data directory (`dataDir`): same uuid, larger generation, no other partition moves, its copies resynchronise; 1,000 entries read back through it | ~3 s |
| `persistence` | `cluster.PersistenceDemo` | Persistent map: `kill -9` of the three data members (child JVMs). One member restarts alone: a read of the persistent map waits for the two others, then the 1,000 orders come back; the ordinary map starts empty | ~20 s |
| `backup` | `cluster.BackupDemo` | Backup of the persistent maps while a client writes (its writes are refused during the copy): it holds every write confirmed before it and none after; a second, empty cluster restores it and reads exactly those entries | ~5 s |
| `merkle` | `cluster.MerkleDemo` | Restore a copy that went from 100 to 99 entries with no application read | < 1 s |
| `consistency` | `cluster.ConsistencyDemo` | Two members are enough for QUORUM, ALL needs the third | ~1 s |
| `split-heal` | `cluster.SplitHealDemo` | Five nodes split 2 \| 3 (in-memory network on `io.fginc.legio.spi.Transport`), writes on both sides; when the network heals, 300 entries, none lost, the latest wins | ~5 s |
| `split-brain` | `cluster.SplitBrainDemo` | Split-brain protection: `orders` requires 3 data members out of 5 (`minClusterSize`); after a 2 \| 3 split, the side of two refuses its writes (`QuorumException`) and still reads, the side of three writes; `cart`, unprotected, keeps the latest write when the network heals | ~5 s |
| `conflicts` | `cluster.ConflictResolverDemo` | Conflict resolver: the same cart filled on both sides of a 2 \| 2 split; when the network heals, `carts` (union by `ConflictResolver.merging`) keeps every item on each node, `carts-latest` (no resolver) only the last cart | ~3 s |

### Cluster operations

| Name | Class | What it shows | Duration |
|---|---|---|---|
| `lite` | `cluster.LiteMemberDemo` | “Lite” member: an application that is a member of the cluster and stores nothing; its departure moves no data | < 1 s |
| `rolling` | `cluster.RollingDemo` | Wait for SAFE before the next shutdown | ~2 s |
| `baseline` | `cluster.BaselineDemo` | Reserve the partitions during a restart | ~2 s |
| `states` | `cluster.StatesDemo` | Freeze the placement, then switch to read-only | ~2 s |
| `wire` | `cluster.WireDemo` | Connect two generations of the TCP protocol | ~2 s |
| `doctor` | `cluster.DoctorDemo` | HTTP diagnosis before and after the redundancy comes back | varies |
| `metrics` | `metrics.MetricsDemo` | One write observed with JMX, Prometheus and an in-memory OpenTelemetry trace exporter | < 1 s |
| `web-console` | `web.WebConsole` | Web console of two nodes, each linked to the other: maps, orders rendered without their classes, an encrypted map shown as “encrypted”, files; `-Pserve=600` keeps it open for 600 s for the browser | ~1 s |

### Security

| Name | Class | What it shows | Duration |
|---|---|---|---|
| `secure-cluster` | `security.SecureClusterDemo` | mTLS 1.3 and cluster secret: two nodes form the cluster, a third with the right certificate but the wrong secret stays alone (certificates made by `keytool`) | ~3 s |
| `client-rights` | `security.ClientRightsDemo` | Two HTTP clients, read allowed and write refused | ~1 s |
| `encryption` | `crypto.EncryptionDemo` | Client-side encryption: one application writes, another reads; the storage node, without the key, reads nothing; key rotation (old values readable, new key refused by a JVM that does not have it); encrypted file tree | < 1 s |
| `server-extension` | `security.ServerExtensionDemo` | Add a badge login and a per-person audit to `legio-server` with an external extension. When the extension is missing, the member works and only the operator token opens the API. | ~5 s |

### Shared files

| Name | Class | What it shows | Duration |
|---|---|---|---|
| `files` | `files.FilesDemo` | `LegioFiles.on(legio, name)`: streamed write and read, `Files.copy` to `legio:/…`, rename, listing, deletion | < 1 s |
| `directories` | `files.DirectoryDemo` | Atomic move of a directory of 1,000 files and of a 12 MiB file in a few milliseconds (`Files.move` with `ATOMIC_MOVE`, no byte copied); listing of a directory through its index, without walking the tree | ~2 s |
| `files-copies` | `files.FileCopiesDemo` | Copies of a file: ten files sent, then a node killed, all read back; a send refused when the second copy has no room; `fileMinCopies(2)`: a node alone refuses the sends until another arrives; `fileMinCopies(1)`: `clusterInfo()` counts the blocks without their copy, then `SAFE` comes back | ~21 s |
| `files-on-disk` | `files.DiskBlocksDemo` | File blocks on disk (`LEGIO_FILES_STORE=disk`): memory and disk throughput for 64 MiB, a restarted node finds its blocks without rewriting any, a damaged block is read from the other copy and repaired | ~3 s |
| `files-dedup` | `files.DedupDemo` | Deduplicated blocks: six daily snapshots of 16 MiB in which one block changes every night, in a deduplicated tree and in one without (`deduplicated(false)`); stored blocks, ratio, read back, blocks freed with the last file that uses them | ~2 s |
| `files-stats` | `files.BlockStatsDemo` | Block statistics: blocks and bytes on the disk of each member (`clusterInfo()`), shared blocks, deduplication ratio and pending deletions (`files.stats()`) for a report, its copy and a second version; a block freed as soon as it is deleted | ~2 s |

### Distributed computing

| Name | Class | What it shows | Duration |
|---|---|---|---|
| `compute` | `compute.ExecutorDemo` | `ClusterExecutor`: `submit`, `submitToKeyOwner`, `submitToMembers`, `broadcast`, map/reduce `aggregate`, submitted by a “lite” member | ~1 s |
| `executor-service` | `compute.ExecutorServiceDemo` | The same pricing `Callable`s locally, then on three JVMs including a lite member. Checks the amounts, their order and the processes that ran them | ~2 s |
| `failover` | `compute.TaskFailoverDemo` | A task whose node is killed resumes on the new primary of its key (at least once) | ~2 s |
| `var` | `compute.VarDemo` | Distributed Monte Carlo VaR: 10,000 positions (equities, calls, bonds) in 25 portfolios, one portfolio per partition (affinity key); 4,000 scenarios generated again on each node from a seed (`SplittableRandom`, `StrictMath`); `aggregate` revalues each portfolio on its primary, on all the cores of the node, and returns a P&L vector to the cent; the lite member derives the 99% VaR and the 97.5% ES. Same result to the cent in a single thread of the application (both times shown), then after the `kill -9` of a node in its own JVM in the middle of the computation | ~8 s |
| `service` | `compute.Singleton` | The service moves to another member after the primary stops | varies |
| `deploy` | `compute.Deploy` | Two applications with the same class give 1, 2 and 1; listing (classes, bytes, date), removal (`undeploy`: new task refused) and clean-up (`retain("blue-", 1)` keeps only `blue-v3`) | < 1 s |
| `python` | `compute.Python` | GraalPy returns 21 | varies |
| `arrow` | `compute.Arrow` | Two CPython processes exchange an Arrow table and check the sum 21 | varies |

### Detached and scheduled jobs

| Name | Class | What it shows | Duration |
|---|---|---|---|
| `detached` | `compute.Detached` | Detached computation: a client in its own JVM submits and stops (`Runtime.halt`) on the receipt; followed from another member, request replayed by a new JVM (same computation), another definition refused (`CONFLICT`), total of 100, cancellation refused to a reader and accepted from a controller | ~3 s |
| `payments` | `compute.DetachedPayments` | The client JVM stops on the receipt. Two members add up the positive payments with `Mandatum.aggregate` and check the 2,042 cents against the sequential total. | ~2 s |
| `var-detached` | `compute.DetachedVar` | The client leaves as soon as it has the receipt. The cluster reduces the 25 contributions and publishes the report. A new JVM checks the VaR and the Expected Shortfall to the cent. | ~3 s |
| `publication` | `compute.JobPublicationDemo` | A 400 KiB report published as a reference for 16 h. The client leaves, a member without the right is refused and a new authorised JVM checks the reference then reads a single line. | ~3 s |
| `durable` | `compute.Durable` | The survivor finds the value 42 | varies |
| `plan` | `compute.Plan` | Two validated steps and a result of 42 | varies |
| `cron` | `compute.Periodic` | Reads the registrations on another member and observes a counter of 1 per second | varies |
| `schedules` | `compute.Schedules` | The same task on a UTC calendar, at a fixed rate and with a fixed delay: after a first run of 3 s, the first two catch up, the third one starts again 1 s after the end. Then a task delayed by 1 s, its state and its result | ~10 s |

### Batches and workflows

| Name | Class | What it shows | Duration |
|---|---|---|---|
| `batch-monte-carlo` | `compute.BatchMonteCarlo` | Estimate π on a million points, read by pages of 1,000 and compare with the sequential computation. | varies |
| `durable-batch` | `compute.DurableClosing` | Freeze the JAR and the positions of a closing, change the source map, then compare the 1,000 results with the sequential computation on the original positions. An incomplete JAR is refused and the missing class is named. After the three members stop, the same request finds its receipt and its objects on disk. | ~20 s |
| `durable-command` | `compute.DurableCommand` | Freeze positions and start a closing with the `legio` command, on three `legio-server` that do not know the JAR. One server is killed by `kill -9`: the computation goes on and `batch status` reports that it has no margin left. The two others are killed in turn, then all are restarted. The same command finds the receipt, and the 1,000 results are compared with the sequential computation. | ~25 s |
| `batch-recovery` | `compute.ClosingRecovery` | Stop the three members in the middle of the computation and see them finish the closing without sending the request again. Back up during a second closing, then resume it on three members with no data. Forget the finished batches and clean up without touching the results. | ~40 s |
| `workflow` | `workflow.ParcelWorkflow` | Chain a Batch simulation of 600 delivery rounds, a Dataset total per depot and an export to a table. The three members stop during the simulation, then finish without anything being sent again. The report is compared with the sequential computation. Once forgotten, the workflow is submitted again: everything is computed again and the table keeps its rows once. | ~45 s |
| `workflow-yaml` | `workflow.SalesFile` | Describe a workflow in a YAML file, without writing Java: read 20,000 sales from CSV, keep the largest, add them up per city, write the report. Two mistakes in the file are reported with their lines. The report is compared with the sequential computation. `-Pfile` and `-Pvalues` run [your own file](../guides/workflow-files.md). | ~15 s |

### Datasets and SQL

| Name | Class | What it shows | Duration |
|---|---|---|---|
| `dataset` | `dataset.DatasetDemo` | Dataset API submitted by a “lite” member: plan cut into stages at each shuffle (`explain`), word count with `countBy`, then orders per customer with `countByKey`, 5,000 orders totalled per customer where they are and saved to a map (`saveToMap`), join with the country of each customer | ~2 s |
| `dataset-actions` | `dataset.DatasetActionsDemo` | Explore six partitions with `take`, `first` and `isEmpty`, stop the local read at the first identifier searched for with `anyMatch`, then reproduce a sample of four identifiers with `sample` | ~1 s |
| `distributed-stream` | `dataset.DistributedStreamDemo` | Add up the positive payments on two data members with `Dataset.stream()`, check that nothing is redistributed and compare the sum with Dataset and with the local Java Stream | ~1 s |
| `dataset-io` | `dataset.DatasetIoDemo` | External sources and sinks: 20,000 sales written to Parquet (one file per partition, row groups of 1,000 rows), read back with a filter pushed to the source that skips 18 row groups out of 20 thanks to their min/max; the rows kept are inserted into an H2 table (each partition once), read back by id ranges with the filter translated to SQL, then written to CSV and read back typed | ~1 s |
| `sql-parquet` | `dataset.SqlParquetDemo` | A single Parquet file of 24,000 sales, whose columns are read without being declared, loaded into a map by three nodes; row groups read and sales held by each node, [SQL summary by city](#sql-summary-of-a-parquet-file), then the same summary directly on the file | ~2 s |
| `dataset-shared` | `dataset.DatasetSharedDemo` | Shared variables: a customer → country table sent once (`broadcast`) to total 5,000 orders per country in two stages, accumulators (rejected orders, largest amount) filled by the same job and counted again by a second action | ~3 s |
| `dataset-cache` | `dataset.DatasetCacheDemo` | `cache()`: 20,000 orders read once from their map, each partition stored in the cluster by the first action; the next actions (totals per country, large orders) read the stored partitions without reading the map again (an accumulator counts it), even after a data member leaves; `unpersist()` and the map is read again | ~4 s |
| `dataset-locality` | `dataset.DatasetLocalityDemo` | Task locality: 300 sensors, readings flattened then grouped by sensor; the shuffle, aligned with the maps, is read 100% locally and the peaks are written by the primaries of their keys; grouped by region in 6 hash partitions, part of the bytes goes over the network (`localStats()`) | < 1 s |
| `dataset-copartition` | `dataset.DatasetCopartitionDemo` | Co-partitioning: customers and balances, two maps with the same key, joined in a single stage with no shuffle byte; the same join forced to `hash(12)` shuffles both maps (three stages); orders totalled per customer (one shuffle, like the maps) joined to the customers with no second shuffle | ~4 s |
| `dataset-shuffle` | `dataset.ShuffleDemo` | Sorted shuffle with 256 KiB of memory per node: the map outputs spill to disk (files counted while the reductions wait, deleted at the end of the job); then a node started in its own JVM is killed in the middle of the job, and the two others compute its partitions again (lineage): exact result | ~4 s |
| `dataset-adaptive` | `dataset.DatasetAdaptiveDemo` | Speculative and adaptive execution: the same count with a task blocked for 4 s, slow from a member without speculation and fast from a member that copies the late task (accumulator counted once); a `groupByKey` with three hot keys whose unbalanced partitions are split by key; 64 partitions for 5 keys read by a few tasks (`adaptiveStats()`) | ~5 s |
| `dataset-jobs` | `dataset.DatasetJobsDemo` | `datasets.jobs()` and the identifier from `countTracked()`, a two-stage job submitted by a lite member, seen from a data member while its second stage runs (first stage complete, tasks spread over the three executors), then finished; a failed job listed with its error; the same list as JSON through `GET /api/datasets/jobs` (`HttpApi.local`) | ~2 s |

### Streams

| Name | Class | What it shows | Duration |
|---|---|---|---|
| `stream-windows` | `stream.StreamWindowsDemo` | Continuous stream on three members: 3 servers × 600 clicks over 6 minutes of event time, slightly out of order (watermark at 5 s, idleness at 1 s), filtered then counted per page and per minute (tumbling windows, each window exact to the click); 6 clicks that are far too late are sent to their own sink (`lateTo`) and counted (`StreamStats.lateElements`); then the sessions of each user, cut by 30 s without a click | ~1 s |
| `stream-io` | `stream.StreamIoDemo` | Stream sources and sinks: 2,000 orders published in two waves to a Legio topic; one stream keeps the large ones (amount ≥ 900) and writes them to rolling files in `legio:/stream-io/large`, a new file published whole at each commit; a second stream, started on the other member, watches that directory, reads each new file line by line and publishes the city of each order to a second topic, where a subscriber counts 40 orders per city | ~3 s |
| `stream-exactly-once` | `stream.StreamExactlyOnceDemo` | Exactly once despite a failure: 4 splits of 1,500 numbers, a counter per key in state, a transactional sink (transactions prepared then committed in two maps); a checkpoint every 500 ms, the third member (separate JVM) killed by `kill -9` in mid-stream; the job restarts from the last complete checkpoint, and at the end each number is committed once and each key counts 1, 2, 3... with no gap and no duplicate | ~9 s |

### Clients and applications

| Name | Class | What it shows | Duration |
|---|---|---|---|
| `nuntius` | `compute.Client` | Read and removal of Paris over HTTP with two members in the cluster, then the same reservation code on a client and on a member, a job queue that both share and a counter session | varies |
| `client-v1` | `client.ProtocolDemo` | HTTP v1 write and read on two members | varies |
| `rostra` | `rostra.Rostra` | Interactive chat on three nodes. Open two tabs, vote, exchange a file, then stop the active node to watch the discussion carry on. | interactive |

Each class has a `main` (run it directly from the IDE) and starts with a Javadoc: what the demo
shows and what you should see.

## Detached VaR

From the repository root, run `./gradlew demo -Pdemo=var-detached`.
The [demo](https://github.com/fg1nc/legio/blob/main/legio-examples/src/main/java/io/fginc/legio/examples/compute/DetachedVar.java) reuses the
10,000 positions and the 4,000 scenarios of [`var`](https://github.com/fg1nc/legio/blob/main/legio-examples/src/main/java/io/fginc/legio/examples/compute/VarDemo.java).

1. Three data members hold the positions. A client JVM submits `var-cloture` and stops as soon as
   it has the receipt. The members may report its departure in the logs.
2. The program waits until that JVM has really ended before it gives the start signal in the map
   `depart`. This synchronisation only serves the demonstration. The cluster revalues each
   portfolio, adds up the vectors and publishes the report.
3. A new authorised JVM finds the report by its identifier. It checks the portfolios `PF-0` to
   `PF-24` and compares both amounts with the sequential reference.

With this fixed data, the **99% VaR is 40,791,776.39** and the **97.5% Expected Shortfall is
42,886,351.02**. A missing or repeated contribution makes the demo fail.

The retention asked for is 24 h. The read happens right after the publication and the program then
stops the cluster. The positions stay stable and the coordinator stays available during the whole
computation.

## SQL summary of a Parquet file

```bash
./gradlew demo -Pdemo=sql-parquet
```

The demo [`sql-parquet`](https://github.com/fg1nc/legio/blob/main/legio-examples/src/main/java/io/fginc/legio/examples/dataset/SqlParquetDemo.java) starts from a single file and three nodes:

1. **Load.** Each row group of the file is read by one task. The nodes share these tasks, and the
   rows go into a map, spread between them. The demo prints how many groups each node has read,
   then how many sales it holds.
2. **Summarise.** One node asks for the number, the total and the average of the sales per city.
   Each node aggregates the rows it holds, then the partial results are merged per city.
3. **Compare.** The same query, run directly on the file, gives the same result.

To choose between the two, see [load the file or query it](../../legio-sql/README.md#charger-un-fichier-parquet-ou-linterroger-directement) (in French).

## CPython and Arrow

The `arrow` program needs CPython, NumPy, pandas and PyArrow on the members that run it. To include
this test in the build, give the path of the interpreter. Example with uv from the repository root:

```sh
uv venv --python 3.13 build/python
uv pip install --python build/python/bin/python numpy pandas pyarrow
export LEGIO_PYTHON="$PWD/build/python/bin/python"
./gradlew :legio-examples:test
```

Without this variable, the Arrow test is skipped and the program uses `python3`. If the interpreter
or a module is missing, the demo says so, recalls these commands and stops without an error.
GraalPy is provided by Gradle in the Python module.

## Read the code and its Javadoc

Import the repository as a Gradle project in your IDE and open, for example,
[`DatasetActionsDemo`](https://github.com/fg1nc/legio/blob/main/legio-examples/src/main/java/io/fginc/legio/examples/dataset/DatasetActionsDemo.java).
Ask for the quick documentation on `range`, `filter` or `take` to see the bounds, the moment the
computation starts and the data returned. The Javadoc is in English.

In an external project, import the [Gradle dependency](../../REFERENCE.md#gradle-dependency-and-publishing)
and download the sources or the Javadoc **of the same version** in the IDE. The module
`io.fginc.legio:legio` provides both archives. To run your own lambdas, follow the
[compute guide](../guides/compute.md) to allow their classes on the members.

To read the documentation of your local copy offline, run `./gradlew :legio-core:javadoc`
then open `legio-core/build/docs/javadoc/index.html`.
