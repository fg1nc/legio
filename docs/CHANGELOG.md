<!-- Keep in sync with CHANGELOG.fr.md. -->

# Changelog

[Français](CHANGELOG.fr.md)

## 0.11.0

### Before you upgrade

- Without access control, `legio-server` now listens on `127.0.0.1` by default.
  Check [remote clients and probes](guides/upgrade.md#the-http-api-without-access-control)
  before upgrading. The Legio Docker image and Helm chart keep their existing binding.
- Rename HTTP clients and JDBC readers called `anonymous`, `unauthenticated` or `audit`, and JDBC
  readers called `operator`.
  These names are reserved for the audit log. Use at least 16 characters for embedded JDBC
  reader passwords and TLS 1.3 for JDBC over HTTPS.

- **Stop all the members before you change versions.** 0.11.0 checks a deletion
  on all the copies. Protocol 4 prevents a 0.10.0 member from confirming the deletion
  on the primary alone. Finish the batches and workflows in progress, back up the maps and make a cold copy
  of the data directories. Follow the [upgrade guide](guides/upgrade.md).

### Compatibility of the Java APIs since 0.10.0

- `StreamJob.status()` and `awaitTermination(...)` return `UNKNOWN` when the cluster
  has forgotten the stream. Handle this case in exhaustive `switch` statements on `StreamJob.Status`.
  `CANCELLED` stays reserved for recorded cancellations.
- `CsvSource` adds the components `multiline` and `partBytes`, and `CsvSource.FileSplit`
  adds `from` and `to`. Adapt the deconstruction patterns of these records. The old
  constructors are still available and read each file whole.
- `OperatorReports.restart(target, heap, format)` can change the size of the heap.
  The existing providers still compile. Override this method to offer
  this operation, otherwise it throws `UnsupportedOperationException`.
- On the module path, the internal protocol `io.fginc.legio.compute.protocol` is
  now reserved for the Legio modules for processing and reports, and for the server.

### JDBC on the cluster data

- The [Java 17 JDBC driver](../legio-jdbc/README.md) ships as a standalone JAR or as a ZIP.
  The [server](../legio-server/README.md#jdbc) turns on Apache Avatica on request with `--jdbc`.
  The discovery of compatible maps gives read access to the authorized data. (#249, #250, #253)
- [Managed tables](../legio-jdbc-server/README.md) support creation, adding columns,
  writes by primary key and prepared batches. Grant the write rights explicitly.
  To find the tables again after a full stop, turn on persistence for the catalog and for
  the data maps. Batches can succeed in part. (#255, #257)

### Streams, recovery and operations

- The server image uses the G1 garbage collector whatever the size of the container. Small pods used Serial:
  they now stop for less time, and can compute more slowly. If you set another garbage collector in
  `JAVA_TOOL_OPTIONS`, move it to [`JDK_JAVA_OPTIONS`](../legio-server/README.md). With the chart,
  `jvm.extraOptions` still works. (#329)
- Raft writes each snapshot in slices without making three more copies of its encoded state.
  Groups with large commands can now [take snapshots](reference/cluster.md#cp-mode-raft) before reaching
  `LEGIO_CP_SNAPSHOT_ENTRIES`. The disk format stays the same.
- When a stream stops, the member keeps `.pending` files if the final rename fails.
  If the sweep runs before the stop message, it checks completed checkpoints before cleanup.
- After ten HTTP authentication failures in a row, the server answers 429 for
  1 to 30 seconds. Respect `Retry-After`. Clients behind the same proxy
  [share this delay](reference/security.md).
- [CDC capture](../legio-stream-client/README.md#follow-the-changes-of-a-map) follows a map or a JDBC
  table by partition. Several members can call `autoCapture` to provide takeover.
  After a `RESET`, rebuild the partition until `READY`. An interruption can lose
  the intermediate states. (#261, #3)
- [Savepoints](../legio-stream/README.md#resume-a-stream-from-a-savepoint)
  let you resume a compatible stream with a different parallelism. [Versioned events
  and rejected events](guides/rejected-events.md) allow a replay by date or position. (#263)
- On Java members, [`DurableQueue`](../legio-collections/README.md#work-queue-with-acknowledgment)
  reserves the head of a small queue until it is acknowledged. An expired reservation can be taken over
  with the same message identifier. Deduplicate the effects of the processing. (#3)
- In [Calculs → Flux continus](../legio-server/README.md#continuous-streams-and-cdc-lag) (Computations → Continuous
  streams), the console shows the local backpressure and measures the lag of a CDC subscriber on a partition. (#3)
- Members and Nuntius can reserve blocks of 64-bit identifiers, follow durable
  tasks and remove their results conditionally. `LiveTopic` broadcasts ephemeral messages
  between members. The server can restart with a different heap size. (#258, #259, #260, #262)
- The console [reports a new version](reference/configuration.md#new-version-available) of Legio in an
  interactive terminal, with one request per day at most. `LEGIO_UPDATE_CHECK=false` turns this check off. On a
  server, it is off by default.
- The version at the foot of the web console's menu opens the page
  [À propos](reference/observability.md#web-console) (About): edition, build date, Java, system and cluster, to copy
  with one click.
- The server option `--log-operations` records HTTP and JDBC access and compute requests
  in a [local log](guides/audit.md). It is off by default.

### Durable workflows

- **YAML files.** The new `legio-workflow-yaml` module reads a workflow described in a file, without Java code:
  read a CSV, filter, sum, write. A mistake is reported with its line and its step before any computation. (#241)
- **Columns in a YAML file.** Seven more steps: `Select`, `Drop`, `Rename`, `Apply` to compute, `Cast` to
  convert, `Fill` to replace null values and `Distinct` to remove duplicates. (#241)
- **Joins in a YAML file.** `Join` joins two steps, `Lookup` completes rows with a small table and
  `Union` brings several steps together. (#241)
- **Parquet in a YAML file.** `ParquetReader` and `ParquetWriter` read and write Parquet files. (#241)
- **Databases in a YAML file.** `JdbcReader` and `JdbcWriter` read and fill a table. The file gives
  only the name of the database: the address and the password stay on the members. (#241)
- **Maps in a YAML file.** `MapReader` reads a copy of the map, made at submission. `MapWriter` stores each row
  under the value of a column. (#241)
- **Checks in a YAML file.** `Check` stops the workflow if a column is empty, if a value appears twice, if
  a condition is false or if the number of rows is not the expected one. The steps that follow have then written
  nothing. (#241)
- **Large CSV files.** `CsvSource.multiline(false)` reads a file of more than 64 MiB in several splits, on several
  members. This is the default setting of `CsvReader` in a YAML file: set `multiline: true` if a field contains a
  line break. (#241)
- **Run a YAML file.** `legio workflow submit ventes.yaml day=2026-12-31` runs a file on `legio-server` members,
  without a Java application. `workflow check` reports the mistakes and `workflow status` shows each step. The same
  actions exist over HTTP, with Nuntius and in Python. The `workflow` right opens them to a client without an operator
  token. (#241)
- **Workflows on the server.** A `legio-server` with `LEGIO_CP_VOTERS` runs the workflows, as it already did for the
  batches. It contains `legio-workflow` and `legio-workflow-yaml`.
- **Reading outside the cluster.** A Dataset or export step opens a `DataSource` with `in.read(…)`. A
  `List<Output<K, V>>` component declares a variable number of outputs to read.
- **Workflows pages.** The server and the console show each workflow in **Workflows**: the graph, the
  timeline, the waits and their causes, the attempts of each step, the comparison of two workflows and the step-by-step
  replay of the recorded facts. (#14)
- **The file in the Workflows page.** The page groups the runs under their YAML file and shows this file, with its
  values and the duration of each step beside it. Operations staff therefore read the file and its parameters: put no
  password in them. (#281)
- **History.** `workflows.history(id)` and `GET /api/observatory/workflows` return the dated facts of a run. They
  survive the stop of all the members. A 0.10.0 workflow stays readable, without its dates.

### Fixes

- **`clear()` on a non-persistent map.** A delayed backup could bring an entry back after the
  map was cleared. Each partition now keeps a removal marker for `tombstoneTtl`.
- **`putAll` on a persistent map.** With `persistenceSync=always`, `putAll` waited for the disk and the copies for
  each entry. It now waits for them once per partition and per send. With a consistency level, a `putAll`
  of more than 5 seconds no longer slows down along the way. A workflow in which two steps read the same output is no
  longer slowed down by its recording. (#276)
- **Workflow resumed by mistake.** The member that had just accepted or canceled a workflow could resume it
  at once, as after a restart. The first step then counted one attempt too many, and the history showed a
  recovery that had not taken place. The result stayed correct. (#50)
- **Replace a result without losing it.** With `overwrite`, CSV and Parquet keep the old files until
  the new ones are all written. A job that fails before that no longer changes anything in the directory.
- **Source with a very large number of splits.** A job failed when a source, or a shuffle, had more splits than the
  cluster has partitions (271 by default): more than 271 CSV or Parquet files in a folder, for example.
- **Old dates of a database.** `JdbcSource` returns the dates as they are in the database: `0001-01-01` no longer
  becomes `0001-01-03`. Timestamps before 1901 are fixed too. If the driver cannot give these values, the
  log of the member reports it.
- If a JDBC read is canceled during the connection, the task can end without
  waiting for the driver. As soon as the connection arrives, it is closed without running the query. (#51)
- **Member started alone.** A member whose seed addresses did not answer started alone, then found
  the cluster again and took over empty partitions: about half of the values were no longer readable, while the
  redundancy was announced as `SAFE`. Both sides now exchange their copies before they serve.
  The same applies to a member that is stopped abruptly and then restarted alone before the others have declared it
  dead, and to a member that stays frozen for longer than the detection delay: the writes that it accepted, or missed,
  during that time stay readable by all. Between two clusters of several members, a read waits for this exchange instead
  of answering for a short moment that the value is absent. (#191)

## 0.10.0

Second public beta. This version completes the distributed objects, gives the same operations
to a member and to an HTTP client, and adds durable workflows. The APIs and the formats can
still change.

### Before you upgrade

- **Stop all the members, then restart them in 0.10.0** with the same directories. Persistent maps and the CP
  state open without conversion. First finish the durable batches in progress. The page
  [Upgrade from 0.9.0 to 0.10.0](guides/upgrade-0.10.md) gives the steps and the way back.
- **A cluster no longer mixes two versions.** A 0.10.0 member that starts next to 0.9.0 members stops with a
  clear error, and 0.10.0 members refuse a 0.9.0 member. A plain `helm upgrade` therefore stops at the first pod,
  without data loss: follow the upgrade page.
- **Clients.** The 0.9.0 Java and Python clients work with 0.10.0 servers. A 0.10.0 client on 0.9.0
  servers refuses the new operations with an `UnsupportedCapabilityException`, without changing anything.

### Important fixes to 0.9.0

- **CP, startup.** A member that joined several groups at the same time could stay blocked. (#218)
- **CP, restart.** A member that comes back on its disk under another identifier keeps its place. A group
  could count the same disk twice. (#221)
- **CP, maps.** A write whose reply was lost could, in rare cases, be applied twice.
- **Maps, write-behind.** A value waiting to be written to the external storage could be lost.
- **CP, stop.** When a member stops without a reachable majority, its CP calls in progress all end with an
  error. They could stay blocked.
- **Maps, expirations.** The end of life of an entry always gives its `EXPIRED` event, even if the primary changes at
  the same moment. (#229)
- **Maps, listeners.** A listener or a local cache no longer stays deaf when all the copies of a partition have been
  lost: it receives `onLost`, then the changes that follow. (#228)
- **Durable batches.** A batch keeps its run identifier after the stop of all the members, even if another member
  restarted it during its submission. (#231)
- **Datasets, JDBC.** `JdbcSink` rolls back the transaction whatever the error. With some drivers, an incomplete
  partition could be recorded as written. (#224)
- **Datasets, cancellation.** A computation that is canceled or stopped by its timeout no longer starts again. (#203)
- **Topics.** A subscription no longer rereads the old messages after some disconnections. (#213)

### One contract on a member and over HTTP

- `Legio` and `LegioMap` describe the common operations. The same Java code works on a member, a lite
  member and a Nuntius client. The Python client offers the same operations.
- `Legio.capabilities()` tells what the server can do. A server that is too old gives an
  `UnsupportedCapabilityException`, never a wrong answer.
- Queues, sets, topics and CP maps have views typed by a `Codec`.

### Maps

- **Listeners.** `addEntryListener` accepts a key or a predicate, evaluated on the primary member. `onLost` announces
  what could not be delivered.
- **Times to live.** `setTtl` changes the time to live without sending the value again. `put`, `putIfAbsent`, `set` and
  `putChecked` accept a time to live and a maximum idle time specific to the entry.
- **Predicates.** `removeAll(predicate)` and `executeOnEntries(processor, predicate)` act on the entries that
  match it at the moment of the change.
- **External storage.** `evict`, `evictAll`, `putTransient`, `flush` and `loadAll(keys)`.
- **Without waiting.** `getAsync`, `putAsync`, `setAsync`, `removeAsync`, `deleteAsync` and `putAllAsync`.
- **Local view.** The `legio-query-cache` module keeps in the application the entries that match a predicate and
  keeps them up to date.
- **Replicated maps.** A time to live per entry, with the same expiration time on all the members.

### Collections and topics

- `multiMap` associates several distinct values with a key.
- `ringBuffer` keeps the last items of a stream and rereads them by sequence number.
- `list`: an ordered list with duplicates, read and modified by index, up to 10,000 items and 1 MiB.
- Topics: `addMessageListener`, `publishAsync`, `publishAllAsync` and `publishAll`.
- Listeners on replicated maps, queues and sets.
- Queues: `addAll`, `drainTo` and `clear` work in batches. If the reply of `drainTo` is lost, up to 128 items
  may have left the queue. Ask for a smaller maximum to limit this loss.
- Queues: `offer` with a wait. Sets: `contains` and `size`.

### Coordination (CP)

- **Locks.** `lockInterruptibly`, `isLockedByCurrentThread`, `getLockCount` and `getFence`.
- **Semaphores.** `increasePermits`, `reducePermits` and `drainPermits`.
- **Counters.** `CpAtomicLong` has the complete atomic operations, the changes by function and the asynchronous
  variants. A change without a reply throws `UnknownOutcomeException`.
- **Atomic reference.** `atomicReference` keeps a shared typed value.
- **Countdown latch.** `countDownLatch` makes several members or clients wait for the end of a given number of tasks.
- **CP maps.** `putIfAbsent`, `set` and `delete`.
- CRDT counters: complete arithmetic, and `session()` to read your own changes back.

### Durable workflows

- The new `legio-workflow` module chains Batch and Dataset steps, with parallel branches. A workflow
  resumes after the loss of a member or the stop of all of them, without recomputing the finished steps.
- An export step writes a result to a database or to files, only once even after a full stop.
  The credentials of the destination stay on the members.
- `forget` erases a finished workflow and what its steps left behind.
- `dataset.write(id, sink)` restarts an export after a stop without duplicates, in CSV, Parquet and JDBC.

### Tasks

- `schedule` accepts a run after a delay, at a fixed rate or with a delay after each end. `runs` gives the
  last ten runs, and `cancel` stops a schedule.
- `ClusterExecutor.submitToMembers` chooses the members by list or by attributes.

### Operations

- `GET /metrics` names the measured member and gives the resources of the JVM. A client can receive this right alone
  (`name:token:metrics` in `LEGIO_HTTP_CLIENTS`).
- Helm chart: `legio.ui: false` turns off the web console of the pods. The HTTP API and `/metrics` remain.
- `legio.objects()` lists the distributed objects, measures them and destroys them, on a member, through Nuntius and in
  Python. A destruction is final: a copy isolated for less than `tombstoneTtl` does not bring the old content back.

## 0.9.0

First public beta of Legio, a distributed data and compute grid for the JVM.
The APIs and the storage and exchange formats can still change. Use the same
version for the cluster members, the clients and the console.

### Try Legio

- **Java.** With JDK 25, add `io.fginc.legio:legio:0.9.0` to join the cluster.
  To reach the server over HTTP from Java 17 or later, use
  `io.fginc.legio:legio-nuntius:0.9.0`. The modules are available on the
  [public Maven repository](https://maven.getlegio.dev/io/fginc/legio/legio-nuntius/maven-metadata.xml) and on GitHub Packages.
- **Server and console.** The `ghcr.io/fg1nc/legio:0.9.0` and
  `ghcr.io/fg1nc/legio-console:0.9.0` images target Linux amd64 and arm64. The Helm chart
  lets you deploy the server on Kubernetes.
- **Archives.** The files of the version include the native CLI, the distributions
  of the server and of the console, the Python client `legio_client-0.9.0` and the Helm chart.
  Check the files with `SHA256SUMS`. The `SOURCE` file gives the tag and the commit.

### Data and compute

- **Distributed maps.** Legio spreads the partitions among the members and replicates the entries.
  When the topology is declared, the placement takes hosts, racks and zones into account.
  Optional persistence lets you recover the data after a full stop.
- **Recovery.** If all the copies of a persistent partition are missing at restart,
  the cluster refuses access to this partition until a copy comes back or
  the loss is explicitly accepted. After a long pause, a member suspends the
  writes for `callTimeout`. This delay is 5 s by default and must be at least 1 ms.
- **JCache.** The manager reserves the name during `destroyCache`. If a loading write
  is still in progress at the end of the close timeout, `destroyCache` throws a
  `CacheException` without emptying the map. Wait for the end of the write before you try again.
- **Sharing the cluster.** Applications can share the compute slots by priority
  and by quota. These quotas are meant for trusted applications. `SubmissionQueue`
  lets you defer tasks and limit the submission rate.
- **Batches and simulations.** Free members can take over the available ranges.
  `PhaseBarrier` waits for the distinct contributions. `SimulationSeed` derives the seeds
  by index and `BatchReduction` gathers the results in index order.
  Speculation is off by default. Reserve `Datasets.forPureFunctions()` for
  deterministic processing without external effects.
- **Following computations.** Each `ClusterJobs` run keeps its UUID through recoveries.
  Extensions can follow its events with `ServerExtension.executionAudit()`.
  On failure, `ClusterJobs.result` throws a `JobFailedException`, the HTTP route
  `result` answers 409 and `legio job result` returns exit code 6.
