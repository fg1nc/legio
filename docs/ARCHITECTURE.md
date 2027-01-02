<!-- Keep in sync with ARCHITECTURE.fr.md. -->

# Legio architecture

[Français](ARCHITECTURE.fr.md)

This document describes the target architecture: a **masterless** cluster, where all nodes are equal.
The internal prototype 0.1 had a master (the oldest member). SWIM replaced it before the public beta 0.9.0. The section
[Moving from 0.1](#moving-from-01) gives the order of the changes and what is done.

## 1. Principles

1. **No special node.** No master, no driver, no fixed coordinator. Each node decides locally from
   what it knows, and the nodes converge through gossip with one another.
2. **Available first, tunable consistency.** Without an explicit level, the primary waits for the replication
   attempts and tolerates failures. `ONE` answers as soon as the primary has stored the value. `QUORUM` and `ALL`
   give stronger guarantees, at the cost of availability; `AVAILABLE` requires all the copies that the
   members present allow (file uploads).
3. **One building block = one interface.** Each responsibility sits behind a narrow interface, with a
   default implementation that can be replaced. No service knows the implementation of another.
4. **No third-party dependency** in `legio-core` and `legio-nuntius`. Heavy integrations (Python, Kubernetes, metrics)
   are separate modules that implement interfaces of the core.
5. **Deterministically testable.** Time, network and randomness go through interfaces;
   in tests, a simulation replaces them and replays a scenario exactly from a seed.

## 2. Layers and packages

```
io.fginc.legio.api                  Java 17 contract shared by the member and Nuntius, with Legio, LegioEntries, LegioMap, Codec, Consistency, MapPage and the exceptions
io.fginc.legio.api.protocol         Encoding of batches and pages, contracts for rendering commands
io.fginc.legio                      API of the Java 25 member with LegioNode, LegioMap, ClusterExecutor, LegioConfig, MapConfig, Member and Topology
io.fginc.legio.operations           Java 17 views of processing jobs and files, reports and formats of the compute commands
io.fginc.legio.dataset.api          Dataset facade, planner and contracts of the client and the engine
io.fginc.legio.stream.api           Streaming facade, plans and contracts of the client and the engine
io.fginc.legio.files.api            LegioFiles, FileTreeConfig and FileTreeStats
io.fginc.legio.spi                  Public replaceable interfaces (SPI)
io.fginc.legio.internal.node        Assembly: creates the services and connects them (`Node`, `Machine`). No business logic;
                              also gathers the cluster state (`ClusterInfoCollector`) from the layers.
io.fginc.legio.engine               Engine host, binary storage and compute
io.fginc.legio.collections          Full replication, counters, sets, queues and topics
io.fginc.legio.compute              Optional module legio-compute, execution and retries
io.fginc.legio.batch                Optional module legio-batch, durable batches
io.fginc.legio.coordination         Module legio-coordination, mandates and exclusive commit
io.fginc.legio.dataset              Optional module legio-dataset, placement, exchanges and results
io.fginc.legio.workflow             Optional module legio-workflow, durable workflows of Batch, Dataset and export steps
io.fginc.legio.workflow.yaml        Optional module legio-workflow-yaml, workflows described in YAML: reading, checking, ready-made steps
io.fginc.legio.stream               Optional module legio-stream, execution of streams and checkpoints
io.fginc.legio.files                Optional module legio-files, file trees, blocks and the `legio:` file system
io.fginc.legio.query                Optional module legio-query, indexes and predicate queries of the maps
io.fginc.legio.ids                  Optional module legio-ids, numeric identifiers reserved in blocks
io.fginc.legio.jdbc                 Module legio-jdbc, Java 17 JDBC driver, without a Legio member
io.fginc.legio.jdbc.server          Optional module legio-jdbc-server, JDBC service of a member
io.fginc.legio.internal.crypto      Adapter from Maps to ValueCipherProvider, conditional operations on sealed bytes
io.fginc.legio.internal.nearcache   Adapter from Maps to NearCacheProvider, quorum check and forwarding of invalidations
io.fginc.legio.internal.data        Map operations, replication, read repair, hinted handoff, anti-entropy
io.fginc.legio.internal.partition   Partition placement, primaries, epochs, partition states
io.fginc.legio.raft                 Optional module legio-raft, consensus and engine registry
io.fginc.legio.cp                   Optional module legio-cp, sessions and CP structures
io.fginc.legio.internal.cluster     Gossip membership (SWIM), failure detection
io.fginc.legio.internal.net         TCP transport, message codec
io.fginc.legio.internal.time        Hybrid logical clock (HLC), scheduler (`Scheduler`)
io.fginc.legio.internal.serial      Compact format of keys and values (default Serializer)
io.fginc.legio.internal.store       Local storage of partitions (memory, heap / off-heap split, journal of persistent maps) and of file blocks (memory or disk)
```

**Dependency rules**, checked by an architecture test:

```
api → node → crypto → nearcache → data → partition → cluster → net
api, node, net → engine → value types, spi
legio-dataset → legio-dataset-client → legio-core
legio-stream → legio-stream-client → legio-core
legio-dataset → legio-compute → legio-core → legio-api
legio-dataset → legio-coordination → legio-core
legio-stream → legio-compute, legio-coordination
legio-workflow → legio-batch, legio-coordination, legio-dataset-client → legio-core
legio-workflow-yaml → legio-workflow, legio-dataset-csv, legio-dataset-parquet, legio-dataset-jdbc
legio-files → legio-core
legio-raft → legio-core
legio-cp → legio-core
legio-cp, legio-coordination → legio-raft (runtime)
legio-backup → legio-core
legio-collections → legio-core
legio-files, legio-dataset, legio-stream → legio-operations-api → legio-api
```

- A layer depends only on the layers to its right, on `spi`, `time`, `store` and `serial`. Never the reverse.
  Like `spi`, `time` and `store`, `serial` uses no layer: it depends only on `spi` and on the
  value types of the API (`LegioException`). Only `node` creates it; the other layers see only the `Serializer` interface.
- The lower layers inform the upper layers through **events** (`MembershipListener`,
  `PartitionListener`), never through a direct call.
- The internal messages of the maps, the cluster and the partitions use the transport of the core.
  Each engine registers its own operations in its namespace. Compute and shuffle
  messages travel in the envelopes of `ServiceDirectory`. Storage members
  need no task decoder.
- `io.fginc.legio` (the API) sees only `internal.node` and, in `internal.data`,
  the `Maps` interface and the `MapOperation` operations that `LegioMap` needs.
  The member assembles the engines through `EngineHost`. Each service publishes its local views
  before the member joins. The [domain contracts](reference/member-capabilities.md#facades-and-contracts) live in the optional modules.
  `net` shares the `Fields` encoding primitives with these contracts.
  The internal packages see only the following of the API:
  the value types (`Member`, `MapStats`, `MapTraffic`, `KeyActivity`, `TcpStats`, and the records of the cluster
  state: `ClusterInfo`, `MemberInfo`, `PartitionInfo`, `MapInfo`, `MigrationInfo`, `QuorumInfo`, `Redundancy`, `Topology`, `PlacementInfo`, `PersistenceInfo`, `BackupInfo`, `JvmInfo`,
  and the `RestoreMode` choice of the restore), the configuration (`LegioConfig`, `MapConfig`, `MapStoreConfig`, `TlsConfig` with `TlsMaterial` and `TlsStatus`), `LegioException`
  and its subclasses `QuorumException` and `UnknownOutcomeException`.
  These classes form a separate unit that depends only on `spi`, `time` and `store`: the API and the
  layers therefore have no cycle, even though `Legio` sees `internal.node` and the layers see `Member`.
- The protocol `io.fginc.legio.api.protocol` is shared by Nuntius and the HTTP server.
  It depends only on the value types of the contract and on the JDK. No engine layer
  can reference it. The application codecs stay in `io.fginc.legio.api`.
  In `io.fginc.legio.operations`, `ComputeLines`, `ServiceLines` and `MapLines` delegate the output
  to three providers of `legio-render` through `ServiceLoader`. The CLI and the reports include
  this module at runtime. Neither the engine nor Nuntius needs it.
- The core validates the generations of the members and carries the JVM request. Only
  `legio-metrics` queries the MXBeans, and it keeps the reading for one second per member.
  `ClusterInfo.Renderer` and `JvmInfo.Sampler` sit next to the value types that
  their signatures use. `legio-reports` provides the cluster table and the banner.
  These providers are discovered on demand on the class path or the module path.
- `spi` depends on no other Legio package, not even on the API (`Member.address()` gives the `Address` of a member).
- `ServiceRegistry` discovers the `Connector` descriptors before the port opens.
  The member publishes its active services and their connectors (`+name@version`) in one
  bounded SWIM attribute. The `+` prefix distinguishes connectors from callable
  services. A lookup requires all the contracts to be present in the same
  announcement, on a live member that is not in maintenance. On receipt, the engine checks
  the local requirements before it runs the task. The [five-JVM walkthrough](../scripts/qualification/first-cluster/README.md#placement-with-five-jvms)
  checks the placement with several combinations of modules.
- `legio-compute` provides applications and portable queries on demand through
  `MemberContext.Operations`. The optional service `compute@1` adds Java execution,
  concurrency, retries and named jobs. The core keeps the admission of
  operations, class filtering and access to the partitions.
- [The Dataset client](../legio-dataset-client/README.md) and [the Streaming client](../legio-stream-client/README.md)
  carry their contracts in `io.fginc.legio.dataset.api` and `io.fginc.legio.stream.api`. They choose a
  `ServiceDirectory` target at each call and publish no service. The
  coordinator decodes a bounded request before it admits the plan. The exchanges
  use the versioned operations `dataset.client.1.*` and `stream.client.1.*`.
  The plan and the response must each fit in one message. A lost response
  leaves the outcome unknown. Dataset recovery separates acceptance from
  observation of the result, and the observer does not create a new mandate.
- `legio-dataset` declares its dependency on `compute@1`. The facade compiles the plan into a `JobPlan`
  and provides the Java `DatasetRuntime`. The engine prefers the primaries that announce
  `dataset@1` and the connectors of the stage, then spreads the remaining partitions
  across the compatible executors.
  `EngineHost` exposes the paged read of a partition, the operations on the maps
  reserved for the service and the scheduler of the member. Providers are trusted.
  The separation of the JARs is not a sandbox for third-party code.
- A direct count without publication reads the pages without registering a job. The recovery
  of ordinary tracked actions stays tied to the primaries equipped with Dataset.
  [Actions with recovery](../legio-dataset/README.md#resume-a-job-after-the-loss-of-c)
  entrust the commit of each state change to `legio-coordination`.
  The core exposes conditional reads and writes of bytes through `EngineHost.Registry`.
  The private Raft group `legio.engines` isolates these operations from the public CP maps.
  In `legio-raft`, `RegistryMachine` changes the value and the index of the active entries together.
  The operation identifiers make it possible to replay a lost response.
  Each snapshot also freezes the recent responses and the date of the last
  early eviction. A new attempt whose outcome is uncertain after
  an eviction is refused. The registry format is specific to this version.
- `legio-files` uses operations on bytes in the maps reserved for files.
  `internal.crypto` wraps `Maps` (section 12). `node` places it in front of `data` when a key is configured.
  `internal.nearcache` is built the same way (a `Maps` over the one of `data`, which sees only `Maps` and
  `MapOperation`); `node` places it between `crypto` and `data`, so the cache keeps only
  sealed values.
- No cycle between packages, no singleton, no mutable static state. The only exception is
  imposed by `java.nio.file`: the JDK creates a single instance of `LegioFileSystemProvider` per JVM
  and `Path.of(URI)` gives it only the URI; this instance therefore keeps the file systems of the
  started nodes (instance state, no static field, see section 11).

The [`checkModularity`](../gradle/modularity.gradle.kts) task of each Java project runs
with `check`. It checks the resolved dependencies of the core and the API, forbids the other
projects from using `io.fginc.legio.internal` and compares the monitored classes and methods with
[`core-surface.txt`](../gradle/core-surface.txt). A change to this file requires a
[modularity review](guidelines/modularity.md). The check does not detect every
piece of new logic added to an existing method.

The architecture test (`ArchitectureTest`, [ArchUnit](https://www.archunit.org/), a dependency used
only for verification) reads the compiled classes of the core, tests excluded: every bytecode dependency counts,
including a chained call without an import (`node.membership().view()` from the API is refused). Rules:

- `layeredArchitecture()`: the order of the layers above, the shared packages, the API that the inside sees
  only through its value types, and these value types that use only `spi`, `time` and
  `store`. Only the dependencies on `io.fginc.legio..` count (the JDK is free), but all of them do: a
  class outside every layer, and so a new package, makes the test fail until it has its
  place here and in the test;
- the API sees only the entry points of `internal.data`.
  `internal.crypto` and `internal.nearcache` see only `Maps` and `MapOperation` in `internal.data`;
- no cycle between these units (`slices()`, the value types of the API forming their own unit);
- in the exported packages of the core and the API, the public or protected fields, parameters and
  return types name no type of `io.fginc.legio.internal`, including in generic arguments,
  arrays and the bounds of the generic types of methods.
- every static field is `final`; no `System.out`, no `System.err`, no `printStackTrace()`.

`ArchitectureViolationsTest` runs these rules on test classes (`io.fginc.legio.archfixture`, same
layout as the core) that each break one rule, to prove that the rules detect the fault.
The other modules have their own rules: `legio-server`,
`legio-console` and `legio-examples` use the public APIs of the modules, never `io.fginc.legio.internal`; only the entry point of the console chooses its streams (the rest writes through `ConsoleOutput`); the server
does not write to the console except for logs; `legio-examples` never writes to `System.out` or
`System.err`: what a demo shows goes through slf4j (`DemoOutput`), like the logs. The modules
`legio-dataset-*`, `legio-stream-kafka`, `legio-sql` and `legio-jcache` have the same rules (public API only, no mutable static state, slf4j).
In `legio-sql`, only `internal.plan` sees Calcite: neither the API nor `internal.exec`, the code sent to the members, sees it.

### Modules

The server and the console include `legio-pem`, `legio-trust`, `legio-crypto`, `legio-persistence` and `legio-nearcache` at
runtime. The Spring Boot starter also provides the local cache. These modules
use the public SPIs of the member. None exports a package, and none is required
to start a node without these features.

```
legio-api        io.fginc.legio.api                                   JDK 17 only
legio-operations-api  io.fginc.legio.operations                       legio-api, JDK 17
legio-core       io.fginc.legio, spi, engine, internal.*             api, JDK 25 (java.base)
legio-raft        io.fginc.legio.raft                                core
legio-cp          io.fginc.legio.cp                                  core, raft at runtime
legio-backup      io.fginc.legio.backup                              core
legio-collections io.fginc.legio.collections, api                    core
legio-compute    io.fginc.legio.compute, protocol                    core
legio-coordination  io.fginc.legio.coordination                     core, raft at runtime
legio-batch      io.fginc.legio.batch, protocol                      core, operations-api, compute, coordination; metrics optional
legio-dataset-client  io.fginc.legio.dataset.api, client, protocol         core
legio-stream-client   io.fginc.legio.stream.api, client, protocol          core
legio-dataset    io.fginc.legio.dataset                            dataset-client, compute, coordination, operations-api
legio-stream     io.fginc.legio.stream                             stream-client, core, compute, coordination, operations-api
legio-workflow   io.fginc.legio.workflow                           batch, coordination, dataset-client
legio-workflow-yaml  io.fginc.legio.workflow.yaml                  workflow, dataset-csv, dataset-parquet, dataset-jdbc, SnakeYAML Engine, slf4j
legio-files      io.fginc.legio.files, api                         core, operations-api
legio-metrics    JVM probe, MXBean and Prometheus format        core, java.management
legio-spring-boot-starter   embedded node managed by Spring Boot, Spring cache  core, spring-boot-starter; spring-boot-cache and Micrometer optional
legio-otel       traces of map operations                       core, OpenTelemetry API
legio-otlp       logs, metrics and traces of legio-server over OTLP   core, metrics, otel, reports, Logback, OpenTelemetry SDK
legio-crypto     application-side encryption                     core
legio-persistence  journals, snapshots and blocks on disk        core
legio-nearcache  local memory and invalidations                  core
legio-query-cache  local views of a predicate, JDK 17            legio-api
legio-query      indexes and predicate queries                   core
legio-ids        64-bit identifiers reserved in blocks, JDK 17   legio-api
legio-trust      profile and authorization of managed members     core
legio-pem        PEM certificates and keys in memory             core
legio-offheap    off-heap map entries (FFM)                     core
legio-server     standalone node, HTTP API                      core, files, operations-api, dataset-client, stream-client, workflow-yaml, reports, metrics, slf4j, Logback; offheap at runtime
legio-console    embedded launcher, local web page (--ui)       core, files, operations-api, cli, reports, slf4j, Logback, picocli, JLine, jdk.httpserver; dataset-jdbc, sql optional
legio-examples   one demo per key feature, run by a test        core, server, python, nuntius, cli, dataset-*, sql, jcache, metrics, otel, offheap, spring-boot-starter, OpenTelemetry SDK, slf4j, Logback
legio-python     Python scripts                                 core, GraalPy
legio-nuntius    HTTP client                                    operations-api, java.net.http (JDK 17)
legio-nuntius-quarkus  HTTP client in Quarkus                  nuntius, Quarkus
legio-nuntius-spring-boot-starter  HTTP client in Spring Boot  nuntius, spring-boot-starter
legio-render     text and JSON output of the commands           operations-api, JDK 21 only
legio-cli        commands and native HTTP launcher              nuntius, render, Picocli, JLine, Gson
legio-reports    rendering, launcher options, web resources     core, files, operations-api, dataset-client, metrics, render, picocli, jdk.httpserver
legio-dataset-files    files of the CSV and Parquet connectors  none; package exported to them only
legio-dataset-csv      CSV source and sink                      dataset-client, dataset-files, FastCSV, slf4j
legio-dataset-jdbc     JDBC source and sink                     dataset-client, java.sql, slf4j
legio-dataset-parquet  Parquet source and sink (in-house format)  dataset-client, dataset-files, slf4j
legio-sql              SQL queries on datasets                  dataset-client, dataset-parquet, dataset-jdbc, Calcite
legio-jdbc             JDBC driver (JDK 17), no Legio member    Avatica
legio-jdbc-server      JDBC service of a member                 core, sql, Avatica; dataset at runtime
legio-stream-kafka     Kafka source and destination of streams  stream-client, slf4j, kafka-clients
legio-jcache           JCache provider (JSR-107)                core, slf4j, cache-api, java.management
legio-service-test     echo provider for the SPI tests               core, never published
legio-testing          test ports reserved across JVMs (TestPorts)  none; test class path of the other modules, never published
```

The application modules use Legio as an application does: through the public API. `legio-examples`
keeps one demo per class in `io.fginc.legio.examples.<domain>` (`map`, `serial`, `cluster`, `files`,
`crypto`, `compute`, `structures`…), registered on one line of `Demos.ALL`; the `DemosTest` test runs them all. A
key feature arrives with its demo, in the same PR.

<a id="sql"></a>
**SQL.** `legio-sql` separates planning from execution. In `internal.plan`, `Syntax` lets through only
the known constructs, then Calcite validates the query and produces a relational plan, without adding a conversion
or simplifying a condition. `Translator` walks this plan from the tables up and adds one Dataset operation per
node: a new operator is a new case. Between two operations, a row is an array that keeps one slot per
field, `null` if nothing reads it: the indexes of the plan stay valid. The expressions become `Expr` objects of
`internal.exec`, serializable records without Calcite, the only ones that travel. An aggregate becomes a `reduceByKey`:
`GroupKey` writes equal values in the same way and puts the `NULL` values in a list, because Dataset compares the bytes
of the keys and refuses a null key. Without `GROUP BY`, an empty state added to the partitions guarantees the result row.
For a join, `Joins` sorts the
parts of the `ON` and the `WHERE`: equalities, which become the key, conditions on a single table, conditions on each
pair. A condition moves before the join only if the result does not depend on it and if it cannot fail.
For a map, `MapKeys` takes from the condition the only keys that can match, when it names them.
`JoinKey` gives the rows that an outer join keeps without a match, `NULL` included, a key that is absent from
the other table. `Pushdown` offers the source a part
of the condition, which the members evaluate again in full: the source may keep too many rows, never lose any.
`Translator` records each `SqlStep` of the readable plan where it adds the operation, and `Text` writes the `Expr` that
run: the plan cannot describe anything other than the computation.

**`legio` command.** In `io.fginc.legio.cli`, each `CommandSession` keeps its current map and runs
the commands on a `LegioClient` interface. `HttpBackend` creates a single Nuntius client at the first remote
call. The native binary contains neither the core nor the classes of the server. In `io.fginc.legio.console`,
`EmbeddedClient` uses the node of the launcher. Picocli handles the commands specific to the node, including the
compute demonstrations. The same JLine editor completes commands and maps in both
terminals. For the HTTP client, `GET /api/maps?format=names` applies the read rights of the token.
**Launcher options.** The `Setting.MEMBER` table of `legio-reports` maps each variable of a member to
its option. `LauncherOptions` derives the parsing and the help from it with Picocli, through its programmatic API, for
`legio-server` and `legio-console`. The options form a completed environment, which `LegioConfig` reads like
the variables. A test compares the table with the variables that the configuration requests and with the [configuration table](reference/configuration.md#configuration).
The native client `legio` does not embed this table. It has its own, `Commands`: the arguments, the options
and the action of each command. Picocli derives the parsing and the help from it, and completion reads it too.

The server and the embedded launcher use `io.fginc.legio.reports` to produce the same tables and
JSON documents from the cluster view and the list of applications. `MapReports`
shares the statistics and the sorted pages between the two launchers. `MapOperationsApi` checks
the rights on the decoded name before it accesses a map. The Nuntius client keeps the consistency
options on a view limited to the command. The full-screen mode of the console (`tui`) draws its
panels with the `Display` of JLine from `ClusterInfo` and the public statistics. A
`LineReader` does not share the screen with this drawing: `TuiInput` therefore edits the command line and
reuses the history, the parser and the completion of the shell reader.

**Console events.** `LiveEvents` provides the same lines to `EmbeddedClient` and to
`EventsApi`. A map listener, filtered by the primary if it follows a key or a predicate, puts its changes in a queue of 256 lines. The reader
drains the earlier lines before it reports an overflow. Closing unregisters the listener.
For a topic, `ReliableTopic.read` reads a batch on a snapshot of the replicated buffer. The client
keeps the position without creating a permanent cursor in the cluster. Nuntius validates the SSE
identifier after it receives the end separator and hands the line to the caller. A reconnection
reinstalls the map listener with a warning, or resumes the topic at this position.

**Metrics and traces.** `NodeMetrics` reads the local view (`LegioNode.info()`) on demand without
calling the other nodes. The MXBean exposes a composite attribute, and the HTTP server returns
the same gauges on `/metrics` with the operator rights or the `metrics` right. The server removes the MXBean at shutdown.
The optional `MapTracer` SPI surrounds the routing of a single-key operation on the caller side,
retries included. It receives only the type of the operation and its success. An asynchronous operation
goes through `startDetached`, whose span follows no thread. The runtime exceptions
of the tracer are isolated from the result. Only the `legio-otel` adapter depends on the
OpenTelemetry API, and the SDK remains the responsibility of the application, or of `legio-otlp` in `legio-server`.

**Logs over OTLP.** `legio-server` looks for a `Telemetry.Provider` (`io.fginc.legio.reports.spi`) with `ServiceLoader`
before it starts the member, then gives it the node. `legio-otlp` adds a Logback appender at the root. The SDK
freezes the identity of the source when it is created: the earlier lines therefore wait in memory. `Delivery` admits no
more lines than the queue of the SDK holds, because the SDK loses the following ones without saying so. The Docker image
embeds the module through a separate Gradle configuration (`imageClasspath`).

**Metrics over OTLP.** `NodeMetrics.measures()` is the single source of `/metrics` and of the export. `OtlpMetrics` reads it
once per interval, on the thread of the SDK. It filters out the measurements that the SDK takes of itself and ignores the
refusal of a retried export that a more recent one has overtaken.

**Traces over OTLP.** `Telemetry.mapTracer()` gives the tracer to the configuration, before the member starts. The SDK
exists only afterwards: `OtlpTraces` therefore traces nothing until then, then delegates to `OpenTelemetryMapTracer`. `HttpApi`
opens `Telemetry.received` around each admitted request, once the caller is authenticated, so that its operations follow
`traceparent`. If traces are not requested, the configuration has no tracer and the path of an operation does not change.

**Server extensions.** `Extensions` uses `ServiceLoader` to look for the `ServerExtension.Provider` (`io.fginc.legio.server.spi`)
that `LEGIO_EXTENSIONS` names, and only those. They start before the member, which enables their services, and receive the node
before the API opens. Two rules guide failures: an extension never stops the member, and its absence never opens
the API. If the member does not start with their services, `LegioServer` starts it again without them. `Entrance` checks the
tokens of the server, then queries each `SignIn`, and refuses everyone when neither is left. `MapAccess` carries the
rights, wherever they come from: no route distinguishes a client of `LEGIO_HTTP_CLIENTS` from a caller recognized by an
extension. Legio depends on no extension. The number `ServerExtension.CONTRACT`, copied by the compiler, discards those
that were compiled for other contracts.

**Web console** (`legio-server`). On the HTTP port of the node, `HttpApi` serves the text API, `GET /info`,
the read-only JSON API (`MapsApi`: `/api/maps`, `FilesApi`: `/api/files`, `DatasetsApi`: `/api/datasets/jobs`), the applications
deployed for the operator (`ApplicationsApi`: `GET /applications`, `DELETE /applications/{id}`) and the page
(`WebUi`: static HTML, CSS and JavaScript embedded in the jar, without a framework or a CDN), which
queries these routes every 2 s, on a reading of the cluster shared by the open pages (`SharedClusterInfo`). It goes only through the public API: `clusterInfo()`,
`LegioMap.stats()`, `LegioMap.describePage()`, `LegioFiles.on(legio, name)`, `LegioFiles.fileSystem(legio)` and `Datasets.on(legio).jobs()`. A server node
has neither the classes of the applications nor their keys: `Serializer.describe` renders a value as text
through the `ValueRenderer` provider of `legio-reports`. The default reader
(`internal.serial.StoredValueReader`) walks through the bytes and passes on the elements as it
reads. Records and enums remain identified by their name, Java streams are never
deserialized. An explicitly registered codec can read its own type. A sealed
value is reported as encrypted, its key (HMAC) shown in hexadecimal. Once bound, `HttpApi`
publishes its base URL as the member attribute `http.url` (`LegioNode.setMemberAttribute`, section 4);
each console reads these attributes in `/info` and links to the consoles of the other members. The
core knows nothing about HTTP: it carries opaque key-value pairs.

**Local page of the console** (`legio-console --ui`). `WebConsole` serves a page on the HTTP
server of the JDK, on the loopback interface by default. The single-use token of the displayed URL is exchanged
for an `HttpOnly` session cookie; the browser is launched on a private file that leads to
the URL, never on the URL itself (everyone can read the arguments of a process); reads need only the cookie, writes require the session
token in the `X-Legio-Token` header, which another site cannot set. The actions of the page are console commands: `WebShells`
runs their words with `CommandSession` and `ConsoleShell`, like the shell, and returns the text
or JSON output of the command. Only file upload and download have their own routes. `LiveEvents`
pushes `info --json` and `apps --json` through Server-Sent Events when they change. The page of the
console and that of the server share `app.css` and `common.js` (cluster view, partition
grid), served by `WebAssets` of `legio-reports`. Colors, fonts, rounded corners and icon are in
`ui/themes/<name>/`; `LEGIO_UI_THEME` chooses the folder. To add a theme: copy a folder,
change its values, add a constant to `WebTheme`. `WebThemeTest` refuses a missing variable
or a color written in `app.css` or `observatory.css`. `FileReports` returns the same
directory document for both.

### Services between members

The [registry](../legio-core/src/main/java/io/fginc/legio/internal/node/ServiceRegistry.java)
is specific to each member. The core knows only the descriptions and the exchanges
needed to connect the extensions to the transport and the lifecycle. The only
addition to the monitored surface of `LegioNode` is `serviceDirectory()`. The protocol
of each service stays in its module. The [echo provider](../legio-service-test/README.md)
is limited to tests.

- **Activation.** Without a local request, the registry goes through no provider.
  Otherwise, `ServiceLoader` instantiates the descriptions. A missing dependency, several
  providers of the same name/version pair or a cycle prevent the port from opening.
  The member starts only the requested services and their dependencies after it
  joins. A failure closes them in reverse order.
- **Discovery.** The reserved SWIM attribute `legio.services` contains the
  `name@version` pairs, sorted and separated by commas. The name is limited to 63 ASCII
  characters among lowercase letters, digits, dots, hyphens and underscores. It starts
  with a letter. The version is a positive integer. The list takes one of the 32 ordinary
  slots, with a limit of 1,024 characters. A member without a service announces
  no list. The incarnation orders the announcements within a generation.
- **Transport.** Messages 180 and 181 carry the request and the response. A request
  targets the announced UUID and generation, a capability and an operation of at most
  128 characters. The bytes are bounded by `Messenger.maxItemBytes()`. The request number
  matches the response to the call. It does not guarantee deduplication. `callTimeout` bounds
  the wait of the caller and gives the handler a budget. Its expiration does not cancel
  any effects. The mechanism relies on the peers admitted by the transport.
  It adds no individual access control per operation.
- **End of service.** The recipient checks the identity of its own instance,
  the contract and the admission again before it calls the provider. Maintenance takes into account
  the calls in progress and `busy()`. During a shutdown, the last active handler
  releases the providers if the member has already asked for them to be closed.

### v1 HTTP clients

In `legio-server`, `HttpApi` authenticates the requests to `/v1/`.
`ClientApi` splits the raw path, decodes each segment once, then
checks the rights through `MapAccess` before any access to the map. The member
contacted delegates the routing to the distributed map. The clients follow
neither the topology nor the internal protocol between members. The [v1 contract](../clients/README.md)
defines the format of the strings and the HTTP statuses. `GET` reads the value through
`LegioMap.getChecked(key, String.class)`: a value of another type, or of a
class that the server does not have, gives 409; `DELETE` goes through `LegioMap.delete`,
which does not decode the old value.

**Common limits of the HTTP servers.** Before the first HTTP server of the process, `HttpLimits` sets
`jdk.httpserver.maxConnections` (`LEGIO_HTTP_MAX_CONNECTIONS`, 512) and
`sun.net.httpserver.maxReqTime` (`LEGIO_HTTP_REQUEST_TIMEOUT`, 60 s): a half-sent
request, before any authentication, no longer holds its connection forever. The duration of the
responses is not bounded, because of the event streams, which `EventsApi` limits to 8 per identity
(per address without a token) and to half of the connections. `/health/safe/` counts
only the waits of more than 5 s, per address: the readiness probe is never refused.
`HealthProbes` also serves these routes, alone, on `LEGIO_HTTP_PROBE_PORT`: the JDK counts the connections
per server, so those of the API take no place there. This port stays in plain HTTP.
`GET /map-ops/<map>/query` answers in pages (`LegioMap.page(cursor, limit, filter)`) bounded in
lines and in characters: the node holds only one page of entries at a time.

**Defenses of the API without a token.** `HttpAddress` binds the API to `127.0.0.1` as long as no
authenticator protects it, except with `LEGIO_HTTP_BIND_ADDRESS`. The choice is made after
`Extensions.protect`: a discarded extension leaves an authenticator that refuses every
caller without a token. Without an authenticator, each context (except `/health`) goes through the
`BrowserGuard` filter: `Host` must name the server
(IP address, `localhost`, its names, `LEGIO_HTTP_ALLOWED_HOSTS`), and a write
that carries an `Origin` from another site is refused (403). `MapAccess.administrator`
reserves the administration writes for the loopback interface, without a proxy header
(`Forwarded`, `X-Forwarded-For`, `X-Real-IP`); `/compute/` always
requires the operator token. With a token, these checks serve no purpose: another
site cannot add the `Authorization` header. The 500 responses carry a
fixed message, the detail goes to the log. `WebUi` sends a content policy
(`default-src 'self'`, `frame-ancestors 'none'`).

## 3. Main interfaces

These are simplified extracts: the exact signatures are in the code and the Javadoc.

```java
// --- io.fginc.legio.spi: replaceable by configuration ---------------------------------------------

/** Sends messages to other nodes. Implementations: TCP, simulation. */
public interface Transport extends AutoCloseable {
    Address localAddress();
    CompletableFuture<Message> request(Address to, Message message, Duration timeout);
    void send(Address to, Message message);                 // without a response (gossip)
    void onMessage(MessageHandler handler);
}

/** Finds nodes to contact to join the cluster. Multicast, seeds, DNS, Kubernetes. */
public interface Discovery extends AutoCloseable {
    List<Address> candidates();
}

/** Turns keys and values into bytes. Default: compact format (internal.serial). */
public interface Serializer {
    byte[] toBytes(Object value);
    Object fromBytes(byte[] bytes);
}

/** Format of an application class in the default serializer, chosen by its identifier. */
public interface TypeSerializer<T> {
    int typeId();                                  // >= 64, stable: part of the stored format
    Class<T> type();
    void write(T value, ValueWriter out);
    T read(ValueReader in);
}

/** Physical time. Simulation in tests. */
public interface Clock {
    long millis();
    long nanos();
}

// --- io.fginc.legio.internal.time: provided to each node by its Machine (internal.node) ------------

/** Threads, timers and waits of a node. Real: ThreadScheduler. Simulation: virtual time. */
interface Scheduler {
    void execute(String name, Runnable task);
    Cancellable schedule(Duration delay, Runnable task);
    Cancellable repeat(Duration period, Runnable task);
    void sleep(Duration duration);
    <T> T await(CompletableFuture<T> future, Duration timeout);   // and without a timeout
    void close();
}

// --- io.fginc.legio.spi, continued ------------------------------------------------------------------

/** Local storage of the entries of a partition. Default: heap; journal on disk; off-heap (legio-offheap). */
public interface PartitionStore {
    Versioned get(int partition, String map, Key key);
    void put(int partition, String map, Key key, Versioned value);   // keeps the most recent
    void putAfter(int partition, String map, Key key, Versioned value,
                  Runnable beforePublish);   // reserves, then journals (beforePublish), then publishes
    Stream<StoredEntry> scan(int partition);
    MerkleTree digest(int partition);
    void drop(int partition);
    void touch(int partition, String map, Key key, long millis);     // read: last access, +1 hit
    int liveCount(int partition, String map);                        // eviction, statistics, size()
    long liveBytes(int partition, String map);                       // key + value bytes (statistics)
    int expiringCount(int partition, String map);                    // entries with a time to live; -1: unknown
    int removedCount(int partition, String map);                     // tombstones; -1: unknown
    long forEachVersion(int partition, String map, long cursor, int limit,
                        Consumer<EntryVersion> action);              // purge: one chunk, next cursor (0: end)
    List<StoredEntry> sample(int partition, String map, int count, RandomGenerator random);
    Set<String> maps(int partition);                                 // maps present (write-behind queues)
}

/** Bytes of the file blocks, per partition. Default: memory; provided: disk. */
public interface BlockStore extends AutoCloseable {
    void write(int partition, String id, byte[] header, byte[] data);   // atomic, durable on return
    byte[] read(int partition, String id);          // verified; CorruptBlockException if damaged
    void delete(int partition, String id);
    void clear(int partition);
    void headers(int partition, BiConsumer<String, byte[]> action);     // restart, without reading the data
}

/** Which entry to evict from a sample. LRU by default, LFU provided. */
public interface EvictionPolicy {
    int compare(EntryAccess a, EntryAccess b);
}

/** Value to keep when two copies of an entry diverge, per map. Default: latestWins() (HLC). */
public interface ConflictResolver<K, V> {
    V resolve(K key, Version<V> older, Version<V> newer);   // associative, idempotent, deterministic
}

// --- io.fginc.legio.internal: contracts between services --------------------------------------------

/** Who is alive, according to this node. */
interface Membership {
    Member self();
    ClusterView view();                              // ALIVE and SUSPECT members
    List<MemberRecord> records();                    // state and incarnation of each known member
    void addListener(MembershipListener listener);   // viewChanged, memberChanged, memberRestarted, leaving
}

/** Where each partition lives, and in which state. */
final class PartitionService implements MembershipListener {
    int partitionOf(byte[] key);
    PartitionTable table();                          // primary and copies of each partition
    ReplicaState state(int partition);               // copy of this node: SYNCING, ACTIVE, LEAVING or none
    long epoch(int partition);                       // highest epoch seen
    boolean serves(int partition);                   // primary and copy ACTIVE
}

/** A map operation. One class per operation: Get, Put, PutIfAbsent, Replace, Remove... */
sealed interface MapOperation permits Get, Put, PutIfAbsent, Replace, ReplaceIf, Remove, RemoveIf, Process {
    boolean isWrite();
    OperationResult apply(Versioned current, Timestamp now);   // pure: no network, no lock
}
```

The key point of `MapOperation.apply`: the logic of an operation is a **pure function** of
the current entry. Network, replication, locks and retries are handled only once,
around it, by the data service. Adding an operation = adding a class.

## 4. Membership: SWIM gossip

Each node keeps its own list of members (`SwimMembership`), each with an **incarnation
number** and a state (`ALIVE`, `SUSPECT`, `DEAD`, `LEFT`). Between two pieces of news about the same
member, the higher incarnation wins, then, at equal incarnation, the worse state; `LEFT` is
final. This is a total order: each node ends up with the same state whatever the order in which
the news arrives (`MemberTable`). Two rules complete it:

- **A node observes a death for itself.** When news of `DEAD` arrives from another node about a member that
  this node still counts, it only makes the member `SUSPECT` (at the same incarnation): only the node's own suspicion
  timeout declares it dead. Without this rule, on return from a network partition, the old deaths spread by
  the other side remove members that are alive and well, and that do not have time to refute.
- **One address, one member.** The sender of a `Ping`, `PingReq`, `Sync` or `SyncResponse` speaks
  for itself: any other identifier counted at its address is a replaced process, declared
  `DEAD`. A node does the same with another identifier announced at its own address. A process
  restarted at the same address therefore replaces the old one at once, without waiting for the suspicion.

- **Probing.** At each period (`probeInterval`, 1 s), a node pings the next member of a randomly
  shuffled round (a newcomer is inserted at a random place of the current round). Without
  a response within `probeTimeout` (500 ms), it asks `indirectProbes` other members (3) to ping it
  in its place (*indirect ping*, `PingReq` then `IndirectAck`). If nobody has a response by the next
  period, the member becomes `SUSPECT`. A ping targets an identifier: another process
  restarted at the same address does not answer in place of the old one.
- **Suspicion.** A suspect member that learns it is suspected increases its incarnation and
  makes it known: this cancels the suspicion. Otherwise, after `suspicionTimeout` (5 s) on a node, that node
  declares it `DEAD`. This delay avoids declaring dead a node in a GC pause. To speed up the refutation,
  a message to a member first carries what the sender holds against it, and each ping carries
  the state of its sender: a node declared dead that still speaks learns it at once.
- **Connection refused.** A machine whose Legio process is dead answers "nobody is listening here".
  The transport reports it with `ConnectionRefusedException`, never for a timeout or an unreachable
  machine. As soon as a request to a member breaks, or another member suspects it, the node
  pings it out of turn (at most one check per member and per `probeInterval`). At the first refusal, the
  member becomes `SUSPECT` and other members try in turn; at the second, `probeTimeout`
  later, it is `DEAD` without waiting for `suspicionTimeout`, unless the member itself or another member has shown it
  alive in the meantime. The verdict also requires that the member has sent nothing to the node (ping, indirect
  ping, `Sync`) for `probeInterval` + `probeTimeout`/10 (1.05 s by default): otherwise the node
  pings it again when this delay has elapsed, and a message received by then leaves the member to the suspicion
  timeout. A killed process sent its last message before its death: it leaves the view at most
  about 1.05 s later, instead of 0.5 s when it had just spoken. A process that spoke to the node
  after it refused the node a connection (same `generation`) is never again declared dead on
  refusals: only `suspicionTimeout` and its refutation decide, until it answers a direct
  ping again. A message received less than `probeTimeout`/10 (50 ms) after the first refusal does not count: the
  process may have sent it before it died. It only makes the node wait for another 1.05 s of silence.
  Each node does its own check: a node always observes a death for itself.
  A member in a GC pause or cut off from the network refuses nothing: it keeps its whole delay. A machine that is
  switched off or a container whose address disappears refuses nothing either, and takes the full delay. A
  firewall that rejects connections to a member in both directions looks like a death if no
  other member gets through: each side concludes faster, as for a network partition. If it rejects in only
  one direction (one-way address translation, wrong public address) and the member keeps
  pinging the node, the member is suspected, refutes and stays in the view. It can leave it
  only before its first message to the node after a refusal, when it pings the node only once per
  round (three members or more): in simulation, two removals at most in the first seconds,
  then none. A process killed and started again within a few seconds therefore leaves the view and comes
  back to it; `baselineDelay` keeps its partitions for it.
- **Dissemination.** State changes travel as attachments to pings and responses
  (*piggyback*, 16 at most per message), each one λ·⌈log₂(n+1)⌉ times with λ = 4, the least sent
  first (`Dissemination`): each piece of news reaches the whole cluster in O(log n) periods, without
  an extra message.
- **Push-pull.** `Sync` exchanges the full lists, tombstones included. It is used to join, to
  resynchronize with a random member every `syncInterval` (5 s), and to contact an address
  of `Discovery` that no counted member has: this is how the two sides of a network partition find
  each other again (section 8).
- **Joining.** A new node sends its list to all the addresses of `Discovery` and receives the
  full list of the first one that answers. There is no admission: it is part of the cluster as soon
  as it is known. If nobody answers, it forms a cluster alone, and push-pull will find the
  others. A cluster with another name refuses the `Sync`. An address that speaks another [cluster protocol](#cluster-protocol)
  prevents the node from starting.
- **Leaving.** A clean shutdown first transfers the partitions of the node (section 6), then sends `LEFT`
  to each member, which spreads it. Its TCP links then close in the order described in
  "Departure of a member and TCP links".
- **Attributes.** A member publishes a few public key-value pairs about itself
  (`LegioNode.setMemberAttribute`, 32 at most, key ≤ 128 characters, value ≤ 1024), like the *meta*
  of memberlist or the *tags* of Serf. They are in `MemberRecord`, not in `Member`: `Member`
  is the identity (table key, partition table, each routed message) and never changes,
  whereas attributes change during the life of the process. Publishing them increases the incarnation
  of the member: the new set wins everywhere by the state rule, travels through dissemination
  and push-pull like a state change, and a refutation keeps it. On the wire, a
  `MemberRecord` carries after the state a `short` (number of attributes), then the pairs in UTF.
  `MemberInfo.attributes()` exposes them; `legio-server` puts `http.url` there. Four keys are reserved:
  `legio.cluster.policy` (cluster state, outside the 32), `legio.cluster.reference` (reference members
  of detached computations, section 9, outside the 32), `legio.cluster.entry` (process through which the member
  entered its cluster, section 5, outside the 32) and `legio.topology` (section 5, counted in the 32);
  `attributes()` does not show them.
- **Tombstones.** A `DEAD` or `LEFT` member stays in the list for 10 suspicion timeouts, so that
  old news does not bring it back to life, then it is forgotten. The other members forget it at about
  the same time but not at the same instant: the forgotten tombstone is therefore remembered, outside the
  list, for one more retention period, and a tombstone that it beats is ignored instead of coming back as
  a new tombstone and setting off again to the others. `ALIVE` or `SUSPECT` news goes through as for
  an unknown member: a member cut off while it was being declared dead never knew of its death and must be able
  to come back.
- **Stable identity.** A node keeps its identifier (uuid) across restarts
  (`internal.node.NodeIdentity`): file `node.id` in `dataDir` (locked while the node
  runs), or by default in the first free location `~/.legio/<cluster>/node-<n>`, or the
  fixed identifier `nodeId` (pod name of a StatefulSet). `persistIdentity(false)` draws a new
  identifier at each start (tests). Each process has a **generation**: its start
  time (`MemberRecord.generation`). The order of the news becomes: generation, then
  incarnation, then state; a more recent generation replaces even `LEFT`. A counted member that
  comes back with a more recent generation has **restarted**: it stays in the view (same uuid, same
  partitions, no rebalancing), but what the old process held is lost; the layers
  learn it through `MembershipListener.memberRestarted` (compute places its tasks again, the
  partitions forget what it had acknowledged). A node that hears about a more recent
  generation of itself (clock moved back) takes that generation plus one. With
  `persistIdentity(false)`, a process restarted at the same address is a new member and
  the old one is declared dead ("one address, one member").

**The view** (`ClusterView`) that the other layers see counts the `ALIVE` and `SUSPECT` members,
sorted by address then identifier. A suspect keeps its partitions: a suspicion is not a
failure, and removing a node in a GC pause would move its data for nothing; an operation to a
member that is really down fails and is repeated until that member is declared dead. "Lite" members
are in the view and take part in failure detection, but not in data placement.

There is no view version common to the cluster: each node has its own sequence of views.
`ClusterView.id()` is a hash of the identifiers of the members: two nodes that count the same
members have the same `id`, which is enough for a migration copy to designate the placement for
which it was computed (with the data members only). It has no order.

Two nodes can briefly have different lists. The rest of the architecture tolerates this:
each node computes its migrations from its previous view, the copies merge by "last
write wins", and the epochs (step 5) then the repairs will make up the differences.

Time, randomness and periods are injected: the clock, the random generator of the
`Machine` (replayable with a seed) and the `Scheduler`, on which `SwimMembership` repeats
`probe()` and `sync()`. No method waits: the responses arrive as futures, and the verdict
of a probe falls at the next period. Only the departure and the first `start()` of the node wait,
through `Scheduler.await`.

## 5. Partitions: placement, primary, epoch

- Each key falls into one of the 271 partitions. The copies of a partition are the `N` live data
  members ranked highest by **rendezvous hashing** (`N = backupCount + 1`) or, when all of them
  declare a topology, spread over different hosts and zones ("Topology"
  below). Each node computes this alone, without any exchange.
- **Affinity.** The partition of a key depends only on its stored bytes:
  `PartitionTable.partitionOf` takes `AffinityFrame.placementHash`, the hash of all the bytes
  (`Arrays.hashCode`) or, for an affinity key, the one carried by its header
  (`0x3D | hash | ~hash | key`, `internal.serial.AffinityFrame`). The API (`StoredKeys`) writes
  this header for an `AffinityKey` key with the hash of the bytes of its affinity: a simple key
  equal to the affinity falls into the same partition, in any map. Each node (lite member, copy that
  merges a range, `KeyOwner` task) therefore finds the partition without the classes of the application,
  and no message changes. The complement makes the header recognizable among the bytes of
  any serializer and the HMACs (2<sup>-40</sup> for random bytes); 61 is a
  type identifier that `DefaultSerializer` never writes. `LegioMap.partitionOf` / `ownerOf`
  give the partition and the current primary of a key (`Maps.partitionOf`, which goes through encryption).
- A **lite member** (`Member.lite()`) is in the member list and computes the same table,
  but is never ranked: it owns no partition and forwards each operation to the
  primary. Its arrival or departure therefore moves no data. Without a data member, the table
  is empty and operations fail after `operationTimeout`.
- The first in the list is the **primary**. It coordinates the writes and the atomic operations
  of the partition.
- **Copies and states.** On each node, each partition has a copy in one state
  (`ReplicaState`): `SYNCING` (fetching its data: it receives the writes, but does not count
  as a complete copy and, as a primary, does not serve yet), `ACTIVE`, `LEAVING` (no longer an
  owner: it hands over its data before dropping them), or none.
- **Entering.** At a view change, a node that becomes an owner of a partition, or that
  becomes its primary, turns its copy to `SYNCING` and **pulls** (`Pull`) the copy of each member
  that is an owner in its previous or new table, one after the other, merged entry by entry
  (last write wins). The copy becomes `ACTIVE` only when each source has given its **whole**
  copy, or has left the view: **a copy is never `ACTIVE` before it has received its data**,
  whatever their size. An operation on a `SYNCING` primary waits (at most one
  `callTimeout`), then the caller tries again: a primary serves only an active copy.
- **Takeover of the primary.** The members can install the new table at different
  moments. As long as the source is still primary and accepts writes, it refuses
  to open a transfer requested by the new primary (`Pull.forPrimary`). The new primary
  tries again while it stays `SYNCING`. It thus receives the last write of its predecessor
  even if the latter remains an owner as a backup and therefore sends no `HandOff`.
  The other transfers, including those of the backups, stay possible. The field added at the
  end of `Pull` is false when absent. The protection requires both members to be up to date.
- **Full store.** The entries that the store refuses during the synchronization (full or
  failing) do not hold it back: the copy becomes `ACTIVE` (primary: it claims its epoch) without
  them, and records them as **missing** (keys per map, `PartitionService.lacks`). A missing key is
  unknown to this copy: the primary does not serve it (the caller tries again), except `set` and
  `delete`, which do not depend on the previous value and make the key known (the deletion places its
  tombstone even if the copy did not hold the value). A traversal or a query on a map that lacks
  some of its entries in the partition also waits, and so do `size()`, `isEmpty()` and the
  views of the whole map (`entrySet`, `keySet`, `values`, `page`): the member refuses the `Scan`
  instead of counting without them, or answers that the partition is not served to a page (`PageRequest`), and
  the caller asks again until `operationTimeout`. The other keys and the other maps of the
  partition are served: deleting files (or anything else) stays possible, and frees
  space. A copy that lacks entries declares itself `SYNCING` (`copies()`): it does not
  count as a copy, and the redundancy is not `SAFE`. It pulls again from its sources still in the
  view and from the other owners (wait doubled up to 30 s) as long as it lacks some; what
  no source offers any more is lost (warning) and is no longer waited for. In a map with a
  maximum size, a refused entry is set aside like an eviction, with the older version
  that the copy held. A receiver of a `HandOff` that could not store everything answers `Failure`:
  the sender keeps its copy and tries again.
- **Primary that stays.** When a member arrives (the holders of the copies that leave the list remain
  members of the view), a primary whose copy is `ACTIVE` and that was already the first of the old list has served
  all the writes that those copies hold: it does not go back to `SYNCING`. It takes the next
  epoch like a synchronization that ends (events numbered in this epoch,
  `Handover.rewritten`), announces it (`Claim`) to its copies without waiting, and keeps serving.
  Exceptions: a new member that it already knew (return from a network cut, with the writes
  of the other side), a member that served in another cluster ("Clusters that meet"
  below), or any new member when the maps are persistent (it may
  come back with its own): the primary then pulls these copies only, in `SYNCING`. When a copy
  goes away because its member has **left the view** (death, departure, network cut), the usual
  synchronization applies: the remaining copies confirm the new epoch before the primary
  serves, which rules out an isolated former primary: its `Backup` messages are refused (`STALE`), and a
  request that it reads more than `callTimeout` late is not served (section 6).
- **Clusters that meet.** A member none of whose *seeds* answers starts alone, serves, then
  finds the others. Neither side has ever seen the other, and each can hold entries that
  the other lacks. When it joins, each member therefore publishes `legio.cluster.entry` (`EntryAttribute`):
  the process (identity and generation) of a member that was there before it, or its own if it started alone.
  When a member enters the view, it arrives empty if it does not have this attribute yet or if it entered
  through a process of this side; otherwise it was in service elsewhere (`PartitionService.settleUnsure`).
  Each copy on this side, primary or backup, whether its list changes or not, then pulls those of **all** the
  members of the other side, in `SYNCING`: any of them can hold entries of the partition. A
  read waits, it does not answer "absent", and the copy counts toward `SAFE` only with the entries
  of both sides. The same applies on return from a network cut. In doubt (the entry member has died
  since), the copy is pulled for nothing: only the differences travel.
    - **In a view that does not change.** A member killed then restarted under the same identity before it is
      declared dead never leaves the view of the others, and a member whose admission response was
      lost is counted there while it starts alone. The attribute published by this new process
      tells whether it served alone (`memberChanged`); an ordinary restart, entered through the others, makes
      them pull nothing. If the attribute names a process whose news has not arrived
      (restarts in a row), the decision waits for it.
    - **The duration of the meeting**, that is twice `suspicionTimeout`. A member that entered through a member of
      the other side also comes from there, and a new owner still pulls from that whole side. A primary that came
      from the other side may have written without its backups on this side as long as it did not count them: when it claims
      the epoch (`Claim`), each backup pulls its copy once more.
    - **A member declared dead that does not know it** (frozen for longer than `suspicionTimeout`, or cut off
      in one direction only) finds the others again although its own view has not changed. Each claim adds 1 to
      the epoch: an `ACTIVE` copy that discovers one further ahead was left out, and
      synchronizes again before it serves (`PartitionService.catchUp`).
- **Transfers in chunks** (`Transfers`, `CopyTransfers`). A copy travels in chunks of at most
  1 MiB (a larger entry goes alone). The `Pull` of chunk 0 opens a transfer: the source
  then takes the **versions** of its copy (`forEachVersion`: no file block read, length
  and digest taken from the references), without the values, and reads the values of each chunk when
  it composes it (an entry changed since then leaves in its current version, an entry that
  has disappeared is skipped): a transfer never holds more than one chunk of values, whatever
  the size of the partition, even one of blocks on disk. The Merkle leaves come from the same
  versions. A source serves at most 16 transfers at a time (beyond that, `Failure`: the requester
  tries again). It serves the copy chunk after chunk (`seq`), keeping only the
  Merkle ranges that differ from the leaves sent by the requester (`leaves`: nothing that a
  previous source has already given comes back). Each chunk has its own timeout (`callTimeout / 2`): a
  late chunk is requested again (wait of 50 ms to 1 s), and a transfer forgotten by the source
  (restart, or idle for `2 × callTimeout`) starts over; the transfer lasts as long as the
  synchronization is the same and the source is in the view. At most 32 transfers (pulled or
  sent) at a time per member, the others wait for their turn. A member that leaves abandons its
  pulls in progress, whose turns go to the copies that it hands over. The merge of each chunk
  runs in a task, never on the thread that reads the connection.
- **Epoch.** Each copy remembers the highest epoch seen for its partition; every message about the
  partition (`Backup`, `Discard`, `Pull`, `Copy`, `HandOff`, `Claim`) carries that of the sender, and the
  receiver keeps the higher one. An epoch beyond 2^62 (`PartitionService.MAX_EPOCH`, which real changes of
  primary never reach) or a partition out of range comes from a faulty or forged peer:
  the message is refused and logged, so that no epoch reaches `Long.MAX_VALUE`. A primary that finishes its synchronization takes the highest
  epoch seen plus one, and announces it to the other copies (`Claim`) before it serves (it waits for their
  answers, at most `callTimeout / 2`): a later primary, which pulls these copies, therefore takes a
  still higher epoch, even if the former one wrote nothing in the meantime. The epoch increases at each change of the copies, and the primary that
  the common table designates is the one that increases it. No election: all the nodes that have the same view
  compute the same owners. The value of the epoch, however, is not a function of the view:
  SWIM does not order the views, and an epoch computed from the view alone could not grow at
  each change; it therefore spreads with the copies, like a Lamport clock.
  After a network cut, each side has taken its own epochs: an `ACTIVE` primary that learns
  through a copy (`HandOff`, merged `Copy`, `Pull` from a backup copy) of an epoch
  higher than the one in which it numbers its events takes a still higher one, without leaving
  `ACTIVE` (like a primary that stays). Otherwise a subscriber that followed the primary of the other side
  would forever take its events and its answers for those of an earlier primary (a
  near cache would no longer keep anything of the partition).
- **Write from a stale epoch.** A backup copy that knows a higher epoch than
  that of a `Backup` answers `STALE` without changing the data, even if the timestamp of the write
  is more recent. The stale primary synchronizes again (pulls the copies, takes a higher
  epoch). The backup copy also becomes `SYNCING` and requests the partition from the primary
  of its table before it counts again toward `SAFE`. The refused write may indeed have been
  confirmed to the client and exist only on the primary. If the copy is already synchronizing, it
  requests the partition again after the transfer in progress, whose snapshot may have preceded this
  write. The copies exchanged during the reconciliation are still merged by timestamp.
  A `Discard` (expiration, eviction) from a stale epoch is ignored.
- **Leaving.** A node that is no longer an owner but keeps data turns its copy to `LEAVING`
  and sends it (`HandOff`, in chunks, after asking the receiver for the Merkle leaves of its
  copy with a `Digest`: only the ranges that differ travel) to each owner in its current table, at each view change and
  every second, until each of them has acknowledged the copy as it is
  now (one version counter per copy); only then does it drop the copy. A receiver
  acknowledges only once the data are kept: as an owner, or as a
  `LEAVING` copy that it will hand over in turn. **No copy is therefore ever dropped before the
  owners of a view have it**, whatever the order in which the nodes learn of the views.
  This is what fixes the losses after the return from a 2|3 network cut (section 10). Empty copies
  are dropped without a transfer; if the node took the partition itself and knows
  no epoch more recent than its own, it first sends the primary an empty `HandOff` that carries
  this epoch: it is the only one to know it when it served alone, on one side of a network cut,
  a partition of which it held nothing.
- **Restart with the same identity.** The node starts empty again, except for its file blocks on disk
  (section 11): all its copies become `SYNCING` and pull those of the other owners; the
  other nodes do not change view and nothing else moves. A restart is therefore safe only once the copies of the previous node
  are `ACTIVE` again (`info()` at `SAFE`).
- `info()` / `clusterInfo()`: each `PartitionInfo` gives the epoch and the state of the known copies
  (`copies`, former `LEAVING` holders included); the redundancy counts only the
  `ACTIVE` copies; `migrations` lists the `SYNCING` copies.

### Rolling upgrade
The open HTTP probe `/health/safe/{seconds}` requires a complete `clusterInfo()` report at SAFE. Simultaneous requests share the collection in flight. The StatefulSet starts in parallel with DNS for the pods that are not ready, and waits until the replaced pod is available before it continues. The preStop hook checks the copies again before SIGTERM, within the limit of the grace period. A timeout returns 503 and cannot cancel a shutdown already requested.

### Observing a key

The [Flux](guides/observatory-flux.md) (Flows) tab separates two measurements. `LinkProbe`
reads the counters of a TCP connection. `KeyProbe` queries the primary and the backups
designated by the local table (messages 28 and 29). It sends the name of the map and the serialized
key, never the value. Each recipient checks its generation and its role
in the placement before it renews the follow-up. `KeyMeter` counts the operations handled
by `MapService` and the replication messages accepted. When nothing is followed, it goes through
an empty array, without a lock or an allocation. The browser computes the differences between two
samples of the same member, the same generation and the same series.

### Writes of the TCP transport
Each connection has two platform threads, a reader and a writer. The requests are processed on virtual threads. On Windows, reads and writes stay on the platform threads, because a simultaneous read and write on virtual threads can lose a wakeup of the JDK poller and block the connection.

On Linux without TLS, an additional virtual thread writes isolated frames to reduce the latency of round trips. As soon as several frames wait together, the platform thread takes over. It keeps control for up to 16 consecutive batches of a single frame, to avoid repeated switches during a burst. This threshold is internal. The transfer takes place between two batches, under the lock of the queue. Only one thread at a time accesses the stream. Once closing has been requested, the last active writer alone drains the queue.

Callers put their frames in the queue of `FrameWriter`. The active writer drains it into a 64 KiB buffer and calls `flush` as soon as no frame is waiting. Frames that arrive during a write therefore share the next send. The queue accepts at most 1 MiB, or a single larger frame. Beyond that, the caller waits for space to be freed. A request to a peer that is already connected creates only one timer.

A write that makes no progress for `Settings.writeTimeout` (the `callTimeout` of the node) closes the connection: its requests in progress fail, the waiting callers are released, and the next call opens another connection. The timeout runs from the last 128 KiB chunk accepted by the socket, not from the start of the frame: a large message on a slow but live link is not cut off. The TCP socket closes before the TLS socket, whose closing would wait for the blocked write. At shutdown, `close()` lets the frames already queued leave, for one second at most.

### Departure of a member and TCP links
Closing a link loses what is traveling on it: a request not read yet, or a response not received yet. The caller cannot tell the two apart and throws `UnknownOutcomeException`. The side that sends the requests is therefore the one that closes, after its last response. `Node.shutdown` follows this order:

1. The member hands over its partitions. An operation that was waiting on it for the end of a synchronization answers "not primary" at once (`PartitionService.awaitReady`).
2. It closes its listening port (`TcpTransport.stopAccepting`), then announces `LEFT`.
3. Each peer that learns of `LEFT` lets go of its link (`DepartureLinks`, `release`): the link takes no more requests and closes once all its responses are received. A late request tries a new connection, which is refused: `ConnectException`, so it was certainly not sent.
4. The member refuses new requests (`NODE_STOPPED`) and waits (`drain`) until the requests it serves have been answered, its own have their response and the peers have closed. Then it closes everything.

The wait lasts at most `callTimeout`: beyond that, all the callers have given up. Nothing changes on the network. A peer of an earlier version does not let go of its link: the member still serves it for 500 ms (`GRACE`), long enough for the requests sent before the announcement to arrive. `Node.crash` does none of this. Neither does a transport provided by the application (`transportFactory`): it closes directly. Tests: `ShutdownAnswerTest`, `TcpTransportTest`, `MapRetrySimulationTest`.

### Cluster protocol
`ClusterProtocol.NUMBER` numbers what the members say to each other: the messages with their fields and codes, the CP commands, and their meaning. The TCP hello carries it in its first byte after `LGIO`. **Both sides must have the same number.** Otherwise the connection closes before any message, and each side logs a warning.

| Situation | Effect |
| --- | --- |
| A member starts and one of its addresses speaks another number | It stops, without taking a partition or a CP role. The error names the two versions and the upgrade page. Only exception: a member of its own version has already answered it, and it joins that one |
| A member with another number calls a running member | Refused. It appears in no member list |
| Two groups of different versions find each other again after a network cut | Each stays on its side, with its data |

- **When to increase it.** By one, once per published version, as soon as a message, a field, a code or a CP command changes or is added, even at the end of a message. Two versions that keep the same number can share a cluster and replace each other one member at a time.
- **Version 0.9.0.** There, this byte named the format of the frames: it sends 1 and accepts 1 or 2. It therefore refuses 3 and above by itself, and the current version refuses 1. A 0.9.0 member that is refused does not stop: it forms a cluster alone, `AT_RISK` as soon as a backup copy is requested. Nothing that 0.9.0 receives can prevent it.
- **Transport provided by the application.** It must refuse the other version itself, since only the TCP transport carries `ClusterProtocol`.
- **Extra bytes.** `Messenger` refuses a message that it has not read to the end: an unknown field is never ignored nor taken for another. `Wire.appended` reads an absent field, the reverse does not exist.

Tests: `OtherVersionTest` (real sockets, bytes of 0.9.0), `OtherVersionSimulationTest`, `ProtocolTest`, and real processes in `scripts/qualification/upgrade`.

### Versions of the TCP transport
Bit 2 of the flags of the hello announces support for version 2 frames. The response chooses the common format for the whole connection, without another attempt. After the length, the identifier and the type of the frame, each request and response in format 2 carries a version byte that is checked before the content. Format 1 stays strictly identical, with a version implicit per connection.

### Formats and versions
Use a single version of Legio per cluster: the [cluster protocol](#cluster-protocol) refuses the others.
It says nothing about the volumes on disk.
For persistent maps, a format change
goes through a [cluster backup](guides/persistence.md) and a restore to an empty target. Keep the original volumes
in case you need to roll back.

`MessageFormatsTest` checks that each message reads back to its last byte, and that the type codes are unique.

### Topology
A member declares where it runs (`LegioConfig.topology()`: zone, rack, host; `LEGIO_ZONE`,
`LEGIO_RACK`, `LEGIO_HOST`). `SwimMembership` publishes it as soon as it is constructed, in the reserved attribute
`legio.topology` (the three names separated by U+001F, which `Topology` forbids), so in the first
record that the others receive: the topology arrives with the member, before the view change
that it causes. `PartitionService` keeps the topology of each member (`memberChanged`), including that of the
reserved members, and rebuilds the table if that of a placed member changes (on return to `ACTIVE`
if the cluster is frozen).

`PartitionTable.of` remains a function of the member list, the reservations and the
topologies: each member computes the same table, without any exchange.

- The **primary** is always the first of the rendezvous hashing ranking, as without a topology.
- Each following **backup copy** is the highest ranked of the remaining members that share the
  least with the copies already chosen, compared by host, then rack, then zone (three lexicographic
  counters). The levels are nested: same rack only in the same zone, same host
  only in the same rack; an undeclared host is specific to the member, an undeclared zone or rack
  is shared with nobody. This greedy choice reaches the maximum number of distinct zones, racks and
  hosts possible for each partition.
- A uniform topology (one zone, distinct hosts) leaves all the counters equal: the table is
  the one of the ranking alone. Without a topology, the code is the one from before (`PartitionTableTest`
  compares it with an independent rewrite of the old computation).
- **All or nobody**: if a data member declares no topology, the topology is ignored and
  `PlacementInfo.undeclared()` names that member.
- **Degraded**: a partition with two copies that share a host, or a rack or a zone when the
  members have several, is counted in `PlacementInfo.degradedPartitions()` (fewer zones
  or hosts than copies). `PartitionService` logs a warning when the placement becomes
  degraded or ignores the topology, and an information message when it becomes complete again.

The arrival of a seventh member in three zones of two hosts moves 70 copies on average with the
topology, against 78 without (271 partitions, one backup copy, 200 draws of identifiers); the loss
of a zone takes away no partition, against 17.6 on average without a topology. `affinity` changes only
the key → partition step, and the topology only the partition → members step: the two
combine, and `LegioMap.ownerOf` remains the primary of the table.

### Partition reservation
With `baselineDelay`, each observer keeps the absent UUIDs in the ranking, then removes them from the available copies after the selection. The first remaining copy serves. Without an available copy, the partition waits for the return or for the end of the delay. The SYNCING transitions and the epochs remain those of a change of owners. The SWIM return cancels the local reservation, even if the port changes. The delay starts at the disappearance from the local view. A new member or a restarted observer does not know the earlier reservations. Plan at least one backup and restart only one member at a time.

### Cluster state
`setClusterState` increments a logical counter. Each member republishes the maximum (counter, priority PASSIVE > FROZEN > ACTIVE) in a reserved SWIM attribute. The maximum is commutative and idempotent, without a shared clock or a leader. A departure after the decision has spread preserves it. After a complete shutdown, the start is ACTIVE. A network cut allows concurrent decisions. Check `clusterState()` on each member before you intervene.
A reservation that expires during the freeze is taken into account at the resume, without an intermediate reassignment. FROZEN keeps the installed table and suspends the placement transfers: no member takes a new copy. A voluntary departure still sends its copies to the replicas of the installed table; a partition without another replica leaves with the member. The LEAVING copies resume their transfer on return to ACTIVE. New members wait for ACTIVE to install their table. An absent primary remains unavailable. PASSIVE adds the refusal of application mutations on the caller side and the owner side. Replication, expirations and repairs remain internal.

## 6. Path of a write

```
application ──put(k,v)──► local node
                              │ partition = hash(k); primary = replicas(p).primary
                              ▼
                          primary (or itself)
                              │ 1. MapOperation.apply(current entry, HLC clock)
                              │ 2. stores locally
                              │ 3. sends the new version to the N-1 copies
                              │ 4. waits for W-1 acknowledgments according to Consistency (ONE: none)
                              ▼
                          response to the application
```

- An unreachable copy does not block the write if `W` is reached; the primary keeps a **hint**
  (*hinted handoff*) and will deliver the write to the copy when it returns.
- Without an explicit level, the primary waits for the acknowledgment of each copy, but **at most
  `callTimeout / 2`**: it answers before the caller gives up. A copy that is frozen (GC pause) or
  not yet declared dead receives the write later, when it answers or through a hint. With an explicit
  level, the primary waits for the `W - 1` acknowledgments until `callTimeout`.
- **An operation is applied at most once.** The caller sends a request again only if it knows
  that the primary did not execute it: `NOT_PRIMARY` response (not primary, or no longer), or
  `Undelivered` (the transport could not open a connection, `ConnectException`, or the member
  was stopping). A primary that fell before the send is therefore replaced without an error. After a
  lost response (`callTimeout` elapsed, connection cut after the send), only the **repeatable**
  operations are sent again: the reads and `Set`, whose response nobody reads
  (`MapOperation.repeatable`). The others (`Put`, `PutIfAbsent`, `Replace`, `ReplaceIf`, `Remove`,
  `RemoveIf`, `Delete`, `Process`) throw `UnknownOutcomeException`: a second attempt would answer
  from the entry that the first one wrote (`putIfAbsent` that returns its own value, `merge` or an
  entry processor counted twice). The internal code that ignores the response writes with `Set`.
- **Reads** go to the primary (`ONE`) or to `R` copies (`QUORUM`, `ALL`). If copies
  diverge, the read returns the most recent one or the result of the configured resolver. The primary
  starts the correction of the divergent copies (*read repair*). If the resolver prefers an older
  value, the `ReadRepair` message (38) identifies the version observed on the copy concerned.
  Under the partition lock, that copy checks its role, the primary, the epoch, the HLC date,
  the author and the presence of a tombstone before it runs the resolver again. A write
  that came between the read and the repair therefore stays in place. A conditional repair that is
  lost waits for a new read or for the next anti-entropy exchange.
- **`AVAILABLE`** requires the acknowledgment of each copy of the current table (only one on a single node).
  If some are missing, the primary answers `Unavailable`: copies required and confirmed, write applied
  or not, reason given by a copy that refuses. A refusal reaches the caller at once. Otherwise the caller
  tries again until `operationTimeout` if nothing is applied or if the operation is a `Set`: a
  fallen node leaves the table, and the remaining copies are then enough.
- With an explicit level, a write keeps through redirections the HLC timestamp
  it had when it first left. Without a level, each attempt carries its own date (`MapRequest.sentAt`).
  So does each grouped write request (`BatchRequest.issuedAt`), with or without a level: the keys
  that it sends again were never executed, so a long batch is not already late when it leaves.
  A request received after `callTimeout` when a more recent version is present is set aside
  under the lock (`Superseded`). Before it serves the request, the primary sends a `Probe` to its backup
  copies, at its epoch, and merges the versions that they give: its own copy does not know
  the writes taken by a new primary while it was frozen. If no copy
  answers `ACCEPTED` (all `STALE`, absent or silent), it answers `NOT_PRIMARY` and writes
  nothing; a `STALE` response also starts its resynchronization. This is what prevents a member
  declared dead and then woken up from applying the requests left in its connections: dated from its
  current clock, they would win, in the merge by timestamp, over the writes confirmed
  in the meantime. On its own, the date of a value does not prove that a write
  took place.
- **Waking up after a stop** (`PauseFence`). The requests that a member receives itself (its API,
  an HTTP request) carry no arrival date: read when the member wakes up from a stop, they would be
  dated from the wakeup, like a `clear` or a load from the store, and would win over the
  writes confirmed in the meantime. A timer reads the monotonic clock every quarter of
  `callTimeout`, and at least every 250 ms. If its previous reading is `callTimeout` old or more, or if an
  operation notices such a gap before the timer runs again, the member writes nothing until
  `callTimeout` later: `MapService.route` and `batch` refuse the writes and the reads of a
  map with a store (`LegioException`), `clear` is refused without another attempt, and as a primary the member
  answers `NOT_PRIMARY` to these operations and refuses a `Scan` for a `clear`. Simple reads
  continue. This mechanism also covers `backupCount` at 0. A member alone in its view is not
  concerned. The timer runs on a virtual thread, like the requests: compute tasks that
  occupy all the carrier threads delay it as much as the waiting requests, which the
  member applies afterwards; SWIM, delayed in the same way, declares it dead anyway. A platform thread
  would not see this delay. Cost on the normal path: at the entry point, three volatile reads and
  two comparisons, on the clock reading that the operation already makes; as the primary of a
  write, one clock reading when the member is not alone in its view.
  Tests: `PauseFenceTest`, `MapRetrySimulationTest`. Two senders have independent logical counters.
- **Write receipts.** A remote `set` without a level (and each key of a `putAll`) carries its
  sender (`Writer`: UUID and SWIM generation of the process) and the HLC date of its attempt;
  a resend also carries the date of the attempt left without a response (`resentSince`). The sender
  and this date name the write: an HLC clock never gives the same date twice in
  a process, and a new generation separates two processes with the same UUID. The primary looks up
  the name under the partition lock (`WriteReceipts`, one register per partition): if the write is already
  applied, the attempt answers with the flag of the first one and writes nothing, even after a
  replacement, a deletion or `clear`; otherwise the primary applies it and records the receipt
  (`WriteReceipt`), which it attaches to the copy sent to the backups (`Backup`). Each backup
  records it when it takes the copy. A partition copy given to another member (migration,
  handover, synchronization) carries the register along (`Handover` per partition); the receiver adds it to its
  own (if it is unreadable, it is set aside and the receiver no longer trusts any earlier absence, like
  a copy read back from disk). A backup promoted to primary therefore knows the writes that its predecessor
  copied to it, and the primary does not have to be that of the first attempt: a member restarted
  under the same UUID serves a first attempt without a condition.
- The register is bounded: 1,024 writes and 64 KiB of batch keys per partition (in addition to the
  keys of the most recent write, at most 1 MiB per write), each kept
  2 × `operationTimeout` + `callTimeout` at most, longer than a caller keeps resending. A
  forgotten write leaves a bound per sender (256 senders, then one common bound): an
  attempt from this sender dated before the bound and absent from the register is **unknown**. A
  copy read back from disk at startup knows nothing of the earlier writes (`knownSince`): a
  resend whose first attempt began before that is unknown, until the copy receives the register of another copy
  (the union of two registers knows everything since the older of the two moments). When it is unknown, the
  attempt writes nothing (`Superseded`) and the caller throws `UnknownOutcomeException`. A first
  attempt is never unknown for this reason: nothing can have run before it, and a
  late attempt does not outlive the restart of its recipient (its connection dies with
  it). Local sends record nothing, except a resend of a remote send.
- Limits: the receipts are not persisted; a backup brought up to date by a hint, by
  read repair or by anti-entropy receives the value without the receipt; if all the copies
  that had it disappear, the resend is applied again. A write lost with its copies is
  then written again, which is intended, but a write made in the meantime on the strength of the lost
  value can be replaced. `Delete`, `put`, `remove` and the other operations carry no
  receipt: they throw `UnknownOutcomeException` after a lost response. Only a batch of `Delete`,
  which the core uses for its cleanups (dataset results, cache, stream states), is still
  sent again without a receipt: a resend can then delete a value written in the meantime.
- The threshold is computed on `backupCount + 1`. A read probe counts only an active copy
  at a compatible epoch. The primary checks its table and its epoch again under the lock
  after the responses. At an identical version the deletion wins. Repairs are asynchronous.
- A hint records the recipient, the partition, the map and the key. Successive attempts
  are grouped, and the primary reads the current version again under the lock. Every second,
  it retries up to 4,096 hints. A primary keeps at most 65,536 hints: beyond that, the missed
  write is left to the periodic reconciliation (anti-entropy), with a warning, without
  losing anything (the primary holds it). Changes of owner go through migration.
  An evicted key or a purged tombstone can no longer be replayed.
- **Atomic operations** (`putIfAbsent`, `replace`, `compute`): always on the primary, which
  serializes them. They are atomic as long as the primary is unique, and never replayed by
  the caller (see above): `compute` and `merge`, which are loops of `get` and `replace`, throw
  `UnknownOutcomeException` instead of counting twice. During a network partition,
  each side has its primary: the reconciliation then keeps the last write. For a
  guarantee that stays strict even during a network partition, use CP mode (section 15).
- **Asynchronous operations.** `MapService.Route` and `Batch` cut an attempt in two: `send` sends, `receive`
  reads the response and decides whether to try again. The synchronous call chains them and waits (`waitFor`). The
  asynchronous call gives its thread back between the two (`advance`): the response starts a virtual thread, which completes the future. The
  retry rules therefore exist only once. `AsyncCalls` bounds the operations in progress of a member. On the
  Nuntius side, `AsyncRequests` keeps the same bound and sends only 64 requests at a time.

### Processing on the primary (entry processors)

`LegioMap.executeOnKey(k, processor)` sends the primary the operation `MapOperation.Process`, which
carries the processor **as bytes** (Java serialization, like a task of the `ClusterExecutor`) in the
same `MapRequest` as a `put`: one round trip. The data layer does not know Java: the
primary asks the runtime `Maps.Processors`, installed by the core (`JavaEntryProcessors`), to **prepare** the processor outside the lock (deserialization, and
classes of the application for a processor deployed by `Applications.processor`), then executes it
**under the partition lock**, in place of `apply`, on the live value (an expired entry
is seen as absent). What it writes becomes a version dated by the primary, stored and then copied to the
backups by `Backup` with the epoch of the primary, like any write: the copies receive the
value, never the code. The consistency level applies as is (probe of the copies before,
acknowledgments after). An exception in the processor writes nothing: it comes back serialized, with the flag false.
The processor chooses the time to live of what it writes: `Entry.setValue(value, ttl)` carries it
in `Maps.Processed.ttl` up to the dated version, as `replace(key, oldValue, newValue, ttl)`
carries it in `ReplaceIf`; `setValue(value)` keeps that of the map.

`executeOnKeys` and `executeOnEntries` go through `BatchRequest` (65) / `BatchResponse` (69): the
keys are grouped by partition (`Slice`), the partitions by primary, one request per member.
The member prepares the processor once, then executes each key like a single-key operation.
For the whole map, it reads under the lock the live keys of each partition that it serves, and skips a
key that disappeared before its turn. A partition that it does not serve, or the rest of a partition lost on
the way, comes back in `retry`; the caller sends it again to the current primary. The member also stops
after a quarter of `callTimeout` (`BATCH_SHARE`): the rest of the current partition (explicit keys,
`liveOnly` kept) and the following slices come back in `retry`, and the caller sends them again
at once. Without a level, the backups of the keys leave without waiting for each one, and the member waits for
them together before it answers, at most `callTimeout / 2` as for a single write. The
response therefore leaves before the caller gives up, whatever the size of the batch; the caller
gives up after `operationTimeout` without progress. A member that received its slices and does not answer
may have executed them: the caller sends them again only for an idempotent operation
(`MapOperation.idempotent`: reads, `Set`, `Delete`) without a level, otherwise it throws
`UnknownOutcomeException`. A slice that did not leave (`Undelivered`) is sent again. A processor runs under a
lock: it must neither wait nor call the cluster. An encrypted map refuses it before anything is sent
(`EncryptedMaps`), as it refuses compute.

**Entries that match a predicate.** `removeAll(predicate)` and `executeOnEntries(processor, predicate)`
have their own messages, `MatchRequest` (120) / `MatchResponse` (121), and their own class,
`MatchingEntries`: one request per member, with the last key processed for each partition
(`PageStart`). The predicate travels serialized; the core installs `JavaSelections`, which decodes it once per
request under the class filter of the node. The primary takes under the lock the 10,000 smallest keys
after the cursor, among the candidates of the index (`QueryStore.plan`) or among all of them, reads their values in
chunks of 1 MiB, tests the predicate **outside the lock**, then executes those that match like a
single-key `liveOnly` operation. The predicate is **tested again under the lock**, after the reconciliation
of the copies for `QUORUM` and `ALL`: this test is the one that decides. The order of the bytes of the keys does not depend on
the member: after a migration, the new primary continues after the last key processed by the former one, so
an entry is neither processed twice nor forgotten. The member answers after a quarter of `callTimeout` or 1 MiB of
results, without ever sending back the remaining keys. Unlike a batch, a request without a response is not
sent again, even for a deletion, whose count would be wrong; as soon as an entry may have changed, any stop
becomes an `UnknownOutcomeException`.

### Paged traversal and batch writes

**Pages.** `Maps.page(map, cursor, limit)` reads a map in a fixed order: partition, then bytes
of the stored key (`Arrays.compareUnsigned`). The cursor (`Maps.Cursor`) is a partition and the
last key read, or none for the start of the partition. The caller requests a **window** of
partitions from the cursor: one `PageRequest` (85) per primary, with the start of each of
its partitions in the window and the limit. The primary takes the next keys in the order kept by
`KeyOrders` (see below), reads their values and sends them back in a `PartitionPage`, marked complete
if no others are left; it stops at the limit or at 4 MiB of keys and values (`PageResponse`, 86). A partition that it does not serve (or that
lacks keys of the map, see [Persistent maps](#persistent-maps)) comes back as not
served. The caller keeps the partitions read **at the head, in order**, up to the first one not
read or partly read, cuts at the limit and derives the next cursor from it; it requests the
missing partition again from the current primary. The first window is sized from the density
of the map in the copies held by the calling member (one partition if it holds none), the
following ones from the entries seen: the members read about the limit in total, not the limit
each. Since the keys are unique and the order is fixed, an entry present during the whole traversal
is read once, even if its partition changes primary between two pages. A read can be
repeated without risk: if a member does not answer, its partitions are simply requested again.
`LegioMap` derives `page`/`describePage` from it (version, map name, partition and key in Base64 URL).
An old cursor, or that of another map, is refused. You must start again from the first page.
The map also provides its views `entrySet`, `keySet`, `values`, whose iterator reads growing pages (100, then ×4
up to 10,000). `entries(map)`, which returns the whole map, goes through the queries (`QueryRequest`); `Scan`
handles `size` and clears persistent and reserved maps.

**Clearing a non-persistent application map.** Each primary uses the existing `Destroy` request
and replicates one removal marker per partition in `Floors.MAP`, even if the partition is empty.
The call waits for the current copies to confirm the marker. It retains the map's counters.
A delayed backup, hand-off, pull or repair cannot restore an entry at or below this timestamp
while the marker remains. The next write uses a later timestamp. The store scans versions
in pages of 1,000, without loading the values. A copy with no newer writes drops the map in
one operation. A copy with newer writes removes only the older keys.

**Key order.** A store does not sort its keys: finding the next ones would require a pass over the whole
map for each page. The first read of a map in a partition therefore sorts its live keys
(`KeyOrders`, one tree per map and partition read), in chunks of 1,000 entries between which it releases
the partition lock; the following pages read only their keys. `TrackedStore`, through which every
change of the partition goes, keeps this order up to date as long as it exists: it stays exact whoever the
reader is, and a cursor still designates only a key. At the end of the pass, its number of keys is compared with
`liveCount`: a store that moved entries between two chunks (off-heap index that grows) is
read through again. The order is freed when a reader reaches the end of the partition, after 10 s without a
read, or when the map is cleared or the copy dropped. It costs about 40 bytes of heap per key, plus
the key for an off-heap map, and one insertion in the tree per write; a map that nobody traverses
pays only one test per write. A permanent sorted index would cost all maps these 40 bytes and this insertion.
`removeAll(predicate)` and `executeOnEntries` without an index, and the loading of a followed map, advance in the same order.

**`putAll`.** `Maps.setAll` groups the entries by partition, then by primary, in sends of at most
`Messenger.PIECE_BYTES` (1 MiB) of keys and values: the `BatchRequest` of a `Set`, each `Slice` of which carries the value of
each of its keys (`values`, refused for another operation). The member executes each key
like a single `set`, but in groups from one partition (`MapService.BatchRun.group`, `GROUP_KEYS` = 1,024 keys
at most): the partition lock is taken once, the journal is forced once (`inBatch`), then the group leaves for
each copy in one `Backups` message, which the copy applies and forces in the same way. The copies of all the groups are
waited for together at the end, with or without a level. A key of the group is confirmed only if the whole group is on
disk on the requested number of copies. If the `fsync` of the group fails, no key is confirmed, but their values and
receipts stay in memory: the outcome is uncertain. A listener can receive the event before the `fsync`.
A map in front of a database and a request read `callTimeout` late are still processed key by key, because they call the
database or the copies during the write. If a response is lost without an explicit level, only the keys of
the request concerned are sent again, with the date of that request (`resentSince`) and the sender
(`Writer`). The receipt of a batch key includes its serialized bytes: the primary may have executed only
part of the request. The keys of one write form one entry of the register, never
forgotten in favor of itself. The other chunks of the batch and the keys sent again without execution
keep their own history. If a key is uncertain, or, with
an explicit level, as soon as a response is lost, the batch throws `UnknownOutcomeException`.
`legio-crypto` seals each value and protects the keys according to the configuration.
`legio-nearcache` invalidates the stored keys before and after the batch, even if its response is lost.

### Queries

The methods `LegioMap.values/keySet/entrySet(predicate)`, `project` and `aggregate`
delegate to the only `MapQueries` provider, that of [`legio-query`](../legio-query/README.md).
`QueryClient` builds a `QuerySpec` and assembles the responses, including the partial
accumulations. The core serializes the request and transports it with
`Maps.query`. On the primary, `TaskCodec` decodes it with the filter of the member.
The module prepares one plan per message and evaluates it outside the lock on the entries
validated by the core. The same transport is used to read the raw entries without
loading the provider. Indexes configured at startup require the module.

- **Caller** (`internal.data.MapQueries`). It sorts the 271 partitions by primary from its table and
  sends one `QueryRequest` (80) per member; a `QueryResponse` (81) returns the elements of each
  partition read and, in `retry`, the partitions that the member does not serve. The caller keeps the first
  response for each partition and sends the others (and those of a silent member) again to the current
  primary, until `operationTimeout`: **each partition is counted exactly once**. It
  waits 50 ms between two rounds only when there is no progress.
- **Member.** For each requested partition of which it is the primary, it waits for the end of a
  synchronization (`awaitReady`), then, **under the partition lock** and only if it serves it
  (`ACTIVE` primary), copies the references of the live entries that have not expired: those that the index
  designates, or all of them. This is the instant at which the partition is read, at the current epoch of its primary:
  a migration or a failure that follows no longer changes what the query saw, and a partition taken by
  another primary before this moment comes back in `retry`. The code of the user then runs
  **outside the lock**. A response stops at 8 MB of elements or at half of `callTimeout`; the
  remaining partitions go into `retry` and the caller requests them again at once. An exception in the
  code (or a missing class) stops the query: it comes back serialized and the caller rethrows it.
- **Results.** Keys, values and entries go back with their stored bytes, without being
  serialized again; a projection, through the serializer; an aggregation, as one partial result per
  partition, which the caller combines in the order of the partitions.
- **Indexes** (`io.fginc.legio.query.IndexedStore`). If the provider is present, `Node` places this decorator in front of the `PartitionStore`.
  All the changes of the storage go through it (writes, backups, migrations,
  repairs, expiration, eviction, `clear`), and it keeps the built indexes up to date. An index
  covers one map in one partition: for each attribute, the keys by value (`HashMap`, or
  `TreeMap` in the total order of `Attributes.ORDER`), and for each key its attribute values
  (to remove it). Every second (`maintainIndexes`), a member builds the missing indexes of the
  partitions that it serves (at most 50,000 entries per pass; otherwise at the first query) and
  forgets those of the partitions of which it is no longer the primary. An entry whose attributes cannot
  be read (missing class) is a candidate for every search: the query tests it and reports the error.
  The primary reads the attributes of a value written as is (`put`, `set`, `putIfAbsent`,
  `replace`) **before** it takes the partition lock (`IndexedStore.prepareWrite`): under the lock,
  the write only files them, without deserializing the value. What was read is found again through
  the identity of the byte array written, the key and the list of attributes; if one of them differs (index
  changed in the meantime, same bytes under another key), the read is done again under the lock. A value
  computed under the lock (entry processor, `merge`), a backup, a migration or a repair are
  read under the lock as before; a copy that is not the primary has no built index anyway.
  The whole predicate is always evaluated again on the candidates; the index only reduces the
  number of entries tested, it never changes a result.
- **Plan** (`JavaQueries.plan`). Only the conditions of `Predicates` are readable: `equal` and
  `in` on a hash or sorted index, a range on a sorted index, `and` (intersection of the indexes of
  its conditions, starting from the smallest set), `or` (union, if each branch has an index).
  A lambda, `not` and everything else: full traversal. The values are compared in a canonical form
  (`Attributes`: integers as `Long`, decimals as `Double` or exact `BigDecimal`): an index and a
  traversal give the same answer. A condition compares the attribute with its constant exactly, except
  a `Double` against a `BigDecimal` constant that no double represents: the constant is rounded to the nearest
  double (`Attributes.match`). The plan then looks in the index for the constant and for this double
  (`equal`, `in`), or widens the bound to the wider of the two (range); the predicate sorts out the
  candidates.

### Periodic reconciliation of partitions

The entries of a partition are spread over 64 ranges by the hash of the map name and the key. Each copy keeps one
digest per range (`RangeDigests`): the 64-bit sum of a hash of each entry (map, key, timestamp, author, expiration,
deletion). A write takes away the hash of the entry that it replaces and adds that of the new one: it reads only this
version (`PartitionStore.version`, without the value). Comparing two copies therefore reads nothing, whatever
the number of writes since the previous round. Cost: 512 bytes per partition, nothing per entry.

**A wrong digest would hide a difference for ever.** Three safeguards:

- every change of a partition goes through `TrackedStore`, and the digest changes there in one place only
  (`changed`, or `forget` when many entries change at once: the digest is then forgotten, and computed again in the
  next round). At the end of each scenario, the simulations compare the digest kept with one computed again entry
  by entry;
- at each round, the number of entries counted in the digest must be that of the store;
- one partition in ten is read in full at each round, on both sides (`Compare.verify`): the digests kept are replaced
  by those of this read (a difference gives a `WARNING`), and the copies are compared by the leaves of a Merkle tree that
  also covers the values. A leaf is the SHA-256 of the entries of the range sorted by name and key bytes: map, key,
  timestamp, author, expiration, deletion, and SHA-256 of the value, or the digest that the storage keeps of it (a file
  block is never read again). A value damaged under the same version is therefore found within ten rounds.

The read of a whole partition (`PartitionScan`) never holds the lock for more than 1,000 versions or 1 MiB of values,
and hashes outside the lock. Between two slices, `TrackedStore` tells it which keys change; it reads them again at the
end, under a single lock for the last ones, and so ends on the state of the partition at one instant. A store that moves its
entries between two slices (an off-heap index that grows) can make it miss some: the number of entries tells, and the
read starts again. After three passes, or if the writes are faster than the read, a last one is made in one go. A store that does
not count its entries (`removedCount` at -1) is always read in one go.

The primary sends its 64 digests to each backup. A backup that knows a higher epoch
answers with a `Claim` of this epoch: another primary served it, and may have left
entries on it. The primary then synchronizes again. If there is a difference, the backup sends back
its own. The versions of the divergent ranges are then looked up, in slices too, then read again, bytes included, at
the time of the exchange. For each divergent range, the two members merge
their entries under the lock and check the role and the epoch. The most recent version
wins. At an identical version, the deletion wins, and the bytes of the primary decide between
two live values. A concurrent change or an unavailable link can
require an additional round. A range travels in chunks of 1 MiB: the primary sends
its own (`Exchange`, acknowledged one by one), then reads those of the backup page by page, each page
continuing after the last entry received (map then key, in the order of the range); a range
larger than a message can therefore be repaired too.

The heap store does not keep the SHA-256 of each value: only the read of one partition in ten per round needs it.
Keeping it would cost 32 more bytes per entry (320 MB for 10 million entries) and one more SHA-256 at each write, on
each copy. File blocks, for their part, keep their digest in their reference (`BlockPartitionStore`).

### Map events (listeners)

`internal.data.MapEvents` holds both ends. Messages 89–94 and 99 (`EventMessages`): `Subscribe`,
`Unsubscribe`, `Events` (a batch), `EventsAck`, `SubscribeRefused`, `Renew` and its answer `Unknown`.

- **Numbering.** Each change made by a primary (write, deletion, expiration,
  eviction) receives, under the partition lock, a place `EventMark(epoch, number)` in the stream
  of the map for this partition (`PartitionService.nextEvent`), whether there are subscribers or not. The
  number starts again from 1 at each epoch taken by a primary; the primary also records the last known
  place of the previous epochs (`EventPosition.prior`), taken from its copy and from the copies pulled.
  The place leaves with the value to the copies (`Backup`, `Discard`) and with the copies
  (`Copy`, `HandOff`): a new primary knows how far its predecessor had gone. An entry that expires earlier
  (`setTtl`) also takes a place, to warn the near caches (`Item.SOONER`), but this place does not leave for the
  copies: if the primary falls before it sends it, no event is counted as lost.
- **Sending.** One queue per subscription on each primary, drained in batches of 256 items or of
  1 MiB (whichever comes first; a larger item goes alone), one batch in flight,
  sent again until the acknowledgment (at least once, in order). Beyond 10,000 items, the oldest
  is dropped; the queue remembers, per partition, a `MARK` at the highest place removed (and a removed
  `RESET`), sent at the head of the next batch: the remaining items of the partition are all
  more recent, and the subscriber reports the gap even if the partition no longer changes.
- **Back pressure.** A subscriber whose listener has 10,000 calls waiting answers `Failure` instead
  of `EventsAck` without reading anything: the primary keeps the batch, sends it again after 200 ms and, once its queue
  is full, removes and reports as above. A local listener that is as far behind counts per
  partition the events not kept and receives `lost` once its queue is drained.
- **Receiving.** Per partition, the subscriber keeps the last place seen. Same epoch: a duplicate is
  set aside, a gap is reported (`onLost`). New epoch: if the subscriber has seen `prior`, nothing was missed;
  otherwise it holds the events (sorted by place) for `callTimeout` to let the
  last ones of the previous epoch arrive, then reports the gap. An event from an epoch already passed,
  beyond what was seen, is reported as lost (delivering it would break the order of its key).
- **Registration.** The subscription goes to each data member. Every second, the subscriber names all of its
  subscriptions to each of them in one message (`Renew`, at most 10,000 per message) and sends again only those
  that the member does not know (member that arrived, restarted, or believed the subscriber gone). The member opens it partition by
  partition under the lock and queues a mark (`Item.MARK`) with the place of the stream. A member that
  gives a copy attaches its subscriptions to it (`partition.Handover`, items opaque to the partition
  layer): a member that arrives has them before it serves. A member that leaves gracefully sends its
  last events after the announcement of its departure, before it closes (`MapEvents.drain`).
- **Cost per write.** The primary files the subscriptions to a single key by key (`Outbounds`): a write costs
  nothing for those of the other keys. It costs one place in a queue per subscription to the whole map, and one test per predicate.
- **Filters.** `Subscribe.filter` (`Maps.EventFilter`) carries a stored key or a serialized predicate. The primary
  chooses under the partition lock, before the queue: `Outbound.transition` compares the old and the new value with the
  predicate and gives `ADDED`, `UPDATED`, `REMOVED` or nothing. The places of the general stream would have gaps for a
  filtered subscriber: it therefore has **its own stream** per partition (`EventStamp.Place`). Its place leaves for the copies with
  each write (`Backup`, `Discard`) beside the general place, and with the partition copies, so a new primary
  counts the selected events that are missing, not the others. `Item.START` opens this stream, `Item.GAP` opens it when a
  gap of unknown size is possible (subscriber forgotten, then back). A predicate that fails consumes a place without an event
  (`MARK`): the subscriber reports a loss. `SubscribeRefused` stops the registration of a predicate that is unreadable on a member.
  The subscriber of a key sets aside the other keys received from a member of the previous generation, which ignores the filter.
- **Followed maps** (`Maps.follow`, base of the views of `legio-query-cache`). A filtered subscription with `Subscribe.follows`:
  the primary sends what the entry is after each change. The state goes through the same stream as the changes, so nothing
  is missing between the two. The subscriber (`MapFollows`) asks the primary to state a partition (`FollowMessages.Load`, 122). The
  primary reads 100 keys or 256 KiB at a time and queues each chunk under the partition lock (`Item.STATED`, without a
  number), behind the changes already made, then `Item.LOADED` with the number of the request. A reset, a
  loss or a `STATED` removed from a full queue (sent as `RESET`) cause the partition to be requested again, at most every
  500 ms. Only one request at a time per primary, 1,000 entries or 4 MiB per response. Every second, the subscriber puts in
  doubt the partitions without a primary, without a read quorum, or whose primary is no longer the one that stated them. If the
  queried primary answers with a place earlier than that of the stream (all the copies lost, or a network partition), the stream
  starts again from this place and the partition is requested again.
- **Local listeners.** A local listener is called by its node when the node is the primary, without network or
  numbering. `EventSink.reset` tells it of a partition whose entries changed without an event: the node becomes
  its primary, merges another copy into it, or the map is cleared.
- **Resets.** What the subscriber knows of a partition can become wrong without a visible gap: it
  then calls `EventSink.reset(partition, epoch)`, which the listeners ignore and which the near
  cache uses. Cases: the start of the stream, the entry into a new epoch, an item from an epoch already
  passed (two primaries after a network cut), `Item.CLEARED` (numbered like an event: each
  primary publishes one per partition served during a `clear`) and `Item.RESET` (not numbered, read
  outside the order of the stream), which the primary sends when its copy changes outside the changes that it
  numbers: partition taken under a new epoch, copy merged by a handover
  (`HandOff`), a comparison of copies, a read repair or a write from the other
  side of a network cut (`Handover.rewritten`). `Subscribe.resets` (added field) announces that the subscriber
  reads these two items; to a subscriber of the previous generation, `CLEARED` leaves as a `MARK` (it
  sees it as a lost event) and `RESET` does not leave. `MapResponse.epoch` (added field) gives the epoch
  of the primary that served the operation, 0 from a previous member.
- **`RESET` also read as a mark.** After the reset, the subscriber treats a `RESET` like a
  `MARK` at its place: the one sent when an epoch is taken carries `prior`, the last place of the previous
  epochs copied with the writes. If the subscriber has not seen `prior`, it waits for `callTimeout`, then
  reports the gap: the last replicated write of a primary that fell before announcing it is
  reported as lost, even if the partition stays quiet.
- **What remains lost.** The event of a write that the primary neither sent nor replicated before
  a failure; after a network partition, the events of the former side; `clear()` publishes nothing;
  neither do the expiration noticed by a copy during a synchronization and the purge of the backup
  copies.

### External storage (MapLoader, MapStore)

`spi.MapLoader` / `spi.MapStore` are typed (keys and values of the application); the data
layer sees only bytes through `Maps.Store`, which the API installs (`JavaMapStores`, like
`JavaEntryProcessors`): keys decoded by `StoredKeys` (affinities included), values by the
serializer, raw bytes for an encrypted map (HMAC or serialized key, sealed value: the members
do not have the keys). Everything happens on the primary, in `MapService.execute`:

- **Read-through.** An operation that needs the value (all except `Set`) and finds
  no live value looks under the lock at what memory holds, calls `load` **outside
  the lock**, then, under the lock, keeps the value only if memory has not moved: same version
  of the key and same counter of the entries removed from the partition without a trace (`Ownership.removals`:
  eviction, purge, `clear`), otherwise it starts again (5 times at most). The loaded value becomes a version
  dated by the primary, copied to the backups like a repair, without an event. A batch
  (`BatchRequest`) loads the missing keys of a slice with a single `loadAll`.
- **Write-through.** `MapService.execute` computes the result and checks the size of the entry
  before it calls `store` or `delete`. The partition lock imposes the order of the operations per key.
  It stays held during the external call and blocks the other operations of the partition.
  If the external call fails, the primary answers `Refused` without applying the mutation in memory.
  If the call succeeds and `MapService.keep` then refuses the entry for lack of space, the primary
  also answers `Refused`. The database keeps the change, because no common transaction links
  the external storage and the memory. A read-through can therefore load the value of a
  refused insertion.
- **Write-behind.** The queue is the map `__legio.mapstore/<map>` (`WriteBehind`), with the same
  key bytes, and therefore in the same partition: per key, `type | first queued | value`.
  The primary writes it under the same lock as the value, just before it, and sends the two `Backup` messages
  in parallel before it answers (`WriteBehind.keep`): what the map keeps is always queued, even if the member
  stops between the two. If the map refuses the value, the queue takes back its previous entry; if the disk
  prevents this rollback, the caller receives an `UnknownOutcomeException`. The queue thus benefits from everything that protects the data (copies, hints,
  `Pull`/`HandOff` migrations, anti-entropy). Every 100 ms, each member takes the keys that are
  due in the partitions that it serves, the oldest first, calls `storeAll` / `deleteAll` in
  batches outside the lock (a single pass at a time), then removes from the queue, with a replicated
  tombstone, each key whose entry has not changed. A batch that fails stays and the map waits
  (delay doubled, one minute at most). Guarantees: at least once, order per key, last value
  final; a queue that is lost is lost with the data itself.
- **Order of the due dates.** Per partition served and per map, `WriteBehind` keeps under the partition
  lock the live entries of the queue sorted by first time queued. It builds this order by
  reading the queue once, at the first pass after the partition is taken (new epoch),
  then keeps it up to date each time a key is queued or removed; a copy changed from outside
  (`Handover.rewritten`: merged handover, anti-entropy) causes it to be read again. A pass stops,
  per map, at the first key that is not due: its cost follows the keys due, not the size of the queues or
  their tombstones.
- **Former primary.** A batch in progress when the member loses the partition can complete after the
  more recent value stored by the new primary. At the removal, the member sees that it no longer serves
  the partition and sends `Requeue` (78: map, partition, keys) to the current primary, retried at
  each pass until `Ack`. The latter, under the lock, queues again the current value of each key
  (a deletion for a tombstone; nothing for a key that disappeared without a trace) with a new
  version, copied to the backups: the storage receives it again, and a batch in flight on that primary does
  not remove the key.
- **Clean shutdown.** `Node.shutdown` drains the queues once before it leaves: if a periodic
  pass is in progress, it waits for its end (at most `operationTimeout`), then makes its own complete
  pass.
  A partition of which it is the primary but whose copy is still synchronizing (another member has just
  left) is stored as soon as it serves it, within the same time limit: if it is the last member, nobody
  else has its queue. After this time limit, a warning gives the number of writes not stored.
  A member that does not see the minimum size protecting the writes of the map (split-brain
  protection, section 8) leaves its queue intact, shutdown included: it does not read the
  storage either to load a key that it would refuse.
- **Refusal in a batch.** A refused key comes back `UNAVAILABLE` with the text of the refusal in the value
  field, empty until now: a recent caller displays it, an old one ignores it. No format changes.
- Expiration, eviction and `clear` do not touch the storage.
- Values loaded and read from the queue go through the `PartitionStore.put` of the node, and therefore through
  `IndexedStore`: the indexes see them like any write. The queues (`__legio.*`) have no index.

### Near cache

The first access to the settings of `NearCacheConfig.DEFAULT` or a call to
`NearCacheConfig.builder()` calls `spi.NearCacheProvider.defaults()`. The node creates a cache only
for the maps that declare one. The `legio-nearcache` provider manages the entries, the reservations,
the due dates, the invalidations and the counters. The core associates the configuration of
each map with its cache and translates the partition events into calls to the provider.
It checks the consistency and the quorum before any access to the cache, because only the member
knows the view of the cluster and the level requested by each call. The modules
receive neither `Maps` nor `MapOperation`.

`Node` places `NearCachedMaps` between `EncryptedMaps` and the data. The cache receives
the stored bytes. On an encrypted map, the values stay sealed. The keys are
HMACs if `encryptKeys` is active and the original serialized keys otherwise.
A map without `NearCacheConfig` and the maps reserved for files go directly
to the data layer.

- **Read.** `Get` and `ContainsKey` at the default level or `ONE` consult the cache
  (`NearCache`). The entries are arranged by partition, each partition under its own lock in a
  `LinkedHashMap` in access order: reads of different partitions do not wait for each other, and the
  reset of a partition costs only its entries. `maxSize` counts the whole map; beyond it, the
  policy chooses in the partition that has just received the entry (the eviction order is therefore
  kept per partition) or, if the entry is alone there, in the next one that has some. A miss reserves the key
  (empty slot), sends a `Get`, then keeps the response if the reservation is still there and
  if the epoch of the response (`Result.epoch`) is not older than that of the stream followed for
  the partition. `QUORUM` and `ALL`, queries and traversals pass through as they are.
  `Maps.readPrimary`, the read that decides a conditional write (comparison in an encrypted
  map, writes of `LegioMap` checked by type), never goes through the cache: a miss
  or a stale value would lead to the wrong conclusion that a key is absent or has changed.
- **Invalidation.** At the first read, a subscription to the whole map without values
  (`Maps.subscribe`), registered with each data member; until it is,
  nothing is kept (new attempt after 10 s). An event removes its key and the reservation,
  if any. `lost` and `reset` remove the whole partition and record the epoch.
  For a local write, the adapter reports the keys touched to `Cache.writing`,
  or calls `writingAll` for `executeOnEntries`, `clear` and the operations on a predicate. The provider invalidates
  the entries when `Write` opens, then when it closes. A concurrent read
  may indeed have filled the cache before the response of the primary. The member always closes
  `Write`, even after an exception, and remains solely responsible for the send.
- **Split-brain protection.** For a map whose `quorumOn` protects reads, each read
  first asks `Maps.hasQuorum`: without a quorum, the cache of the map is emptied and the read goes to
  the data layer, which refuses it (`QuorumException`). Nothing is therefore served or kept as long as
  the JVM does not see `minClusterSize` data members.
- **Guarantee.** A value that is served was once that of the map; it is removed on the arrival of its
  invalidation or of the reset of its partition, and at the latest after the `timeToLive` of the near
  cache, the only safety net for the losses that no stream shows (primary that fell with a write neither
  replicated nor announced, `clear` of a copy still synchronizing, member of the previous
  version).
- **Tests.** `EncryptedMapsTest.nearCacheReceivesOnlyStoredKeysAndSealedValues` compares
  the read and invalidation keys and the value received by the cache with the stored bytes.
  `NearCachedMapsTest` covers the races, eviction, expiration, the refusal of a subscription
  and the loss of a response in the middle of a batch. `SimulatedNearCacheTest` checks the convergence
  to the `QUORUM` reads after failures, migrations and network partitions.

### JCache (`legio-jcache`)

The module provides `javax.cache` (JSR-107) on top of the public API, without anything internal. The cache
`name` is the map `jcache:name`; each entry in it is a `CachedValue` (value, expiration instant,
version drawn at random at each write and kept when only the expiration changes, write
instant). The JCache logic runs in the calling JVM: expiration, loader, writer,
filters and listeners do not have to travel or to be serializable.

- **Writes.** A creation is a `putIfAbsent`, an update a `replace(key, read, new,
  ttl)`, a conditional removal a `remove(key, read)`: compare-and-set, started again
  if the entry has changed. The Legio time to live of the entry follows its JCache expiration, so that the
  purge by the members and the `EXPIRED` event come from Legio. A `put` under a policy whose
  creation and update give the same expiration is a `set` (repeatable), and an eternal `putAll`
  is a `putAll` of Legio (receipts).
- **`invoke`.** Without a writer, with a standard policy (its durations fit in a
  serializable `ExpiryRule`) and a serializable processor, `PrimaryInvoke` carries the processor to the
  primary with `executeOnKey` and applies the rules of `MutableEntry` there (`EntryState`) under the
  partition lock; it writes with `Entry.setValue(value, ttl)`. A read through the
  loader returns to the caller (`needLoad`), which loads and then sends the processor again with the value.
  An exception comes back as a `Failure` (class names, messages, stack traces), rebuilt with the
  classes of the caller: it does not depend on the deserialization allowlist. Otherwise,
  the processor runs in the caller and commits by compare-and-set.
- **Listeners.** A single Legio `EntryListener` per cache object, opened at the first registration,
  translates the events: `ADDED` → created; `UPDATED` with a new version → updated, or
  expired then created if the old value had expired at the time of the write; same version → nothing (read
  that extends); `REMOVED` → removed; `EXPIRED` → expired. An operation of the cache object waits
  until its synchronous listeners have seen the event of its version (version token + direction), at most
  10 s.
- **Tests.** `LegioCacheClusterTest` (several nodes) and the official TCK (`tck` task, in
  `check`).

## 7. Time and conflicts

- Each version carries an **HLC timestamp** (hybrid logical clock, `internal.time.HybridClock`):
  a `long` whose 48 high bits are physical milliseconds (read on `spi.Clock`) and whose
  16 low bits are a logical counter. Timestamps compare like `long` values.
- The clock advances at each local event (`now()`: write, sending of a message) and at each
  message received (`update(t)`). Each message carries the clock of its sender in its header
  (`short type | long HLC | fields`, set by the `Messenger`): a write caused by a message
  is always dated after everything its sender knew, even if the clock of its machine runs behind.
- The clock never goes back: if the physical clock goes back, only the counter advances until
  the physical clock catches up. After 65,536 events in the same millisecond, the counter overflows into the
  physical part (1 ms ahead, absorbed as soon as the physical clock passes it).
- **Maximum drift** (`maxClockDrift`, 1 min): a received timestamp that is further ahead of the local
  physical clock than this is not followed (the receipt counts as a local event), and a
  warning is logged, at most once per minute. The message is still processed and its
  versions keep their date: a machine far ahead does not contaminate the clock of the cluster, but
  its writes win conflicts with concurrent writes until real time catches up with
  them. On a node, a write is always dated after the version it replaces.
- Two versions of the same key are decided everywhere in the same way (`Versioned.supersedes`):
  the highest HLC, then the identifier of the node that wrote in case of a tie. Backup copies, partition
  transfers and the merge after a network partition apply this same rule, except for a map that has its
  own `ConflictResolver` (below).
- **Conflict resolver** (`spi.ConflictResolver`, set per map). Each place that reconciles
  two copies first asks `internal.partition.Conflicts` whether the map has its own rule: `storeIfNewer`
  of `PartitionService` for a transfer (`Pull`) or a handover (`HandOff`), `AntiEntropy.merge`,
  the read repair of `MapService`. A write from the primary to its copies (`Backup`, hints) remains
  "the most recent wins": it is made on the copy of the primary, it replaces that copy; the only
  exception is an identical version (same HLC and author) with different bytes, which can only
  be a repaired merged value. `internal.data.ConflictResolution` implements the rule, the same
  on each member: same write on both sides → the expiration marker if one of the two is one;
  two deletions → the most recent; a deletion and a value → the value; equal bytes →
  the most recent version; otherwise the resolver, called with the oldest first (HLC, author,
  then bytes) by the runtime that the API installs (`JavaConflictResolvers`, which deserializes with the
  serializer of the node). A result equal to one value keeps its version; a new value takes
  the version and the expiration of the most recent: with an associative and idempotent resolver, the
  final value and version depend only on the set of copies, not on the order in which they
  meet. Without any resolver in the configuration, `resolves` answers false without even reading the
  setting of the map: the default path is unchanged (same sequence of steps in simulation).
  A copy changed by a merge goes through the same path as the existing merges: the indexed
  store (`IndexedStore`) updates its indexes, `Handover.rewritten` sends the `RESET` that empties the
  near caches, no entry event is published; for a write-behind map, the value
  kept enters the queue (`WriteBehind.enqueue`), dated with the clock of the member so that it goes ahead of
  the queue entries that the copies bring. An encrypted map cannot have a resolver.
- Two concurrent writes (with no causal link, for example on either side of a network partition) are
  ordered by their HLC, so roughly by the time of the machines: keep them synchronized (NTP).
- **Expiration.** The primary sets the expiration of an entry when it writes it (`spi.Expiry`): absolute
  instant = physical part of the HLC of the write + TTL, and maximum idle time. It travels
  with the version, so the primary and the copies judge the TTL in the same way. An expired entry is
  invisible at once; it becomes the tombstone of its own version (an older copy
  of the key cannot come back) and the primary notifies the copies (`Discard`). A background
  purge removes the rest: on each run, it resumes where it had stopped (partition, map,
  cursor of the store) and examines at most 10,000 entries, at most 1,000 each time it takes the lock of a
  partition (`PartitionStore.forEachVersion` in chunks). The runs are one second apart, and get as close as
  10 ms when there are many entries to examine (`MapService.expiryPause`); a late run examines up to ten times
  more entries to catch up with its pace: a round over the partitions aims at 30 s whatever their number, up to
  30 million entries per member. The expired entries that wait are therefore bounded by what is written in one round.
  If almost everything is written after the count, the round takes up to twice as long. `LegioNode.expiryLag` and the
  `legio_expiry_lag_seconds` metric give the length of the round. An index of the deadlines would avoid this walk, but it
  would cost memory for each entry, on the heap even for an off-heap map, and it would have to follow each write, the
  replay of the journal and the changes of primary. The purge skips the maps that respect
  their size limit and have neither an entry with a time to live nor a tombstone
  (`expiringCount` and `removedCount` at 0). An expired entry stays invisible during that time. An entry written or moved by
  the store during a round may be seen only in the next
  round. Idleness is judged by the primary
  alone: it records the reads that it serves (`PartitionStore.touch`); after a takeover, the new
  primary counts the idle time from the moment it took the partition, so an idle
  entry can live up to `maxIdle` longer, never less.
- **Eviction.** Maximum size per map and per data member, enforced per partition
  (`maxSize` / partitions owned). On a write, the primary evicts, among 15 entries drawn at
  random, the one that the policy ranks (`LRU` by default, `LFU`): approximate, like Redis and
  Hazelcast. When a member takes new partitions, the share of each one decreases,
  including for the partitions of which it was already the primary. The background purge brings the maps concerned
  back within their limit even without a write. It counts 15 entries of its budget per eviction,
  leaves room for expirations and notifies the backups through `Discard` without
  waiting for an acknowledgment. Eviction removes the key without leaving
  a tombstone. For a persistent map, `DurablePartitionStore` writes `Forget` to the
  journal of each copy that carries out the eviction. If an isolated copy misses `Discard`, its value
  can come back on the primary at reconnection. In `AntiEntropy.mergeEach`, the absence of the
  key on the primary (`old == null`) then makes it possible to take back the value of this copy.
- A deletion leaves a dated **tombstone**, kept for `tombstoneTtl` (10 min, measured on the
  physical part of the HLC). It must live longer than the longest network partition to repair, otherwise
  the deleted key can come back.

## 8. Failures and repairs

| Situation | What happens |
|---|---|
| A node dies | SWIM declares it `DEAD`; for each of its partitions, the next copy becomes primary (epoch +1); a new copy is completed by transfer |
| A node comes back | Recognized by its identity (more recent generation); its copies become `SYNCING`, pull those of the other owners, then become `ACTIVE`. The periodic comparisons resume on the active copies |
| Clean shutdown | Transfer of each copy to the owners in the view without this node (in chunks, a few partitions at a time, each owner receiving only the Merkle ranges where its copy differs: an owner that already had everything receives almost nothing), then `LEFT` is spread; these copies, kept `LEAVING` by a receiver that is not yet an owner, are never lost. From the start of the transfer, the departing node refuses the `HandOff` messages (`Failure`): the receiver keeps its copy `LEAVING` and gives it again when its view no longer counts this node, instead of returning it to this node. The node no longer takes writes as primary (the caller asks again, then turns to the new owner); reads are still served. So an acknowledged write survives the departure, even with `backupCount=0` |
| Network partition | Each side declares the other `DEAD` and continues with its own primaries. On return, push-pull to the addresses of `Discovery` that are absent from the view puts the two sides back in contact; each one refutes the death that the other attributes to it (incarnation +1) and the view grows. The new owners and the primaries whose copies change pull the copies (`SYNCING`); the former holders become `LEAVING` and transmit until each owner acknowledges; each entry merges by "last write wins" (HLC, deletions included). Guaranteed: every version written and acknowledged on one side or the other survives, unless a more recent version (HLC, then writer) of the same key exists. A deletion of a key that is absent on that side writes nothing. During the reconciliation, a read can still see the old value. A map protected by `minClusterSize` serves its protected operations only on the side that sees enough members (below) |
| Silently diverging copy | Background **anti-entropy**: the copies compare the digest of each of the 64 ranges of each partition, kept up to date by each write (`TrackedStore`, under the block store), and exchange only the ranges that differ: nothing is read as long as the copies match. One partition in ten is read and hashed in full at each round, values included, on both sides (`Compare.verify`), for what changed in the storage without going through the store, and to put the digests right. The round runs on its own thread, never two at a time |

There is no longer any "cluster merge": a cluster cut in two remains a single cluster whose
nodes lost sight of one another for a while.

### Persistent maps

On a data member that declares a persistent map, `spi.PersistenceProvider`
opens the `MapJournal` of `legio-persistence`. The storage chain becomes
`IndexedStore` → `BlockPartitionStore` → `DurablePartitionStore` → `InMemoryPartitionStore`.
The member provides the real or simulated disk (`spi.StorageDisk`), the clock and the selection
of the maps, the queue `__legio.mapstore/<map>` following its map. It serializes the writes
per partition, replicates them and decides on the recovery from the report of the journal.

- **Files.** `<directory>/<partition>/log-<g>` (journals), `snapshot-<g>` (snapshot that covers
  the journals up to `g`), `persistence.lock`, `alive`, `corrupt/`. File header: magic
  `LGWL` or `LGSN`, format, partition, generation. Record: length, CRC32C, body
  (`Put` with map, key, full `Versioned` with expiration; `Forget`; `DropMap`; `End` of a snapshot).
- **Writing.** Called under the partition lock, one partition at a time. A `Put` goes through
  `PartitionStore.putAfter` of the store below: it first reserves the space (under its own
  write lock for the off-heap store), then appends the record to the journal, then publishes
  the value. A full store refuses before any journaling: a refused write is never
  replayed. `Forget` and `DropMap` need no space: append to the journal, then change in
  memory. An append that fails changes nothing in memory, throws an `UncheckedIOException` and closes
  the journal (the next one opens a new journal). `always` forces the file at each change, once at the end of an
  `inBatch` (migration, merge, expiration sweep, `HandOff`), or outside the lock for an `inGroup` (see "Shared
  `fsync`"). A failed append closes the journal: the store first forces what is already written there, and the end
  of the batch fails if this `fsync` failed;
  `interval` lets `syncDirty` force all the changed journals in parallel at each period,
  then the directories of the journals created; `none` forces nothing.
- **Shared `fsync` (`always`).** A write, a group of `putAll` and their copy on a backup go through
  `PartitionStore.inGroup` (`MapService.durably`): under the partition lock, the record is appended to the journal and
  the value published; the lock is released; the caller waits for a `CompletableFuture`. One task per partition
  (`shareSyncs`) forces the journal outside any lock; the groups that end during this `fsync` share the next one.
  The primary sends nothing to the backups and answers nothing before its own `fsync`; a backup acknowledges only after
  its own. An `fsync` covers everything that comes before it in the journal: a power cut keeps a prefix of the changes. What
  forces under the lock (single change, batch, rotation to a snapshot, abandonment or `clear` of a partition, clean
  shutdown) also satisfies those that wait.
  **Readers.** An operation on a key that changes nothing (`get`, refused `putIfAbsent`, attempt sent again) waits for
  the last unsynced change of this key (`unsynced`): a power cut could otherwise take its answer back. Scans, queries,
  counters and listeners do not wait. **Failure.** All those covered by the `fsync`, and those after, receive the
  failure: `UnknownOutcomeException` for a write, `Superseded` for a `set` without a level, refusal of a backup. The value stays
  in memory (undoing it would also involve the indexes, the counters and the blocks), the read of its key is refused, and
  the `doubt` marker brings the old value back at the restart.
- **During the periodic `fsync`.** The system blocks the writes to a file during its
  `fsync` (macOS: `F_FULLFSYNC`). `syncDirty` therefore marks each journal that it forces (`forcing`):
  a change of this partition goes into a buffer of the partition (`pending`, in memory), without a
  system call, and `syncDirty` writes it to the file as soon as the `fsync` ends, under the lock of the
  partition. Outside this window, each change is written at once, as with `none`. One
  `syncDirty` at a time (monitor `syncing`); a snapshot or the abandonment of a partition writes or
  discards the buffer under the same lock; `always` never uses the buffer.
- **Failed `fsync`.** After an `fsync` that fails, the system may have thrown away what it held of the file, and
  a later `fsync` can succeed without writing anything: the store is no longer trustworthy. It records
  the cause (`failure()`, logged as `ERROR`) and from then on refuses every change of a persistent
  map (`UncheckedIOException`, `Refused` for the caller) until the member restarts;
  reads continue on the memory, which contains only accepted changes, except those of the
  batch or of the groups whose `fsync` failed: they stay there until the restart, without having been confirmed. With
  `always`, the records written since the last successful `fsync` were not confirmed: the store
  writes `doubt-<g>` (bytes of journal `g` covered by that `fsync`, written separately, synced,
  renamed); the replay stops at that byte, sets the rest aside like a damaged part,
  rewrites the replayed state as a snapshot, then erases the marker. If the disk refuses the marker too,
  an error says so: the unconfirmed write can then come back. Choice: refuse the whole store rather
  than only the partition, because a failed `fsync` signals a fault of the disk or of the file
  system, not of one file.
- **Snapshot.** Beyond `max(persistenceLogBytes, size of the last snapshot)`, the journal is
  closed (forced), a copy of the entries is taken under the lock, then written outside the lock by the
  `Scheduler`: `.tmp`, `force`, rename, directory synced, covered journals deleted.
  The snapshot is forced and its directory synced in all modes, `none` included, since
  the journals that it replaces are deleted afterwards. At most `MAX_SNAPSHOTS` (2) snapshots
  are written at a time for the whole store: a partition that passes the threshold meanwhile
  waits for one of its next changes. The copies taken in memory and the burst of writes
  thus stay bounded when all the partitions grow together.
- **`clear()`** of a persistent map (`MapService.handleScan`) replaces each live entry with
  a more recent tombstone (journaled, purged after `tombstoneTtl` like
  those of `remove`) instead of `DropMap`: a member that was absent during the `clear()` and comes back
  within the delay keeps its copies, and only tombstones prevent their entries from coming back. Cost:
  one record per entry. The journal leaves out the partition markers of maps in memory: none of their entries can come
  back from the disk, so clearing or destroying such a map neither waits for the disk nor fails with it.
- **Abandoned partition** (`clear` after a migration): the directory is renamed `<p>.dropped`, the
  root synced, then it is deleted; a `.dropped` directory found at startup is deleted.
- **Replay.** For each partition: the most recent readable snapshot whose following journals
  are consecutive, otherwise the journals from the first one. A cut end terminates a journal; a
  damaged record stops the replay of this partition. The provider tries to move
  the journal concerned and the following ones to `corrupt/`, then to delete each file that
  could not be moved. It logs the result of each attempt to set a file aside.
  The member reports the affected partitions from `MapJournal.Recovery.damaged()`.
  The replayed state becomes a new snapshot. The HLC of the node advances to the highest timestamp replayed.
- **Recovery** (`internal.partition.Restart`, driven by `PartitionService`). The `alive` file
  is synced to disk as soon as the member leaves `recovering`, after the decision on the old
  copies and before it serves the first write. The member then updates it at least
  every 10 s. The `baseline` file lists the
  data members of the installed table (uuid, address, topology; a dead member stays in it for
  `DEAD_GRACE` = 1 min, a clean departure leaves it). Each member publishes a reserved attribute
  `legio.persistence` (`PersistenceAttribute`): `recovering:<alive>`, then `waiting:<alive>:<since>`,
  then `running:<alive>:<since>[:lost]`.
    - A `recovering` member is placed nowhere as long as no member is `running` (all the
      nodes, lite ones included, leave it out of the table according to the attribute); the member itself does not touch its
      copies (no pull, no transfer, no abandonment), and refuses (`Failure`) the `Pull` and `HandOff` messages
      of the others: its replayed copies must reach no other copy before it decides to
      keep them, and a copy it received would be discarded with them. The puller continues without it, the sender
      of a `HandOff` retries. `Restart.start` discards before it moves to `running`, and the refusal reads
      `recovering()`: a copy given afterwards is already sorted. In a running cluster, the member decides when
      it joins (on the first `running` record received, before its first view): it is therefore
      placed right away, as before.
    - Decision: a `running` member in the view → the time during which the cluster ran without
      the member (`alive` and `since` published, bounded by its own `alive`) decides whether it keeps its copies
      (≤ `tombstoneTtl`, or lost partitions are waiting). All the members of the baseline
      present → it refuses its copies if its `alive` is more than `tombstoneTtl` behind the most
      recent `alive` published, by `recovering` and `waiting` members alike, then moves to `waiting`. Timeout elapsed → `waiting` at once.
    - Refused copies (`Restart.heldByOthers`): they are never served. The member deletes them
      (`MapJournal.discard`) only if, in the table of the baseline read back, each partition has a replica
      on a member that has been serving since at least `DEAD_GRACE` before the last `alive` of the returning member. Otherwise
      it moves them (`MapJournal.setAside`) to `set-aside/<UTC time>/`, with `alive` and without `baseline`: a member
      started alone on them serves them. The dates published after a restart prove nothing, because
      a member that stopped first may have served alone and then restarted. Limit: a member isolated for less than
      `DEAD_GRACE` before its death keeps the others in its baseline.
    - Opening: `PartitionService.serves(p, map)` refuses the persistent maps until all the
      members of the baseline are `waiting` or `running` (or the timeout has elapsed). At
      the opening, each copy held becomes `SYNCING` again and pulls those of all the data
      members (`pullFromEveryMember`): a copy kept by a non-owner does not wait for its
      transfer. The lost partitions (all their copies, in the table of the baseline, on
      absent members) answer `Refused`; the approval of an operator is the attribute
      `legio.persistence.accept` = fingerprint of the absent members, which each member applies by removing the
      absent ones from its baseline.
    - During `tombstoneTtl` after the opening, `MapService` does not purge the tombstones
      of the persistent maps.
- **Backup.** `internal.node.MapBackups` keeps the mutual exclusion, the recovery checks
  and the pause. The `MapArchive` provider of [`legio-backup`](../legio-backup/README.md)
  organizes the copy and the restore. `BackupFiles` and `ArchiveRecords` define the format
  independently of the local journal. The member that
  takes the backup publishes `PASSIVE`, then waits for `Membership.clusterStateAdopted()`: each data
  member publishes this revision of the state, so each primary refuses writes (the check
  is made under the partition lock; a write refused there answers `Refused`). For each
  partition (16 at a time), `PartitionService.backupCopy` pulls the copies of all the replicas
  of the table (`Pull` transfer with epoch 0, in chunks, without effect on the epoch) and merges them like a
  synchronization. Only the response of the primary is required. The primary must be `ACTIVE` with no
  missing entry. A migration already in progress can still fill its copy in `PASSIVE` mode.
  A remote primary gives its state in each chunk (`Copy.completePrimary`). A chunk
  without this indicator or that comes from an incomplete primary makes the backup fail before
  the manifest is published. All the members must be up to date.
  Files: `partition-<n>` (magic
  `LGBK`, the date of the backup as the generation, `Put` records then `End`),
  synced in parallel, then `legio-backup.properties` (format, partitions, date, maps,
  entries, bytes) written separately, renamed and its directory synced: without it, the backup is
  incomplete. The manifest keeps format 1 for lists of maps separated by a comma.
  If a name is empty or contains a comma, format 2 preserves it with one property per name.
  The previous state of the cluster is then published again and awaited.
- **Restore.** `PartitionService.restore` sends a `HandOff` with epoch 0, in chunks, to each replica
  of the table (locally for itself) and waits for all the `Ack` messages: the `storeIfNewer` merge keeps the most
  recent version, and the conflict resolution of the map applies. Before the first send,
  `BackupFiles.verify` reads all the partitions and compares the names of the maps, the number
  of entries and the total size with the manifest. This first pass keeps only one partition at a time.
  The second one reads the files again and sends up to 16 partitions at a time. A failure can then
  leave part of the changes visible. The error distinguishes the confirmed partitions from
  those for which some replicas may have received the data. Starting again is safe. A
  deletion made since the backup holds only as long as its tombstone is kept
  (`tombstoneTtl`): beyond that, the backed-up entry comes back. A documented choice rather than a
  "replace" mode: the restore remains an idempotent merge, and bringing back exactly one
  backup is done in a new cluster.
- **Verification.** `DurablePartitionStoreTest` makes the disk fail at each of its operations
  (30 seeds × each operation), cuts the power (`SimDisk`) and checks: with `always`, the replayed
  state is that of a step between the last confirmed one and the one in progress, a change or a group being
  confirmed only once its `fsync` has returned; with `interval`, each
  partition is at a step between the last successful `syncDirty` and the one in progress. Counter-checks:
  `none`, or erased journals, lose writes. `PersistenceSimulationTest` cuts the power
  of a whole cluster of 3 nodes while clients write; restarts
  first the member with the oldest copies of a cluster of 4 while a reader queries it
  (no read older than a confirmed write, 200 seeds; counter-check without
  the wait); brings back only one member out of three (lost partitions, approval of the operator).
  `SharedSyncSimulationTest` gives the `fsync` a duration and cuts the power while clients write and read the same
  keys: neither a confirmed write nor a value read disappears.
  `RestartTest` covers the decisions one by one. `DurablePartitionStoreTest` also checks that a
  write refused by a failed `fsync` does not come back at restart, that the writes made
  during a periodic `fsync` do not reach the file before it ends, that the snapshots of
  `none` survive a power cut and that at most two snapshots are written at a time.
  `PersistentRemovalSimulationTest` brings back a member absent for longer than
  `tombstoneTtl`, in a running cluster or at a full restart (in any order, or
  last), and restarts a member stopped during a `clear()`: no deleted entry comes back. `MapBackupTest` (real nodes): backup while
  a client writes key after key (the backup contains a prefix of them, at least what was
  confirmed before), restore into another cluster, into a cluster that has written since, refusals
  (name, directory not empty, damaged file).

### Off-heap storage

`legio-offheap` provides `OffHeapPartitionStore`, a `PartitionStore` in native memory (Foreign
Function & Memory API), which implements `spi.OffHeapStore` (memory used, reserved, limit; `close`).
There are two ways to plug it in:

- **Per map** (`MapConfig.storage(OFF_HEAP)`, `LegioConfig.offHeapMaps` / `LEGIO_OFFHEAP_MAPS`). The
  core declares `uses spi.OffHeapStoreProvider`; `internal.node.OffHeapStores` takes the provider
  of `LegioConfig.offHeapStores`, otherwise the one that `ServiceLoader` finds (`legio-offheap` declares it
  through `provides` and `META-INF/services`). If it is absent, the node refuses to start with a message that
  says what to add. `internal.store.SplitPartitionStore` puts the heap store and the
  off-heap store behind a single `PartitionStore`: a map always goes to the same one (answer of the
  `LegioConfig::offHeap` predicate kept per name), calls on a whole partition go to both.
  Order: `IndexedStore` → `BlockPartitionStore` → `DurablePartitionStore` → `SplitPartitionStore`
  → heap | off-heap. A lite member creates none.
- **For the whole node** with `LegioConfig.partitionStore`, in place of the heap store.

The node owns the store that it created and closes it at shutdown when it is `AutoCloseable`.

- **Memory full.** The store throws `spi.StoreFullException` without changing anything. `MapService.keep`
  writes the version of the primary **before** it publishes the event: a refused write publishes
  nothing and answers `Refused`. A map that has a `maxSize` then evicts in the partition written (one
  eighth of the entries at a time, chosen as `evict` chooses them) until it finds the space; the evicted
  entries are sent to the copies (`Discard`) even if the write is refused in the end. So that the limit
  is rarely reached, each write of such a map evicts two entries of its partition as soon
  as the reserved memory passes 7/8 of the limit (`MemberInfo.OffHeap` provided by `Node`): the
  writes are spread over the partitions, each one gives back a little. A full backup member
  answers `Failure` to the copy (warning at most once per minute): the primary keeps it
  as a hint and sends it again; a merge or a partition transfer counts the refused entries
  and leaves them to anti-entropy. With a write-through MapStore, the database has already received the refused
  write.
- **Measurement.** `StorageReport` carries the native memory of the member as an added field (`Wire.appended`)
  (`MemberInfo.OffHeap`: used, reserved, limit; `NONE` for a member of the previous
  generation or without an off-heap map), used by `MemberInfo.Storage.offHeap`, `ClusterInfoText` of `legio-reports`
  (`OFF-HEAP` table), `/info`, the web console and `legio-metrics` (`legio_offheap_*_bytes`).

- **Packaging.** A separate module (JPMS module `io.fginc.legio.offheap`, compiled like the others) rather
  than code in the core: the feature is optional and goes through an SPI (`OffHeapStoreProvider`),
  the core keeps its ArchUnit rules without native code, and an application takes the FFM code only if
  it keeps off-heap maps.
- **Layout.** Per partition and per map, one `Table`: a log of records in
  native blocks (4 KiB to 1 MiB, one block per entry of more than 256 KiB), and an open-addressing
  index (linear probing, removal by backward shift, without tombstones), native as well.
  A record: capacity, lengths, author number (`Names`), HLC timestamp, expiration,
  last access, reads, then key and value. A new version reuses the record
  when it fits in it (down to half the size), otherwise it is appended to the end of the log. At the
  limit, a smaller version (tombstone) always takes the old record,
  shrunk to its size: the rest counts as dead, and compaction recovers it.
- **Release.** Each block has its own shared arena (`Arena.ofShared`). Closing a shared
  arena stops all the Java threads for a moment (handshake): a freed block whose size is
  a power of two of at most 1 MiB (all the blocks except those of a large entry, the indexes
  up to 64 Ki slots) goes into a free list of the store, at most one eighth of `maxBytes` and
  64 MiB, and the next allocation of this size takes it back, reset to zero. Only the other
  blocks, those that exceed the list, and the whole list when an allocation would exceed the
  limit, close their arena: any later access then throws an exception. A block in the list
  no longer protects against an access after release. `reservedBytes` does not count the free list;
  the limit does. A block without a live entry is freed at once; when half the bytes of a table are dead,
  compaction walks the index and moves the entries of the half-dead blocks to the end of the log,
  then frees those blocks. `removeMap`, `clear` (partition gone) and `close` free at once.
- **Limit.** `NativeMemory` counts the reserved bytes (blocks and index) under `maxBytes`. When space
  is short: full compaction of the table, smaller block, then `spi.StoreFullException`, with the entry
  left unchanged. For a persistent map, `putAfter` reserves the space (block, enlarged index)
  before it calls the journal: the refusal happens before the journaling. If the journal fails, the
  reservation is given back (new block freed, index brought back to its size) and the entry remains unchanged.
  Compaction can borrow beyond the limit for the time it takes to empty the blocks that it frees.
- **Threads.** One `ReentrantReadWriteLock` per partition: Legio already serializes the calls of a
  partition, the lock makes the store safe for any caller. Every release is made under the
  write lock; `forEach` copies under the read lock and calls the action outside the lock.
  For a persistent map, the append to the journal is made under the write lock of the store, which
  keeps the space reserved until the publication: the space is reserved, or the refusal decided, before the record
  enters the journal. With `persistenceSync=always`, the `fsync` of a write takes place outside this lock (`inGroup`);
  that of a change made outside a group or a batch keeps it.
- **Digests.** `forEachVersion` gives no SHA-256: the reconciliation (Merkle) reads the
  value through `get`, as for the heap store, for the partitions that a round reads in full. `version`, called
  before each write to keep the digest of the range, copies only the header of the entry.
- **Counters.** Each table keeps the number of live entries, their key and value bytes
  and the number of entries with a time to live: `size()` of a map without a time to live and the storage
  report (`info()`, `/metrics`) read them without going through the entries. The block store
  delegates its walk through the versions to the `forEachVersion` of the underlying store and reads only the
  references of the maps with blocks.
- **Tests.** The common contract of the stores is `io.fginc.legio.testing.PartitionStoreContract`, in the
  "test fixtures" of the core; the heap store, the journal and the off-heap store pass it. The
  test classes of the core (simulation included) are also exposed to `legio-offheap` through the
  `testOutput` configuration of the core: `OffHeapSimulationTest` runs the simulated cluster on the
  native store.

### Split-brain protection

A map can require a minimum cluster size (`MapConfig.minClusterSize`, `quorumOn`:
writes by default, reads, or both). `internal.data.Quorums` enforces it:

- **Count.** The data members of the local view (`ClusterView.dataMembers()`: `ALIVE` and
  `SUSPECT`, lite members excluded, itself included), read again at each call. This is the view on which the
  partition table is computed: a counted member is also a possible owner. There is no grace
  period of its own: a member leaves the view once it is declared `DEAD` after `suspicionTimeout`, and
  comes back to it as soon as news shows it alive. Baseline reservations do not count (an absent member
  with a reservation is not seen), nor does the `FROZEN` freeze (it keeps the table, not the view).
- **Caller.** `MapService` (single-key operation, batch), `MapQueries` (queries) and the scans
  (`size`, `page`, `clear`) check before they send, then at each retry round:
  `QuorumException`, nothing is sent. `PASSIVE` comes first.
- **Executor.** The primary checks under the partition lock, just before it applies, at
  the place where it checks `PASSIVE` and its epoch: the single-key operation receives `Refused` (readable
  reason, without a retry; `Failure` for a caller that does not read `Refused`). A batch
  (`BatchRequest`) or a query (`QueryRequest`) comes back whole in `retry`, a page
  (`PageRequest`) comes back empty, a scan (`Scan`) fails: nothing is applied or read, and the caller fails with a `QuorumException` as soon as its
  own view lacks members, or after `operationTimeout`.
- **Never refused.** `Backup`, `Discard`, migrations (`Pull`, `HandOff`), hints, anti-entropy,
  expiration: the protection applies to the operations of the application, not to the convergence of the
  copies. Listeners stay registered and statistics answer.
- **External storage.** Without quorum for writes, `WriteBehind` skips the queue of the map,
  clean shutdown included: the majority side may since have stored more recent values of the
  same keys, which a late drain would overwrite. The queue stays copied and drains on return, after the
  merge (a more recent queue entry from the other side wins). A primary without quorum
  does not call `load` for an operation that it would refuse.
- **Guarantee.** A protected operation is applied only by a member that sees, under the lock,
  at least `minClusterSize` data members. With a strict majority, two sides of a network partition
  never have it at the same time; once the minority side has observed the partition, no
  write is acknowledged there and the return merges only the writes of the majority side
  (`QuorumSimulationTest`). **Window**: before it has declared the other side dead (probes, then
  `suspicionTimeout`), a minority side still counts the absent members and accepts; these writes
  merge on return like any write (last write wins).
- **Maps without protection.** Both sides write; on return, transfers (`Pull`, `HandOff`)
  then Merkle anti-entropy merge key by key with the highest HLC (section 7): the concurrent
  write of the other side disappears without an error. For another resolution, the map sets
  its `ConflictResolver` (section 7).
- **Exposure.** `LegioMap.hasQuorum()` (`Maps.hasQuorum`), `ClusterInfo.quorums()` (one
  `QuorumInfo` per configured name or pattern, rendered as the `QUORUM` table), `GET /info`, card of the
  web console, gauges without a label `legio_quorum_protected` / `legio_quorum_missing`, and a
  warning at each loss (`Quorums` listens to `viewChanged`).

## 9. Distributed compute (milestone 4)

- **Submission.** On a member that enables compute, `ComputeService` publishes the
  `ClusterExecutor` and `ClusterJobs` interfaces. `TaskExecutor` places the task, receives its result and
  places it again if needed. Once the member has joined the cluster, `Jobs` watches the registry
  `__legio.service:compute/jobs`, which holds the generation, the remaining plan, the owner
  and the results. In maintenance, the service refuses new submissions and can still
  publish the result of work it has admitted. The core applies this rule
  to the control writes of all services and blocks every write in passive mode.
  Each data member that has the compute module keeps an up-to-date list of its registrations to place and goes through
  it every 200 ms through the scheduler. A registration that is finished, or waiting for a future due time, is not in it:
  it comes back when a local listener sees it change, or when it is due. The registry is therefore not read again at
  each pass. The listener (`ServiceMaps.listenPrimary`) also reports the partitions whose content changed without an
  event: the member becomes their primary, merges another copy into them or clears them; their keys are then read
  again. As a safety net, a full reread takes place every 30 s.
  With `ComputeOptions.JOB_RETENTION`, the same pass removes the jobs that finished long enough ago. The registration
  carries the time of its end, and each job waits for its removal as a delayed task waits for its time: there is no extra
  scan. A pass removes 50 of them at most, with the same conditional write as `remove`, and spreads the others over the
  next passes. A durable batch is never removed this way: without its job, it would start again or pass for cancelled.
  One conditional replacement claims the work. Another commits its result and the next
  step together. The change of generation discards late answers after a removal.
  When the owner disappears, the step can run again. The registration also carries the
  generation of its process: restarted under the same identity, it stays in the view but no longer
  runs anything, and its claim is dropped. For a periodic task, the claim
  consumes the due time. A service that loses its partition is interrupted and releases its
  claim when its code exits. These guarantees are those of maps in AP mode.
- **Delayed and periodic tasks.** Cron, delay, fixed rate and fixed delay go through this same examination of the
  primary keys: there is only one scheduler. A delayed task is a `JOB` whose due time is in the future. A
  periodic task is a `CRON` whose `cron` field keeps the text of the `Schedule` (`@rate PT30S PT0S` for example), and
  whose `result` field keeps the last ten runs (`Runs`). `Timing` computes the next due time: from
  the previous due time for cron and fixed rate, which catches up on late runs in order, and from the end of
  the run for fixed delay. When two copies of the same periodic registration are reconciled, a cancellation wins.
- **Detached computation.** `submitDetached` writes the same registration, plus the submitter, the permissions and
  the SHA-256 digest of the definition (`JobDefinition.Encoded`). The write asks for `QUORUM` from a
  data member (at least two copies as soon as there is one backup copy) and `AVAILABLE` from a
  lite member. Repeating the request compares the digest, then rewrites the entry unchanged at the same level:
  a receipt always confirms the copies, even when the first request had not managed to.
  `cancel` replaces the entry with a terminal state that has no task, which discards any late result.
  The final result goes through `JobResults` on its own thread. The producer checks that the bytes
  can be read back and decoded. For a `ClusterJobs.MapOutput`, it also checks the number of
  rows with `Maps.size`. A conditional write records the value or the reference (256 KiB
  at most), the read deadline and `SUCCEEDED`. Each read checks again the permissions,
  the date and, where relevant, the size of the map. The primary conditionally replaces the expired
  value with an `EXPIRED` registration that has no payload. The metadata stays reserved
  until `remove`, so that repeating a submission never starts an expired computation again.
- **Only one side of a network partition** (`internal/cluster/Majority`). Only the side that sees **more than half
  of the reference members** goes on with detached computations. Nothing else depends on this rule: neither
  `submit` and `submitPlan`, nor periodic tasks and services, nor datasets, streams and maps.
    - *Reference.* The list of data processes (identity and generation) the cluster counts on,
      with a version number. Each data member publishes its own in the reserved attribute
      `legio.cluster.reference`; the highest version wins. A member in maintenance counts, a
      *lite* member does not, but it applies the rule to what it sees.
    - *Certain departures.* A process that left cleanly (`LEFT`), was restarted (higher generation) or
      was replaced at its address no longer runs: it leaves the count at once. A member declared dead may
      only be unreachable: it stays in the count.
    - *Change.* On the allowed side, the member with the smallest uuid proposes as the reference the data members
      it sees: the new ones enter, the dead ones leave. Five members can thus fall one by one down to
      two. Until more than half of the old reference has published the proposal, a side must
      gather the majority of **both** lists. A member supports a single proposal per version. Two
      sides therefore cannot rely one on the old reference, the other on the new one. If the votes are
      split, all keep the same proposal once they are together again.
    - *First start.* A process that knows no reference counts only itself, then adopts that of the
      cluster it joins. A one-member cluster and a full restart thus start again without waiting.
    - *States.* Majority without suspicion: allowed. Majority only with `SUSPECT` members, or
      competing proposals: nothing starts or is published, nothing is interrupted. Otherwise: suspended.
      The step in progress is interrupted, its result discarded, and `status` answers `SUSPENDED` with the missing
      members. The registration stays as it is. On return, the owner releases its claim and
      the step starts over.
    - *Writes.* Claims, committed steps, publications, cancellations and removals of a detached computation
      ask for `QUORUM` (`AVAILABLE` when too few data members remain). With one backup
      copy, an isolated coordinator therefore cannot publish anything, even before it knows it is isolated.
    - *Reconciliation.* The jobs map has its own rule (`Maps.Precedence`), for detached computations
      only: a success wins, then a cancellation, then the most recent attempt, then the most
      advanced step, then the last write. Between two submissions of the same identifier, the most recently
      accepted one wins.
    - *Outside the guarantee.* During the first seconds of a network partition, before the first suspicions, both
      sides can run the same step; a side that holds enough copies can even publish. The
      reconciliation keeps only one. The reference lives in memory: a member restarted while it is
      isolated founds its own cluster, and a majority of members restarted during the network partition then moved to
      the other side can leave two active sides. A job whose copies are all on the suspended side is
      unknown to the other side, which would accept a new job under the same identifier.
- **Orphan claim.** For all named computations: attached or detached jobs, periodic tasks and services
  started by `ClusterJobs.service` (and not member services). After a network partition, an old
  copy can reappear and name a live member that no longer runs anything. The member that holds
  the registration asks this owner every 5 s (`JobClaim`) and releases the claim if the owner does not
  recognize it. The question names the submission, the attempt and the owner: two sides of a
  network partition can make the same attempt. Silence releases nothing. A job resumes at the step in progress,
  a service restarts, and a periodic task waits for its first due time to come, because the previous ones
  may have run.
- **Observability.** The correlation metadata is added at the end of `TaskRequest`.
  An old call without metadata can still run. Messages 82 and 83 of `TaskMonitor`
  read the bounded log of the executor without submitting a task. See the
  [task tracking guide](guides/compute-history.md#follow-the-tasks-and-measure-their-resources).
- **Protocol** (`ComputeMessages`). `TaskRequest` is accepted or refused right away
  (`TaskAnswer`); the task then runs and its member sends `TaskResult` back to the caller.
  `TaskCancel` interrupts it. A long task therefore holds no pending network call, and the
  call timeout (`callTimeout`) does not limit its duration.
- **Placement.** `submit` distributes the tasks among the available executors and
  `broadcast` contacts them all. `submitToMembers` takes the same path as `broadcast` for a
  collection or for the executors selected by a `Predicate<MemberInfo>`, evaluated once on
  the caller. `submitToMember` targets one executor and `submitToKeyOwner`
  requires the primary to be able to run the task. Placement retries until
  `operationTimeout`. The `liteMember` option concerns storage only.
- **Recovery.** The service listens to `MembershipListener`: when the member of a task leaves the view, the
  task is placed again (on another member, or on the new primary of the key), or fails if it
  targeted that member. Each placement has its own identifier, unique in the process of
  the caller, and the messages carry the generation of that process: the late answer of an old
  placement is ignored, even by a caller restarted under the same identity, which counts its
  identifiers from 1 again. Execution is **at least once**. On the executor side, a task whose caller
  leaves the view is interrupted; so are those of a restarted caller, but not those of its
  new process.
- **Tracking.** The executor keeps the result of a finished task and sends it again, with increasing
  pauses up to `callTimeout`, as long as the caller has not acknowledged it, stays in the view and
  has not restarted. The caller asks where its placements stand (`TaskStatus`) when the executor
  has not been heard from for `callTimeout`; the answer (`TaskStates`) carries the results that are already
  ready. An executor that no longer knows the task, or that has not answered for `operationTimeout`
  while staying in the view (link cut), causes the task to be placed again, or, for a task that targeted
  this member, to fail with `UnknownOutcomeException`: it may have run. The caller
  therefore never waits forever. A group task (`submitToMembers`) also fails with
  `UnknownOutcomeException` when its member leaves after receiving it, or when the answer to a
  placement request was lost. A request that never left or was refused leaves no doubt.
- **Map/reduce** (`aggregate`). One subtask per data member, for the partitions of which it
  is primary according to the caller. The member computes a partition if it is its primary, and returns its
  result only if it still is after the computation. The caller stores the results by partition
  number (the first one wins) and reschedules the missing partitions on their current primaries,
  until it has exactly one per partition: no partition counted twice, no partition
  forgotten. The reduction happens on the caller, in partition order.
- **Execution.** One virtual thread per task, never the transport thread; at most
  `taskConcurrency` tasks at a time per node (semaphore). Execution goes through `TaskRuntime`:
  Java by default (classes resolved by the class loader of the node, so present on its
  classpath); other languages (Python through GraalPy or CPython workers) in separate modules.
- **Shipped classes** (`Applications`). An application stores its `.class` files in the internal
  map `__legio.service-data:compute/apps` (`deploy`, immutable per identifier), then wraps its tasks
  (`task`), entry processors (`processor`) and map/reduce mappers (`mapper`): the wrapper carries the
  name of the application and the bytes of the code. The member that runs it loads the application once
  (child-first class loader, parent = that of the core) and deserializes the code, then reads the values of
  the map and writes the result with this loader as the context class loader: a value class
  can come with the application. The deserialization filter recognizes the exact class
  of the loader declared by `DeploymentTrust`. Deployments refuse the package `io.fginc.legio`
  and the trees `io.fginc.legio.api`, `io.fginc.legio.spi`, `io.fginc.legio.internal`, `io.fginc.legio.engine`,
  `io.fginc.legio.compute` and `java`. This is how `legio-console` ships its compute
  tasks (`ComputeTasks` and `Order`, identifier `legio-console-<SHA-256 digest>`) before each
  command: a `legio-server` runs them without having the classes of the console.
- **Removal of applications.** The stored value is a `Bundle` record: the classes and the deployment
  date (hybrid logical clock of the member that deploys). `undeploy` removes the entry and drops the
  local class loader; `list` reads the bundles and returns their summary (`Application`); `retain(prefix, n)`
  removes the versions of a prefix beyond the n most recent ones (HLC date, then identifier). The other
  members learn of the removal through the **events of the map** (section 6, listeners): a member
  registers a listener on `__legio.service-data:compute/apps` before it keeps its first class loader, and removes
  the loader of any key that changes; a loss of events (`onLost`) empties the whole cache, which the
  next tasks load again. A counter of changes covers the race between the read of the
  bundle and its caching: if an event arrived in between, the loader serves this
  call but is not kept. A running task keeps its loader until it ends; a task that
  starts after the removal reads the map, finds nothing there and fails ("Application not deployed").
  No polling. The console removes its old versions when it stores a new one
  (`retain("legio-console-", 1)`); `legio-server` exposes `GET /applications` and
  `DELETE /applications/{id}` to the operator, and `legio` the commands `apps` and `undeploy`.

### Datasets (milestone 6)

`Datasets.on(legio)` returns **lazy** `Dataset<T>` and `KeyedDataset<K, V>` objects: a transformation
adds a node to the logical plan (`DatasetPlan`), and only an action (`collect`, `count`, `reduce`,
`foreach`, `saveToMap`…) starts a job. There is **no driver**: the member that starts the action
coordinates the job, and another member takes it over if it disappears.

- **Plan in stages.** `StagePlanner` cuts the plan at each shuffle (`reduceByKey`, `groupByKey`,
  `partitionBy`, `distinct`, `repartition`, `join`) and produces a `JobPlan`: a list of numbered stages
  (`Stage`), each with its inputs (`MapInput`, `SliceInput`, `ShuffleInput`, `BroadcastInput`), its output
  (`ShuffleOutput` or `ResultOutput`, always the last one) and an **opaque pipeline**: the merged Java
  operations of the stage, serialized by `TaskCodec`. `legio-dataset` never reads this
  pipeline; it passes it to the `DatasetRuntime` (Java: `JavaDatasetRuntime`). `explain()` shows the stages.
  A Dataset step of a workflow attaches to each pipeline a `StageCode`, the reference of its frozen code: each
  member opens it to decode and compute the stage with these classes instead of its own. An export step puts in it a
  sink that carries only the name of its destination: the member that writes opens it, with its own classes and passwords.
  A workflow described in YAML freezes only a stand-in class: its ready-made steps come from the members. Its
  compiler groups the light steps in a single plan and keeps a result only if it required an exchange between
  members or if several steps read it.
- **Tasks.** The coordinator sends the missing partitions of the first incomplete stage, grouped
  into compute tasks (`Compute.submit` on a member, section 9). `JavaTaskRuntime` calls the
  `MemberContext.BinaryTask` contract. Its implementation `JavaDatasetRuntime.Task` calls `DatasetEngine.execute`, which
  returns one `TaskOutcome` per partition: `Done`, `NotServed` (this member is no longer primary of a map partition) or
  `FetchFailed` (a shuffle output that it reads no longer exists).
- **Locality.** `Node` places the tasks with `LocalityPlacement`: a partition read from a map on
  its primary; a shuffle partition on the member that keeps the most bytes of its blocks
  (`TaskDone.sizes`), and on its primary if there is a tie; without these sizes (job taken over), a `likeMaps` shuffle
  on the primary of the partition, the rest on the least loaded members. A member takes at
  most twice its share of the partitions of a round; the partitions with the most at stake choose
  first. `DefaultPlacement` (even distribution, without looking at the data) remains the baseline.
  Each member counts the shuffle bytes written, read locally and read remotely
  (`DatasetEngine.stats()`, public through `Datasets.localStats()`).
- **Co-partitioning.** `DatasetPlan.partitionedBy()` tells how the inputs of a plan are already
  distributed by key: `likeMaps` for a map, the partitioning of an `Exchange` or a `Join`,
  that of the parent after an operation that keeps the keys (`Op.keepsKeys()`: `mapValues`, `filter`),
  unknown otherwise. `StagePlanner` reads in place, in the stage of the join, each side already distributed
  like the join (same partitioning, same number of partitions): the `JoinedInPlace` source opens the
  inputs of each side (`Side`: source, operations, number of inputs) and joins by key bytes.
  Two maps are thus joined in one stage without a shuffle, on the primaries; a `partitionBy` to the
  partitioning already in place does nothing. `JobPlan` and the engine do not change. The keys of a
  shuffle travel in their stored form (`StoredKeys`, with the affinity frame of an
  `AffinityKey`): `likeMaps` therefore places them where the maps place them, and `fromMap` reads back the keys
  with affinity.
- **Broadcast join.** `broadcastJoin` writes its small side to a shuffle with a single partition,
  which the stage of the large side reads in full in each task (`BroadcastInput(shuffle, maxBytes)`). The
  first task of a member reads it and turns it into a `BroadcastTable`: the bytes of the records and
  an index by key, shared by its tasks, which decode the values they find. The small side
  therefore follows the lineage: lost with a member, it is recomputed, and a moved task reads it again. The
  coordinator compares `TaskDone.sizes` with `maxBytes` before each round of the stage and fails the job
  beyond that (`BroadcastTooLarge`); after a takeover, where these sizes are missing, the small side is recomputed.
  The submitter then runs the plan again with ordinary joins if `BroadcastLimit.fallback` is set, except to
  a sink that may have received partitions. `ReleaseJob` and the periodic sweep release the copies
  along with the outputs. Such a stage is not adapted, and its locality ignores the small side.
- **Recovery by mandate.** For `countRecoverable` and `collectRecoverable`, Dataset
  writes the plan at quorum under a key derived from the identifier and its digest.
  The registry commits its reference, the first state and the mandate in a single decision.
  An executor reads the index of active jobs every second. The departure of the member in charge
  or the expiration of its lease allows a recovery attempt. After checking the plan,
  the candidate must obtain a new mandate by conditional replacement of the last state.
  Each commit also compares the revision, including when it publishes the references to the
  results replicated at quorum. An executor checks the keys of the reserved maps every
  minute and removes the attempts discarded by a final decision. The committed
  references stay available for repeated submissions.
- **Ordinary tracking.** The state of the job (`JobState`: owner, lease, partitions done, error) lives
  in the reserved map `__legio.service:dataset/jobs`, written by conditional replacement: a few KiB,
  rewritten at each wave and at each renewal of the lease. The plan is written once, at
  submission, in `__legio.service:dataset/plans` (same key); the coordinator that takes over the job reads it there.
  A task of the result stage writes its records to `__legio.service:dataset/results` (`ResultStore`)
  in chunks of 256 KiB (key `job/partition/run/chunk`, written at quorum when possible,
  with a random run per execution so that a restarted task never mixes its chunks with those
  of another); its answer, and then the state, carry only the run and the number of chunks. The
  submitter reads the chunks back at the end; a partition with a missing chunk is recomputed. The
  chunks of a losing answer are deleted at once, those of the job once the result is read; a
  sweep every 10 s deletes those that no running or finished job counts any more.
  The coordinator renews its lease (10 s) every 2 s. Each data member goes through its
  primary keys every second and takes over a job whose owner left the view or whose lease
  expired. A write with an unknown outcome is read back: done if the written state is there, retried if
  the old one still is, lost (another coordinator took over) otherwise. The submitter that loses
  control waits for the end of the job in its state. A finished job stays in the map for 10 min for tracking, lightened
  by its submitter once the result is read (results and side data removed), then is deleted.
- **Shuffle and lineage.** A map task writes its records (key, value as bytes) to the
  `ShuffleStore` of its member, one block per reduce partition, under an `OutputId` (job, shuffle,
  map partition, attempt). The reducers read the blocks by ranges: `FetchBlocks` asks,
  for each output of a member, for at most `max` bytes from an offset, and `Blocks` returns these
  ranges and the size of each block. The first range of each block comes from one request per member,
  the next ones block by block, as the merge consumes them. The range is the share of the task
  in the budget (`shuffleMemory / taskConcurrency`) divided by the number of blocks, from 4 KiB to 1 MiB;
  a larger record is read in full. A block lost while it is being read (member gone,
  unreadable file) is noted by the task, which returns `FetchFailed` whatever the pipeline did with
  the error. An
  output whose member leaves the view, or that a `FetchFailed` reports, is removed from the state: the
  coordinator recomputes it from the plan, since the first incomplete stage is always replayed
  first. The reductions already finished are kept: the recomputed output must therefore be the same,
  record for record. A task reads the entries of a map partition in the order of
  their keys, the same on each copy; the round-robin distribution (`repartition`, `union`), which sends
  each element to the bucket of its rank, thus sends each element to the same bucket. A task receives
  only the `fromCollection` slices of its partitions. `ReleaseJob` releases the outputs of a finished job; a sweep every
  10 s releases those of the jobs that no longer run.
- **Sorted shuffle, spill to disk.** `Node` uses a `SortedShuffleStore`: a writer keeps
  its records in memory; when the budget of the node (`DatasetOptions.SHUFFLE_MEMORY`: buffers of the writers
  and outputs kept in memory) is exceeded, it sorts its buffer (reduce partition, then key as
  unsigned bytes) and writes it to a run file. At `commit`, an output that fits stays in
  memory. Otherwise, each task merges the consecutive runs in groups of 32 at most, in several
  passes if needed. It keeps a 64 KiB buffer and one record per reader, then closes
  the readers and deletes the runs of the group. The last pass produces one file per output (one block
  per partition, index of the offsets in memory). Each block is sorted by key, equal keys in
  write order. `records` merges the blocks with cursors (`BlockRecords`, one range of each block at
  a time; for equal keys, in the given order) and returns a `SortedRecords`: `StagePipeline` then combines one key at a time
  (`reduceByKey`, `groupByKey`, merge join) instead of grouping everything in a table. An unreadable file makes the output
  lost: `read` answers `null`, the reducer returns `FetchFailed` and the lineage recomputes it. The
  map-side pre-aggregation of `reduceByKey` keeps at most 100,000 keys, then sends what it holds.
- **Speculative execution.** A round no longer waits for all its tasks at once: the coordinator
  takes the answers as they come. When `speculationQuantile` (75%) of its partitions are
  done, a task that has been running for more than `speculationMultiplier` (1.5) times the median duration of the
  finished tasks, and more than `speculationMinDelay` (1 s), is started once more on the least loaded data
  member of the round, under a new attempt (`Speculation`, a pure function; the waits
  go through the `Scheduler`). The first answer of a partition wins, as always; the round
  ends when everything it sent is done and cancels what still runs (interruption, the output
  in progress is abandoned). An output already committed by the loser is never read (its attempt
  is not in the state): when its answer arrives after the winner's, the coordinator has it
  released at once (`ReleaseOutput` to the member that keeps it); a task canceled before it answered keeps
  its output until `ReleaseJob`. The `sideData` kept are those of the winner:
  accumulators count once. A stage that reads a map is not copied (only the primary serves).
- **Adaptive execution.** Before the first round of a stage that reads only shuffles, if the
  size of each block of each output read is known (`TaskDone.sizes`), the coordinator decides an
  `Adaptation`: the partitions are arranged by the member that keeps the most of their bytes and
  grouped in order up to `targetPartitionBytes` (bounded to keep one task per member and
  per core); the empty ones go together; a partition larger than `skewFactor` times the median and larger
  than `skewMinBytes` is cut into pieces by a hash of the key independent of that of the shuffle.
  Each group or piece is a *unit*, numbered from 0; the unit replaces the partition number
  in `done`, in the `OutputId` of its outputs and in `TaskOutcome`. The decision (group of each
  partition, pieces of each group, as variable-length integers: about one byte per partition, neither
  size nor member) is added at the end of `JobState` (`adaptations`, read by `Wire.appended`) **before**
  any task of the stage is sent: a member that takes over follows it; a job taken over before it, without the sizes,
  runs as planned. A `TaskSpec` carries the description of its units at the end of its body; the task
  reads the blocks of all the partitions of the unit and merges them (`ShuffleStore.records`), and a
  piece filters its keys (`Pieces`, which keeps the order of a `SortedRecords`). All the values of a
  key are in the same unit: reductions, groups and joins stay exact. A unit is placed
  like its first partition by the `TaskPlacement` of the node; the pieces of a partition go to the
  next members. `JobPlan`, its encoding and the messages do not change. Settings:
  `AdaptiveExecution` in `LegioConfig` (`LEGIO_DATASET_*` variables), read by the coordinator alone;
  counters of the coordinator: `Datasets.adaptiveStats()`.
- **Guarantees.** Each partition of the result is counted exactly once (the first answer
  of a partition wins); the functions of the application run **at least once** (a
  partition can be recomputed). The writes of `saveToMap` and `foreach` must therefore be
  idempotent. The result of a `collect` is gathered on the submitter: it must fit in its heap.
- **External sources and sinks.** The public SPI `DataSource<T, S>` lists serializable *splits*
  (`splits()`, called once by the submitter) and reads a split on a member (`read(split,
  filter, task)`); `DataSink<T>` writes a partition (`write(writeId, partition, elements, task)`),
  framed by `prepare` and `commit` on the submitter. `Datasets.read` frames each split
  (`SplitRecords`: marker, preferred members, serialized split) in a `SliceInput` of one
  record per partition; the pipeline decodes it (`StagePipeline.Splits`). `LocalityPlacement`
  places a partition on a member that its split prefers (uuid, `host:port` or host) if it is there.
  `DatasetRuntime.run` does not give a task its number: when a sink or a stored cache
  (`Storing`) needs it, `StagePlanner` adds a last `SliceInput` that carries the number of
  each partition and wraps the source in `StagePipeline.Numbered`, which reads it and puts it in
  the `Context` of the task (`Context.partition`); a single mechanism serves both, with a single slice
  when a stage stores a cache and writes to a sink. All sources are opened with this
  `Context` (including the sides of an in-place join and the lineage of a cache): an external source
  can therefore be cached, and a cache written to a sink. `JobPlan`, the
  codec and the engine do not change; the state of the job grows by the framed splits and about ten
  bytes per partition. Since a partition can run twice, a sink writes it **once**:
  a hidden temporary file renamed without replacement (CSV, Parquet), a marker row
  `(write_id, part)` in the same transaction (JDBC). `Dataset.write(id, sink)` runs the same export again: it
  requires `DataSink.repeatable()`, whose three calls resume where the previous execution stopped
  (the state is in the destination: hidden names and `_SUCCESS` for files, a tracking table in JDBC).
  Two executions must then distribute the elements in the same way. The job therefore does not read
  the caches, and `StagePlanner` numbers the stages that read only shuffles, which excludes them from
  adaptation: grouping or cutting their partitions would change the ranks of a round robin and what
  `mapPartitions` sees. `Filter` (column compared with a constant
  or with `null`, `and`, `or`, `not`, three-valued logic) is declarative: `Dataset.where` gives the source the
  conjuncts that it `accepts` (pruning of row groups by min/max and number of `null` in Parquet; in JDBC, a `WHERE`
  at least as wide, tested again by the member because the database compares by its own collations and types)
  and keeps the others as an ordinary filter. The modules `legio-dataset-csv`, `legio-dataset-jdbc` and
  `legio-dataset-parquet` (in-house Parquet reader and writer: compact Thrift, RLE/bit-packing,
  dictionary, in-house Snappy, gzip from the JDK) depend only on the core and slf4j, plus FastCSV for CSV.
  CSV and Parquet share `legio-dataset-files` (`PartFiles`: naming and commit of the files). The Parquet reader
  decodes on demand, page by page: each column read (those of `ParquetSource.columns`, plus
  those that the filter reads, removed from the rows after the test) holds one decoded page and its
  dictionary, whatever the size of the row group; the other columns are not read. It
  treats the file as untrusted input: every size read is bounded before the allocation (size
  of the file, maximum ratio of the codec, `ParquetLimits`: decoded values held at the same time by all
  the columns read, bytes of a page; two columns do not share the same bytes), and compact
  Thrift is read over 64 levels at most; a faulty file throws a
  `ParquetFormatException` (an exception of the task, which fails the job instead of passing
  the partition to another member).

**Extension points.** The next steps of the milestone plug in here without changing the design:

| Need | Interface | Contract |
|---|---|---|
| Task locality | `TaskPlacement.assign(stage, partitions, view)` | Returns `Assignment(member, partitions)` objects. `View` gives the data members, the primary of each partition, the partitions done per stage with the member that keeps each output and the size of its blocks (`TaskDone.sizes`, known only to the coordinator that received it, empty after a takeover) and the parallelism per member. A stage that reads a map must stay on the primaries. `DefaultPlacement` is the default; `Node` chooses the implementation. |
| Co-partitioning | `JobPlan.Partitioning(likeMaps, partitions)` | `likeMaps` sends a record to the partition that its key has in any map (`partitionOf`), which aligns a shuffle with the maps. The planner decides that an exchange is unnecessary; `JobPlan` and the engine do not change. |
| Sorted shuffle, spill to disk | `ShuffleStore` (`writer`, `read` of a range of a block, `records` over `BlockSource` objects, `release` of a job or of an output, `jobs`) and `ShuffleStore.Writer` (`add`, `commit`, `abort`) | An output is visible only after `commit`, which returns the size of each block; `records` reads blocks back in the given order, one range of each at a time. `Node` uses `SortedShuffleStore` (sorted, spills to disk, `records` returns `SortedRecords`); `MemoryShuffleStore` (no sort, no disk) is for the tests. |
| Accumulators | `DatasetRuntime.run(...)` returns `sideData` | Free bytes per partition, kept once per (stage, partition), those of the output that was kept, returned to the submitter in `JobResult.sideData`. An accumulator merges its values there, without double counting after a recovery. |
| Broadcast variables | Opaque pipeline, decoded by `JavaDatasetRuntime` | A shared value is written once to a reserved map and the pipeline carries only its identifier; the runtime resolves it when it decodes and keeps it per member. `internal.dataset` knows nothing about it. |
| External sources and sinks | `DataSource` (`splits`, `read`, `accepts`, `describe`) and `DataSink` (`prepare`, `write`, `commit`), package `io.fginc.legio` | Serializable, they travel in the pipeline. A split can name its preferred members. `read` receives the part of the filter that `accepts` took, and must apply it; an `AutoCloseable` iterator is closed at the end of the partition. `write` can be called several times for a partition and must keep only one; `commit` runs on the submitter once all the partitions are written. A `repeatable()` sink accepts that the whole sequence starts again with the same `writeId`. The `DataSinkContract` fixtures of `legio-dataset-client` check this. |

**Shared variables.** `Broadcast` and `Accumulator` (package `io.fginc.legio`) are serializable and
captured by the functions. `JavaDatasetRuntime` decodes each pipeline with a `resolveObject`:
a `Broadcast` receives its value from the `BroadcastStore` of the member (reserved map
`__legio.service:dataset/broadcasts`, Java serialization bytes, read once then kept in memory, the
last 64; the tasks that wait for the same value go through the `Scheduler`), an `Accumulator`
becomes a copy set to zero for this partition. The modified copies come back as `sideData`
(identifier, serialized value); `Datasets` merges them, at the end of the action, into the
accumulators that it created (weak references by identifier). No new message.

**Job tracking.** The registry provides the jobs with recovery and their current mandate.
For the other jobs, `Datasets.jobs()` (`DatasetJob`, read-only) reads the states of
`__legio.service:dataset/jobs` on all members (`Maps.entries`) and derives from them, per stage, the tasks done
(the entries of `done`, whatever their key) out of the total (partitions of the stage, or units of its
`Adaptation` if it was adapted), and how many each member did.
`JobState` carries the submitter and the submission date at the end of its encoding (`Wire.appended`: a state
without them shows its owner and an unknown date). Nothing more per task or per partition in
the state: the progress moves forward each time the coordinator writes the state, at the end of each
wave of tasks, and the running tasks are not shown. The submitter lightens the finished state that it
has read (`withoutResults`) instead of deleting it; the coordinator that took it over leaves it as it is. The
existing sweep deletes it 10 min after it ends. `legio-server` serves it as JSON (`DatasetsApi`,
operator only) and the console shows it (**Calculs** (Computations), **Exécutions** (Runs) tab). No new message.

**Cache.** `cache()` / `persist()` wraps the plan in a `DatasetPlan.Cached` node (unique
identifier); `JobPlan` and the engine do not change. The partitions are stored by `DatasetCache`
(package `io.fginc.legio.dataset.api`) in the reserved map `__legio.service:dataset/cache.<id>`: partition `p` is made of
chunks of serialized elements (256 KiB at most, to keep the messages small) and of a manifest
(execution that wrote them, number of chunks), under framed keys (`AffinityFrame`) that fall
in partition `p` of the cluster; hence at most as many partitions as the cluster. Before each
action, the submitter reads the manifests: if they are complete, `StagePlanner` reads the cache as a
`MapInput` (task `p` on the primary of `p`, in memory, source `StagePipeline.Stored`); otherwise it
plans the lineage and adds to the stage a `SliceInput` that gives each task its partition
number (`StagePipeline.Numbered`, the mechanism of external sinks, which puts it in
`Context.partition`), and the `Storing` source stores the elements as they pass (chunks then manifest, written at
`QUORUM`, or at `ONE` if the majority does not answer). The `Writer` of the pipeline carries only the identifier
of the cache; `JavaDatasetRuntime` binds it, when it decodes, to the `DatasetCache` of the member, like a `Broadcast`.
Storing never fails a job: a failed write leaves the partition without a manifest. A task that
finds a partition without a manifest or with a missing chunk throws `CacheMissingException`; the job
fails and the submitter runs it again, recomputing this cache by lineage (and storing it again).
An execution that replaces a manifest deletes the chunks of the previous one. `unpersist()` marks
the cache as removed in `__legio.service:dataset/dropped` (one day), then empties the map; the submitter stops
storing this cache. A task that was still storing a partition reads the mark after its writes and
deletes what it wrote: nothing remains, whatever the order of the two.

Messages: `FetchBlocks` (100), `Blocks` (101), `ReleaseJob` (102), `ReleaseOutput` (103), in
`DatasetMessages`.

### Streaming (milestone 6b)

A member enables [`legio-stream`](../legio-stream/README.md) with `service(Streams.SERVICE)`.
`Streams` builds a `StreamPlan`. `JavaStreamRuntime` cuts it into operators, lists
the splits of the source and opens one `StreamRuntime.Logic` per subtask. The engine
places, deploys and recovers these subtasks on the members that announce `stream@1`
and all the connectors of the plan, since each participant deserializes the whole stream.
It uses the messaging protocol of `legio-compute` without enabling the compute service.
The members that only replicate the bytes receive no barrier.

| Item | Role |
|---|---|
| `StreamService` | One per Streaming executor, with the message handlers, local subtasks, local coordinators, job scan (1 s) and sweep of the subtasks of a finished generation (3 s). |
| `StreamCoordinator` | One per job, on the member that holds its lease. Lists the splits, places (`StreamPlacement`), sends `Deploy`, follows the `Report` messages, redeploys, writes the state. |
| `KeptSplits` | The splits of the job as listed the first time, by identifier, under `splits/<id>` in `__legio.service:stream/jobs`, written before the first generation reads. At each generation, the splits are listed again (a new split is added and kept) but an already known split keeps the bytes of its first listing: a source whose start depends on the moment (`TopicStreamSource.fromNewest()` reads the next sequence of the topic when it lists) starts again at the same place, even if it is redeployed before the first checkpoint. |
| `StreamJobState` | State of the job in `__legio.service:stream/jobs` (key = identifier; plan serialized under `plan/<id>`, splits kept under `splits/<id>`): name, submitter, owner and token, lease (10 s), status, generation, restarts, parallelism, placement (uuid per subtask), splits per source subtask. A few hundred bytes, versioned encoding; every write is a compare-and-set. |
| `Subtask` | Loop of a subtask on the `Scheduler`: reads its splits or its inputs, calls the `Logic`, sends batches. |
| `Events` | Content of a batch: elements (key, time, bytes), watermark, idleness, barrier, end. |

**With CP voters.** `StreamRegistry` uses the Raft registry `legio.engines` in
the space reserved for `stream@1`. The mandate, the generation, the reference to the splits and
the last committed checkpoint are updated together by a conditional write.
A takeover changes the mandate and invalidates the incomplete checkpoint. The plans and the
splits stay in maps, under keys that include the digest of the content.
The snapshots stay in `__legio.service:stream/snapshots`. The publication
of a transactional output must match a committed checkpoint for
the generation of the subtask. The registry requires a majority of voters.

**Without CP voters.** The submitter writes the state to a map then becomes the coordinator. The coordinator renews
its lease every second (CAS on the token); a Streaming executor that sees an expired lease takes it
(CAS) and redeploys the job as a new generation. A lease is expired only if its date has passed **and**
this member has seen the state stay the same for a whole lease, on its own clock, with no gap of
more than 5 s between two reads (a pause restarts the observation): a primary that comes back from a
pause or a network partition serves its stale copy until the copies are compared, and must not take
as expired, on that copy, the lease of a coordinator that has renewed it elsewhere in the meantime. A lost
write (`Lost`) stops the coordinator without sending anything. The messages carry `(job, generation)`: a subtask or a batch of an
old generation is ignored and stopped by `Stop` or by the sweep. A subtask that fails
sends `Report(error)`; the coordinator redeploys after 1 s, and beyond 5 failures of the
application code without a stable minute between them, marks the job `FAILED`. A subtask member that leaves
the view also triggers a redeployment (without counting as a failure).

**Placement** (`StreamPlacement`, pure and tested on its own). A split keeps its source subtask from one
deployment to the next (checkpoint positions). A source subtask goes to the member that its
splits prefer (`StreamRuntime.Split.preferred`: uuid, `host:port` or host) if it is there, otherwise to
its previous member, otherwise to the least loaded one; a new split goes to a subtask on a member
that it prefers, otherwise to the subtask that has the fewest. A keyed subtask keeps its member as long as the
member stays, otherwise it goes to the least loaded one.

**Exchanges and backpressure.** A subtask sends to each downstream subtask over a channel
`(operator, index, from)`; an element goes to subtask `hash(serialized key) mod parallelism`.
The batches (256 elements or 32 KiB) carry a sequence number (put back in order on reception) and
leave only against a credit: 8 batches ahead per channel, returned by `Credit` when the receiver
has processed them. Without a credit, the sender stops reading (time counted in `backpressureMs`). A send to
the local member does not go through the transport.

**Delivery** (`StreamService.sendUntilHeard`). `Batch`, `Credit`, `Report` and `Stop` are
requests: without an answer (loss, connection closed with the send in flight, member shutting down), they
leave again after 200 ms as long as the sender needs them (subtask not stopped, generation not
closed) and the recipient is in the view; if the recipient leaves, the coordinator redeploys. The receiver
ignores a batch already received (sequence), a `Credit` carries the cumulative number of batches processed (a lost
credit is made up for by the next one; only one in flight per input), and the coordinator ignores a duplicate
`Report`. A message that can never leave (`MessageTooLarge`, refusal by the receiver) fails
the subtask with that reason.

**Time.** A source subtask holds, per split, the largest time read; its watermark is
`max − disorder − 1`, the smallest over its active splits. A split whose reads have returned
nothing for `idleTimeout` is idle and ignored: the time spent emitting or waiting for credits
does not count, otherwise a source that is only slowed down would become idle and its next elements
would arrive late. If all the splits are idle, the subtask rises to the highest of their
watermarks then sends `IDLE`. Downstream, the watermark is the smallest of its inputs that are neither idle
nor finished; if all are idle, it rises to the highest of theirs, then `IDLE` goes downstream. `WindowOperator` stores the
windows by key and by end, fires at `end − 1 ≤ watermark` and forgets the window at
`end − 1 + allowedLateness`; sessions merge as elements are added, and an element is late only
if the merged session is already forgotten. The snapshot of a `WindowOperator` carries the time reached
(watermark), set again at `restore` in event time. `ProcessOperator` holds the states
by key and the timers (event time or clock of the member).

**Checkpoints.** The source injects barriers (`Checkpoints`, provided by `Node`); a subtask
aligns its inputs, takes its `snapshot` (positions, maxima, windows, states, prepared sink
transactions) and hands it to `Checkpoints`; on completion, the sinks commit what was prepared
up to that point and the sources receive their positions (`committed`). A redeployed generation starts again from
the last completion (`restore`). `NoCheckpoints` (default): no barrier, the sinks do
`prepare` then `commit` every second and at the end, and a recovery reads the sources again from the beginning.

`StreamMessages` defines `Deploy` (130), `Stop` (131), `Batch` (132), `Credit` (133),
`Report` (134) and `Inspect` (135). If the member that watches the leases in the map
does not have the connectors of the stream, it sends `Inspect` to a compatible executor.
That executor checks the lease again before any takeover. The CP registry lets
each executor read the leases directly. Reserved map: `__legio.service:stream/jobs` (`Legio.map` refuses the prefix
`__legio.service:stream/`).

**Distributed checkpoints (exactly once).** `CheckpointService` implements `Checkpoints` on
each Streaming executor. Taking checkpoints is a setting of the job:
`StreamJobState` keeps the interval and the timeout of the member that submitted it, `Deploy.checkpointing`
passes them on, and a subtask of a job without checkpoints uses `NoCheckpoints` whatever its
member. `Checkpoints.begin(job, subtasks, interval, timeout)` receives these values.

| Item | Role |
|---|---|
| `CheckpointRecord` | Per job, in the CP registry or, without voters, in `__legio.service:stream/checkpoints`. Member that triggers, version, expected subtasks, last number used, checkpoint in progress and its date, last complete one, expected generation and generation that completed the last one. A few dozen bytes plus 8 per subtask; every write is a compare-and-set and raises the version. |
| `Trigger` | On the member that triggers: one step every `interval / 4` (20–250 ms) and at each acknowledgment: completes, abandons (timeout), triggers, broadcasts `Status`. |
| `JobView` | On each member: the last `Status` received (the highest version), from which `barrier()` answers without the network, and the `onComplete` listeners. |

- **Triggering.** The coordinator of the job (`StreamCoordinator.deploy`) calls `Checkpoints.begin(job,
  subtasks, …)` at each generation, before the subtasks restore: CAS of the record to its own
  name, checkpoint in progress abandoned, numbering continued (`lastTriggered`), never reused.
  `begin` returns the starting point (last complete checkpoint, generation that wrote it) that `Deploy` carries to
  all the subtasks: they restore exactly this checkpoint (`restore(id, start)`), even if
  one of them would read a stale copy of the record. The old trigger loses its next CAS and
  stops. At each tick, after it has renewed its lease, the coordinator checks that its member
  still triggers (`triggering`) and calls `begin` again if not. `end(job)` (end, failure, cancellation)
  stops the trigger, removes the record by compare-and-set, broadcasts `Ended` and returns the last
  complete checkpoint; `Stop(job, MAX, committed)` carries it to the subtasks, which commit what
  they had acknowledged up to that point before they abandon the rest.
- **One checkpoint.** `Status(job, owner, version, in progress, last complete, generation)` goes to the
  Streaming executors at each change and every second; the version of the record orders the statuses, whoever
  sends them. The subtask writes its state into the `SnapshotWriter` that `Checkpoints.snapshot` returns:
  it cuts the state into chunks of 256 KiB, stored as they come (eight at a time on tasks of the
  `Scheduler`, with at most one eighth of the heap waiting, beyond which the subtask waits) under
  `cp:operator:index:chunk:generation:job` in `__legio.service:stream/snapshots`. The first byte
  of a chunk says whether it is the last one, and only `SnapshotWriter.acknowledge` writes the last one: a state
  cut on the way is never acknowledged, and a chunk missing when it is read back (`SnapshotReader`, one
  chunk in memory at a time) is an error, never an end. Once all the chunks are stored,
  `Acknowledged` goes to the trigger. When all the subtasks
  of `begin` have acknowledged the checkpoint in progress: CAS `lastComplete`, `Status` broadcast, listeners
  called in order on a thread of the `Scheduler` (a skipped number = abandoned or overtaken: a sink
  commits everything it has prepared up to the announced number), states of the previous complete checkpoint deleted.
- **Cleanup.** The Streaming executors go through the keys of the states every 10 s and delete
  those that no record keeps any more (`CheckpointRecord.obsolete`: neither the last complete one nor the
  checkpoint in progress, or job finished).
- **Stale record read without CP voters.** When the compare-and-set of the trigger fails, it reads the record again:
  if it is its own record or an older version (same owner, version at most its own),
  it is a copy that is not up to date yet (a primary back from a pause serves its copy until
  the copies are compared); it tries again at the next tick instead of giving up the triggering, which
  nobody would take over as long as the job runs. A record of another owner makes it give up.
- **Fencing of generations.** A stopped subtask (`Stop`, or `Deploy` of a more recent
  generation on its member) no longer aligns or acknowledges. A `Stop` lost on its way to a member that is still
  alive (pause, network partition) lets an old subtask run until the sweep of the generations
  (3 s); `SubtaskId` carries the generation of the deployment and it is checked at each step:
  `barrier()` gives nothing to a source of a generation other than that of the last `Status`;
  an `acknowledge` from an outdated generation is thrown away on the spot, and the trigger counts only the
  acknowledgments (`Acknowledged.generation`) of the generation of `begin`; the states are stored under
  the generation that writes them and `restore` reads those of the generation that completed the checkpoint
  (`completeGeneration`), whichever one asks; a subtask commits at the
  completion of a checkpoint only if it has acknowledged it itself.
- **End of a subtask.** With checkpoints, a subtask whose splits or inputs are all
  finished fires its last windows, sends the end downstream, then commits nothing outside a checkpoint:
  it stays (`Subtask.linger`) and acknowledges each checkpoint with its final state. The first one that it
  acknowledges in this way is its final checkpoint: its sinks prepare in it what they wrote last, and
  commit it at its completion. A checkpoint already acknowledged through a barrier received before the end is not
  acknowledged a second time (its prepared transaction would be replaced). Only once this
  final checkpoint (or a later one) is complete does the subtask send `Report`: the coordinator writes
  `FINISHED` only after the final checkpoint of each subtask. A recovery before that starts again from the
  last complete one, reads the end again and prepares it again, without any part of it having been committed.
  Without checkpoints, the end does `prepare` then `commit` as before.

Messages: `Status` (140), `Acknowledged` (141), `Ended` (142), in `CheckpointMessages`. Reserved
maps: `__legio.service:stream/checkpoints`, `__legio.service:stream/snapshots`.

### Streaming (milestone 6b): sources and destinations

The connectors use only the frozen SPI `StreamSource` / `StreamSink` and the public API; no new
message, no new reserved map. A source returns stable splits (same id at each call)
and a reader that gives its position as bytes between two `poll` calls; a destination prepares then commits
in two phases, with `commit` and `abort` idempotent and replayable from the prepared bytes alone.

- **Legio topic** (`TopicStreamSource`, `TopicStreamSink`, package `io.fginc.legio`). The topic is a single
  entry of a replicated map (`BufferEntry`): one split, position = sequence of the next message (8
  bytes). Reading goes through `ReliableTopic.read(from, max)`, a `BufferRead` operation run on
  the primary, which returns only the requested messages (no subscriber cursor moved); a reader
  without a message asks again every 20 ms through the `Scheduler`, within its `maxWait`. A
  reader overtaken by the capacity jumps to the oldest message kept and logs how many it has
  lost, rather than failing in a loop. A publication is a `BufferAppend` operation on the
  primary (several messages at once with `publishAll`); the primary still rewrites the whole entry
  and replicates it. The destination publishes in batches of 256 and at each `prepare`: at least once.
  `BufferRead` and `BufferAppend` (codes 14 and 15 of `BufferCommands`) also serve `LegioQueue.offer`,
  `size` and `peek`. `BufferPoll` (code 16) removes the head of a queue on the primary
  (`LegioQueue.poll`), by cutting the stored bytes without decoding the other elements; only this
  element goes back to the client. `BufferDrain` (code 22) removes several in the same way for a batch. The cursor of a topic
  subscriber is an entry of its own (8 bytes) in the
  reserved map `__legio.service-data:collections/topics-cursors`, with the key "length of the name, name of the topic, name of
  the subscriber": `Subscription.poll` reads the cursor, reads the message at this sequence (`BufferRead`), then advances
  the cursor by compare-and-set; the topic is never rewritten by a read.
  `TopicDelivery` serves `addMessageListener`: one scheduler task per registration reads up to 32 messages,
  calls the listener, then advances the named cursor by one message, by compare-and-set, after each callback.
  If the cursor has moved, the delivery starts again from its new position. If it has disappeared with its copies, the delivery
  creates it again where it stands, at the first message read. An empty topic does not prove that it started again from zero: a
  member cut off from all the copies sees one too. The delivery, like `LocalEvents`, therefore keeps its position until the
  first message. The gap between the position and the first sequence returned gives the exact number of overwritten messages.
  The primary pushes nothing: the pause between two empty reads doubles from 100 ms to 2 s, as for `LocalEvents`.
  `OrderedCalls` (in `legio-api`) serves `publishAsync` on a member and in Nuntius: a single publication at a time per view,
  1,024 waiting messages at most, and the `CompletableFuture` objects complete on a thread other than the one that publishes.
- **Files** (`FileStreamSource`, `FileStreamSink`, package `io.fginc.legio`), through `java.nio.file`: a
  `legio:` URI (Legio files, which appear whole when they are closed and which all members see) or
  a shared disk. The source distributes the visible files over n splits by a hash of the name;
  position = current file, byte offset of the next line, names of the finished files still
  present (those that have disappeared leave it at each listing). The destination writes, per subtask, a
  hidden `.inprogress` file (rolled at `rollBytes`); `prepare` closes it (forced to disk, replicated
  for Legio) and renames it `.<length of the prefix>-<final>.pending`. The length placed at the start
  of the hidden names tells overlapping prefixes apart. `commit` publishes `<final>` by
  `ATOMIC_MOVE`. If the prepared file is missing, the target must already exist. `abort` deletes the
  prepared file. Opening a writer deletes the `.inprogress` files that its
  subtask has left, and `recover` (called once after the recovery and the commits of the restored
  checkpoint) its `.pending` files. When the job ends, the engine publishes confirmed output before
  calling `abort` for the rest. If the sweep runs before `Stop`, the CP registry retains the final
  decision. Without a registry, the member publishes the checkpoints it knows are complete and leaves
  the other files pending. It also keeps pending files if the final `commit` fails or another generation
  is to resume the job.
- **Kafka** (module `legio-stream-kafka`, only additional dependency: `kafka-clients`). One split per
  partition, one assigned consumer per reader, position = next offset; `committed` commits the
  offsets of a complete checkpoint to the group if there is one. The destination is an idempotent
  producer (`acks=all`); `prepare` waits for the acknowledgments (`flush`) and fails if a send failed. It
  is not transactional: kafka-clients does not let a new producer finish a transaction
  prepared before a shutdown. Because kafka-clients has no module name, `compileJava` and `javadoc` of the
  module pass the whole classpath as the module path.

## 10. Tests

- **Deterministic simulation**: the whole cluster runs in one JVM, in virtual time, on a single
  event loop; a seed replays a scenario step by step (failures, restarts, network partitions,
  latencies, losses, pauses, clock drift). Details below.
- **History verification**. The [failure](../legio-chaos/README.md) and
  [load](../legio-stress/README.md) benches use `History` with a single sequential writer per key.
  After convergence, they look in particular for lost acknowledged writes and read
  regressions. A write without an acknowledgment may have been applied.
- **Real tests**: a few scenarios on real sockets (`LegioClusterTest`, including multicast)
  and a Docker Compose test validate the real network stack. Network partitions there go through a decorator
  of `Transport` in the test sources (`LinkCutter`): the main code has no test hook.
- **Architecture test** (ArchUnit): checks the dependency rules of section 2 on the
  compiled classes of each module.
- **Demos** (`legio-examples`): each demo starts its nodes on real sockets, checks what
  it shows and stops; `DemosTest` runs them all, so an API that changes breaks the build.

### Simulation

What a node takes from its machine goes through interfaces; the simulation replaces them all:

| Interface | Real | Simulation |
|---|---|---|
| `spi.Clock` (`LegioConfig.clock`) | `SystemClock` | virtual time, optional offset per node |
| `spi.TransportFactory` (`LegioConfig.transportFactory`) | TCP | `SimNetwork`: latency, losses, network partitions |
| `spi.Discovery` (`LegioConfig.discovery`) | multicast, seeds | the addresses listening on the simulated network |
| `internal.time.Scheduler` (`Machine`) | `ThreadScheduler`: threads, real time | `SimScheduler`: virtual time, one task at a time |
| randomness, identifiers (`Machine.random`) | `SecureRandom` | drawn from the seed |
| disk of persistent maps (`Machine.disk`, `spi.StorageDisk`) | `FileDisk`: NIO | `SimDisk`: in memory, power cut that keeps a part, chosen by the seed, of what was not synced |

- **The testkit** lives in the test sources of `legio-core` (package `io.fginc.legio.sim`): `Simulation`
  (starts, stops, cuts, moves time forward; `Builder.node(host, settings)` gives a node a
  configuration different from the others), `SimNode`, `SimNetwork`, `SimScheduler`, `Seeds`.
  It uses internal entry points (`Node`, `Machine`, `Scheduler`) that can change in
  any version: it is not published. A `legio-testkit` module for applications will come when
  these interfaces are stable.
- **One loop, one task at a time.** Time advances only when all the tasks are waiting;
  the loop then jumps to the next event. Among the tasks ready at the same instant, the seed
  chooses. One simulated minute takes the computing time of its steps.
- **Threads as coroutines.** The 0.1 code blocks (calls to other nodes, migrations); each
  task therefore has its own thread, but only one runs at a time and it yields only in the waits
  of the `Scheduler`. Rules for the code of the nodes (Javadoc of `Scheduler`): wait only through it,
  never while holding a lock, never in a callback. A wait outside the `Scheduler` blocks the
  loop, which fails after 30 real seconds with the stack of the offending task.
- **Seeds.** The scenarios that use `Seeds.check` (or `Seeds.seeds()` when they run their
  own loop) run by default on seeds 1 to 5. The full campaign plays seeds 1 to 1,000 and
  1,000 new seeds drawn from the date. For these scenarios, `-Dlegio.sim.seeds=N` runs N of them from `-Dlegio.sim.firstSeed=F` (1 by default)
  and `-Dlegio.sim.seed=S` replays seed S. The [cases with fixed seeds or a limited number of
  attempts](../legio-core/README.md#read-the-simulation-results) remain separate. A failure gives its
  seed, the last steps of the loop and the last logs of the nodes.
- **What is deterministic**: everything that runs in the simulation, including SWIM (probes,
  suspicions, dissemination) and the migrations, as long as the waiting rule holds. A test replays two scenarios and
  compares the fingerprint of all their steps (instant, task, message and content).
- **What is not**: the TCP transport, multicast and seeds discovery (real sockets, real
  time, outside the simulation); and any hidden source of non-determinism that does not alter the fingerprint
  of the steps (it does not cover the internal state of the nodes). The coroutine threads are a bridge:
  SWIM (step 4) and the following steps are written without a blocking wait (`repeat`, `schedule`,
  futures and callbacks), and then run on the loop without a thread.

Findings of the simulation on 0.1, left to the steps that rewrite these parts:

- A lost member list (`MembersUpdate`) was never sent again. Fixed in step 4:
  SWIM dissemination and push-pull repeat each piece of news, and the scenario with losses loses
  messages from the very first one.
- Each node computes its migrations from its own sequence of views: after the return from a
  2|3 network partition with writes on both sides, a receiver could discard a copy that
  the sender had already abandoned, and writes were lost. Fixed in step 5 (`LEAVING`
  copies kept until each owner acknowledges, `SYNCING` copies that pull): the
  `PartitionEpochSimulationTest` scenario (5 nodes, 100 keys on each side, updates,
  deletions, same keys written on both sides) lost writes on 175 seeds out of 200
  before, 0 out of 200 after.
- The migration copies left one partition after another, and a new copy served what
  it had after `callTimeout / 2`. Since step 5, a `SYNCING` primary does not serve: the
  operations wait for the end of its synchronization, then retry. Default latency of the
  simulation: 0.1 to 2 ms, that of a local network.
- A silent backup delayed a call without an explicit level for `callTimeout`, and
  the caller, which had started first, sent again an operation that was already applied. The primary now waits
  only `callTimeout / 2` for its backups, and after a lost response the caller sends again only
  reads and `set`: `MapRetrySimulationTest` (frozen backup, then change of primary between
  two attempts) gave `merge(+1)` on 10 equal to 13, `putIfAbsent` returning its own value; it
  passes on 50 seeds. The `withConsistency` view contacts the backups in parallel and returns
  as soon as the threshold is reached. A transport failure on a non-repeatable write leaves its
  result unknown.

## 11. Filestore (milestone 3)

[`legio-files`](../legio-files/README.md) takes care of the paths, the versions and the
publication of contents. A storage member can replicate and migrate the entries
without the module. It keeps its `BlockStore`, and the tracking of capacity and copies.
The address `__legio.binary:<service>/<scope>/<name>` selects an encryption policy
per scope. Only the reserved name `@blocks` designates blocks. The service chooses the catalog and the names
of the other maps.

`LegioFiles.on(legio, "docs")` is a file tree stored in seven ordinary maps
(`__legio.binary:files/docs/meta`, `…/dirs`, `…/moves`, `…/contents`, `…/manifests`, `…/refs`,
`…/@blocks`): it inherits
partitioning, backup copies and recovery after a failure without any network code of its own.

Each file and each directory is a **node** with a random identifier; the root is called
`root`. Names are never keys: they live in the values.

- **meta**: node → size, dates, and for a file the identifier of its content and the number of
  blocks; `touched`, the date of creation or of the last move, is used by the cleanup.
- **dirs**: directory → its children, name → node (`DirectoryRecord`). This is the **index** of the directory:
  listing it means reading this entry; creating, deleting or renaming in it is a compare-and-set on
  the entry, so two writers of the same directory never lose each other's name.
- **moves**: move in progress → `PREPARED`, `COMMITTED` or `ABORTED`, and the two names affected
  (`MoveRecord`); plus the lock for directory moves (key `lock`, 30 s lease).
- **manifests**: `<content>:<n>` → key of block `n` of the content in **blocks**.
- **refs**: digest of a block → `BlockRef`: current generation, bytes stored or not,
  dead generations to delete, contents that use it (with the date they arrived).
- **blocks**: `<digest>:<generation>` → at most 4 MiB. Streams hold only one block in memory. The
  bytes go to the `BlockStore` of the node (memory or disk, see below), and the map keeps a
  reference.
- **contents**: content → state (`WRITING`, `LIVE`, `RETIRED`), nodes that designate it, leases of the
  readers.

**Paths.** A path is resolved from the root, one index per level (`Namespace`). No cache:
a name that is read is always the one of the moment.

**Name invariant.** A node exists exactly when the index of its parent names it. Creating writes
the node, then adds the name; deleting removes the name, then the node; a directory is first
**closed** (empty, no more children accepted) then removed. Listing therefore never shows a name that does not
resolve, and a failure between two steps leaves only a node that nobody can reach.

**Atomic write.** A writer stores its blocks under a new content identifier, sets the
content to `LIVE`, then replaces the entry of the path in one atomic operation (`ReplaceIf` on the
primary): the file shows the old content or the new one, never a mix. Two writers of the
same path both succeed; the last exchange wins and the other content is released.

**Confirmed copies.** The blocks, manifests, content and names of an upload are written at `AVAILABLE`
(`TreeMaps.confirmed`): the upload succeeds only if each one is on all the possible copies, or
on `LEGIO_FILES_MIN_COPIES` copies if it is set (`MapService.availableCopies`, for the maps
`__legio.binary:files/<tree>/…`). The primary still waits for each copy, at most `callTimeout / 2`, before it
settles for this number. An unconfirmed write may be applied on the primary: the writer
undoes it (block released, old entry or old name put back), and the new content may have been visible
in the meantime. If a failure also makes it impossible to know which of the two is in place
(`UnsettledException`), the upload fails without releasing the content, which a path may still
designate. Moves and deletions keep the default replication.

**Missing copies.** An `ACTIVE` copy may lack a block: no room, or a backup
write that never arrived. Every 2 s, `BlockCopies` compares on each primary its number of blocks
per partition with that of each backup copy (`BlockCountsQuery`). The store keeps these numbers:
no block is read, and a node without blocks sends nothing. The primary counts its own before it
asks, and keeps only the smallest gap of two rounds in a row: an upload or a deletion in
progress raises no alert. A silent copy is not counted (its partition is already at risk); with too few
members, all the blocks are. The total goes into `StorageReport`, and `ClusterInfoCollector` switches
to `AT_RISK` if it is not zero. Numbers are compared, not digests: an extra block on a
copy hides one that is missing in the same partition, and different blocks missing from two copies
count only once. The number is therefore a minimum.

**Pinned readers.** A reader takes a lease (2 min, renewed at each block read) on a `LIVE`
content before the first block. A content that no path refers to any more becomes `RETIRED`; its blocks
go away as soon as no lease is valid, at the latest when the last reader closes. The updates
of a content record are sets (paths, readers): an operation replayed
after a lost answer changes nothing.

**Atomic moves.** Within one directory, a rename is a compare-and-set on its
index. Between two directories: (1) a `PREPARED` `MoveRecord` is created, the moved node is
"touched"; (2) the source name is marked "leaving" and the target name "arriving" (with what it
replaces); (3) a compare-and-set `PREPARED` → `COMMITTED` on the record **is** the move;
(4) the marks are erased, the record deleted. A reader that meets a mark reads the record:
before point (3) it sees the source, after it, the target, never both nor neither. A missing record
with a mark present means "never committed" (a record goes away only after its marks). Only
names change: a moved directory keeps its identifier, everything it contains follows without being
rewritten, no block is copied. An operation that finds a move in its way finishes it
if it is committed, cancels it otherwise, then starts over. Moves of **directories** between two
directories take the lock of the tree and check, while holding the lock, that the target is not
under the source: two crossed moves cannot put two directories inside each other.
The holder of the lock is the identifier of the move prepared before the lock is taken.
Before it releases an expired lease, the successor finishes the committed move or cancels the one
that was still waiting for its commit. An old holder that resumes after a pause can
therefore no longer commit its move on the basis of an outdated check.

**Lost answers.** A compare-and-set whose primary dies after applying it is replayed by
the data layer on the new primary, where it fails against its own write. The loops of
`TreeMaps` and `Namespace` then read the entry again: if it is exactly what they were writing,
the write is done.

**Deduplication.** A block is named by the SHA-256 of its bytes (`FileTreeConfig.deduplicated`,
true by default for an unencrypted tree): files, versions and positions that carry the
same bytes share a single stored block, within one tree only. Without
deduplication, the module adds the SHA-256 of `<content>:<n>` to that of the bytes.
Each position stays distinct and the reader can verify the content in both modes.
To write block `n` of a content: (1) add the content to the
holders of `refs[h]` (compare-and-set; the record is created if it is missing); (2) if the
current generation `g` is not stored yet, write `h:g` to **blocks** then mark `g` as
stored, otherwise send nothing; (3) write `<content>:<n>` → `h:g` to **manifests**. Two
writers of the same block can both write it: same bytes, same key. To release a content:
for each entry of its manifest (from the last to the first), remove the content from the
holders, then the entry. When the last holder leaves, generation `g` is **retired in the
same compare-and-set**: `g` goes to the list of dead generations and the current generation
becomes `g+1`, not stored. A writer that arrives afterwards writes `h:g+1`: the deletion of `h:g`
(on all copies, `ALL`) can therefore never take away bytes that a new holder
depends on, whatever the interleaving. The record goes away when it has neither a holder nor a
dead generation left. The updates are sets: replayed after a lost answer, they
change nothing.

**Statistics.** `FileTree.stats()` reads **refs** on all members (`Maps.entries`, like
`sweep()`) and counts **manifests** (`Maps.size`): block positions, stored blocks (current
generation marked as stored), shared blocks (more than one holder), dead generations. Nothing new on
the network. What each member keeps comes from the storage report already requested by
`clusterInfo()` (`StorageReport`, per map): `ClusterInfoCollector` adds up the
`…/@blocks` maps of each member in `MemberInfo.Storage.blocks()` and `blockBytes()`, without changing
any message. The statistics of a tree have no local version: the references
of a block live on the primary of its digest, so a share per member would make no sense.

**Cleanup.** Deletion, replacement and abandonment release the blocks right away, each block
on all its copies at once (`ALL`: the primary first takes the block back from a copy if it has
lost its own); if a copy does not answer, the generation stays dead in its `BlockRef` and a
later `sweep()` deletes it, so that no copy survives the deletion. `sweep()`
also goes through **refs** and **manifests**: a holder that arrived more than `staleAfter` ago and whose
content no longer exists (a writer that died between step (1) and its manifest), a manifest entry
of a content that has disappeared, dead generations left by a deleter that died. What a failure
leaves is picked up by `sweep()`, to run from time to time: moves that have not progressed for
`staleAfter` finished or canceled, expired lock removed, directories closed by a dead deletion
reopened, nodes that no name reaches any more (and not touched for `staleAfter`) deleted,
then, as before, dead writers, contents that no node designates any more, dead readers. The candidate
nodes come from a scan of the maps; they are confirmed by a walk of the tree from the
root, index by index, while holding the lock: a scan can miss a partition that changes
primary, a walk cannot.

**Limits.** Each creation or deletion rewrites the whole index of its directory, and each
resolution reads the index of each directory on the way: the cost is proportional to the size of the
directories traversed. On 3 local nodes, 100,000 files in 1,000 directories: listing 100
files 0.47 ms (47 ms before, by going through `meta`), `attributes` at depth 2 0.34 ms (0.08 ms
before, one read per path), creation 4,100 files/s (10,100 before). Beyond a few
tens of thousands of entries per directory, subdirectories are better.

**Blocks on disk.** `internal.store.BlockPartitionStore` wraps the `PartitionStore` of the node:
for the maps `__legio.binary:<service>/<scope>/@blocks`, the entry keeps its version (timestamp, author) and a
37-byte reference (tag, length, SHA-256); the bytes go to the `spi.BlockStore`,
under an identifier derived from the map name and the key, with a header that repeats map, key, version
and digest. The rest of the node sees ordinary entries: `get` and the scans read the
bytes back, replication, migration, transfer (`HandOff`) and `SYNCING` have no code of their own for
blocks, and a block follows its partition. Only the scans that judge versions
(`forEachVersion`: expiration, statistics, comparison of the copies) read nothing back.

- `MemoryBlockStore` (default): the heap, at most half of it by default. `DiskBlockStore` from `legio-persistence`
  (`LEGIO_FILES_STORE=disk`): `<data dir>/blocks/<partition>/<id>`, format `LGBK | version | header | data | CRC-32C`,
  written to `<id>.tmp`, synced, renamed, directory synced; locked folder;
  size limit; `alive` file dated every 10 s.
- **Refused write** (disk full, limit): the store throws an `IOException`, the primary
  answers `Refused`, the caller fails without trying again elsewhere, the writer abandons its content. A
  backup copy that refuses fails a file upload (`AVAILABLE`); without an explicit level,
  it counts as an unreachable copy (hint); an incoming copy
  (`SYNCING`) skips the entry, which the comparison of the copies will try again.
  `Refused` (type 68) goes only to a caller that can read it (`MapRequest.readsRefused`); any other
  caller receives `Failure` with the same reason and treats it as a failure of the primary (it
  retries until `operationTimeout`, then fails and quotes the refusal). In a batch (`BatchRequest`), a refused key counts as
  `UNAVAILABLE`.
- **Unreadable block** (wrong CRC, truncated or missing file): the store puts the file in
  `corrupt/`, `BlockPartitionStore` reports it and forgets the entry, as if it had never been stored. Reading
  a file then reads the block again at `ALL` then `QUORUM` (read repair); the
  periodic comparison of the copies also copies it back, since the entry is missing. `BlockScrub` rereads
  `LEGIO_FILES_SCRUB_RATE` bytes per second in the background, with one partition lock per block,
  to find the copies that nobody reads.
- **Restart**: `recover` reads the headers again (without the data) and recreates the entries before
  the node joins the cluster. The node throws its blocks away if it stayed stopped for longer than
  `tombstoneTtl` according to the `alive` file: the other members may have purged the
  tombstones that would win over them. `discardBlocks` empties only the block store and the
  block maps: the journal of the persistent maps, read back just before, is not touched.
- **Recovery of files in V1.** The internal maps of the tree (`meta`, `dirs`, `moves`,
  `contents`) stay in memory, even with `persistentMaps("*")`. When a member restarts,
  the copies of this metadata that stayed on the other members make it possible to find the files again.
  After a full shutdown, the blocks may still be present on disk without the cluster
  being able to attach them to their paths. `LegioFilesOnDiskTest` checks separately the recovery of the
  application maps, the presence of the blocks and the access to the file on two restarted members.
- **Limits**: a migration (`Pull`, `HandOff`) transfers the copy of a partition in chunks
  of 1 MiB (see "Chunked transfers"); a cluster backup (`backupCopy`) and its restore still hold
  the whole partition in memory: you then need a heap that can contain the largest partition
  (files / 271 × copies).
  A restarted node still receives the full copies of the others (without writing them to disk again).

**`java.nio.file`.** `LegioFileSystemProvider` (scheme `legio:`) is declared in the `module-info` and
`META-INF/services` of `legio-files`. Each member that enables `LegioFiles.SERVICE` attaches its file system to the instance
installed by the JDK, under the name of its cluster; the shutdown detaches it, and a stopped node is forgotten at the next
read. `legio://<cluster>/<tree>/<path>` names the cluster; `legio:/<tree>/<path>` designates the
only cluster with an open file system in the JVM. If the JDK does not load the provider (child class
loader), `LegioFiles.on(legio, "docs").path("a.pdf")` and `LegioFiles.fileSystem(legio)` still work.

## 12. Client-side encryption

An encrypted map (`MapConfig.encrypted`) or file tree (`FileTreeConfig.encrypted`) is encrypted
end to end: only the JVM that reads or writes has the keys (`spi.KeyProvider`); the nodes store,
copy and transfer sealed bytes like any others, without knowing anything about the encryption.

- **Where.** `internal.crypto.EncryptedMaps` is a `Maps` that `Node` places in front of the one of `data`
  when the configuration has a `KeyProvider`. `LegioMap` and the adapter of `legio-files` go through it without
  knowing it. Once per map, it asks for its `Protection` (`NONE`, `VALUES`, `KEYS_AND_VALUES`), given
  by `MapConfig`, or by the `FileTreeConfig` of the tree for its seven maps. In an
  encrypted tree, the keys are random identifiers (nodes, contents, moves)
  protected by HMAC; names and paths are only in sealed values (index, `MoveRecord`).
- **Key sources.** `spi.KeyProvider.Sources` delegates to `legio-crypto` the reading of
  the environment and of the PKCS12 stores of the application, and the construction of the keys.
  The TLS transport uses its own stores.
- **Provider.** `spi.ValueCipherProvider` loads `legio-crypto` as soon as the JVM declares
  a key provider. `Codec.entries` associates each encrypted map with its data and
  event format. `Binding` reuses the same stored key during an operation.
  The core provides the affinity framing of the serializer and the randomness source of the node.
  It keeps the calls to `Maps.readPrimary` and the conditional mutations, because
  they must target the primary, respect the consistency level and keep the TTL
  without exposing the data layer to the module. A storage member without keys loads
  no encryption engine.
- **Format** (`MapCipher`): `version (62) | flags | length of the identifier | key
  identifier | nonce (12 random bytes) | AES-256-GCM ciphertext | tag (16 bytes)`. Flag 1: the stored
  key is an HMAC; a reader without the keys (web console) then shows it in hexadecimal without
  trying to decode it. Associated data: header, name
  of the map, stored key; a value moved to another key or another map, or a modified
  header, does not open. 62 is a type identifier that `DefaultSerializer` reserves and refuses
  with a clear message: a JVM without the setting that reads an encrypted value is told so.
- **Map keys**: HMAC-SHA256(length and name of the map, key), 32 bytes, deterministic; the original
  key is in the sealed plaintext (`varint length | key | value`). `entries` returns the real
  keys; `localKeys` is refused (the node has only HMACs). An affinity key keeps a header
  (section 5) in front of its HMAC, with the first 4 bytes of HMAC(-1 | plain hash) as its hash:
  the same in all the maps, so keys with equal affinities stay together across encrypted
  maps, without the members seeing the affinity or its plain hash (they see only which
  entries share it). A negative name length separates this input from those of the keys.
- **Operations.** Simple reads and writes seal and open around the same
  `MapOperation`. `ReplaceIf` and `RemoveIf` compare plaintext values, which the primary cannot
  do: `EncryptedMaps` reads the value (`Get`), opens it, compares, then sends `ReplaceIf` /
  `RemoveIf` with **the sealed bytes it read** as the expected value; if another write went through
  in the meantime, it reads again. A `false` is returned only after a read that saw the key absent or
  another value: same atomicity as the plaintext versions, one more round trip.
- **Compute.** Since the nodes do not have the key, `ClusterExecutor.aggregate`, `submitToKeyOwner` and
  `TaskContext.map` refuse an encrypted map (`Node.encrypted`), before anything is sent; so do the
  entry processors on the primary (`executeOnKey` and its variants, refused by `EncryptedMaps`) and
  the queries (`Maps.query`, refused by `EncryptedMaps`; `MapConfig` refuses an index on an encrypted
  map).
- **Listeners.** The events arrive sealed in the JVM of the listener.
  When `Entries.protectsKeys()` is true, `EncryptedMaps.subscribe` asks for the values
  even for a subscription to the keys only. `legio-crypto` finds the key in the new
  value, or in the old one after a deletion. The module returns only the
  data that the listener asked for.
- **Nonces**: drawn from the randomness of the `Machine` (`SecureRandom` for real, the seed in simulation, which
  therefore stays deterministic).
- **Rotation**: each value carries the identifier of its key; the current key is used for writes.
  The HMAC key does not rotate (it determines the stored keys).

Later: encryption at rest by the nodes (option B, with persistence), background re-encryption
of the values of an old key, rotation of the HMAC key (rewriting of all the keys).

## 13. Distributed structures (milestone 2b)

[`legio-collections`](../legio-collections/README.md) provides `MemberStructures` through
`ServiceLoader`. The provider plugs `Replicas` into the `PeerReplication` channel
of the member. The channel transports the bytes and checks admission. The module
chooses the merge, the split into batches and the repairs. The first access
to a structure with a local copy, or the first batch received, starts the synchronization.
Partitioned maps, queues and topics start no periodic exchange
of this kind.

`Replicas` sends the changes to the other members, including the lite members
(message 58). The merge is idempotent and independent of the order of arrival.

An incarnation is here a process: the UUID of the member followed by a number drawn at random at
each start. A member restarted under the same identifier (`node.id`) therefore writes beside
what its previous processes wrote, never over it, whatever its clock.

- A map key keeps the last version according to the hybrid clock, then the incarnation.
- A counter keeps the signed total of each incarnation. Only that incarnation
  changes its contribution. The sum takes the most recent version of each one; the total
  of a stopped process stays counted.
- A set keeps the last addition per element and incarnation. A removal invalidates
  the versions observed and wins at an equal version. A concurrent addition stays visible.

**Time to live of a map entry** (`Registers`). The write carries an absolute deadline, the physical
part of its HLC plus the TTL, as for a partitioned map. The deadline is part of the version, and
each member compares it with its own clock. Expiration is not a write: the value becomes
the marker of its own version, without a change of date, so any more recent rewrite wins and
any older version loses. Each version with a deadline and each deletion also carries `hiddenUntil`, the
latest deadline of the versions that it replaced, infinite as soon as one of them had none.
The merge keeps the greatest version and the greatest `hiddenUntil`, even when the received version loses:
the result does not depend on the order of arrival. A version whose deadline has passed can no longer show itself
anywhere; its marker is now useful only against the versions that it hides. The marker therefore goes 10 minutes
after `hiddenUntil` and its own deadline, and stays forever if a permanent value existed underneath.
This delay is a constant and not `tombstoneTtl`, because the members must count the same markers.

A purge every second, started by the first deadline written or received, takes the entries that are due from an index sorted by
date, 1,000 each time it takes the lock. Each expiration goes through it only once per member, with the last visible value.
The hashes exchanged do not distinguish an expired value from its marker. They exclude the markers out of date at
the time of the sender, which is sent with them, and each member keeps these markers one minute longer: clocks or
purges that are out of step cause nothing to be sent again.

**Listeners** (`Registers.Changes`, `LocalListener`). A write, a merge and an expiration compare what the key
shows before and after, under the lock of the structure, and announce only the differences in bytes. A value that is expired and
not purged yet is first announced as expired. Each listener has a queue of 10,000 changes and 64 MiB, filled under the lock
and therefore in the order of the copy, and a task that drains it. Decoding and the predicate run in this task. When the queue is full, the
listener counts what is set aside until the queue is drained, then receives `lost`: the loss is always at its place in the sequence. No message is added.

A queue is a map entry: its listener (`QueueEvents`) subscribes to this key in the [stream of map events](#map-events-listeners)
with `ServiceMaps.listenData` and compares the sequences of the elements before and after. `EntryCommand.change` reduces
what the primary sends to the elements concerned only. A primary of the previous generation sends the whole queue,
which the subscriber compares in the same way.

Each named structure has its own lock and its index (key, then incarnation): an
operation costs what its structure contains, never what the others contain. Each
structure also keeps a 64-bit hash per 64th of its keys, the sum of the hashes of
its versions, updated at each write. At each `syncInterval`, a member sends the
others these hashes (message 179), sorted by name then by part: each message covers a
range of parts, and a part of the range that it does not list is empty on the sender. The
recipient pushes to the sender its content of the parts that it holds differently, including those
that the sender does not have, then answers with the list of the listed parts that differ; the sender in turn
pushes its content of these parts to it. A lost change therefore comes back as soon as either
member sends its hashes, whichever it is. A cluster that agrees exchanges only
hashes; a new member receives everything at the first exchange. When it
leaves, a member pushes its whole state once more and waits for each acknowledgment.

The primary decodes the command through the local provider `EntryCommand.Provider`.
It checks the data space of the service, then applies the command under the lock.
The core keeps control of admission, the version, the replication of the partitions and the
decision to replay a read. A read command cannot produce
a write. The module interprets the capacity, the sequences and the overwrites.

`ReplicatedBuffer` encodes each queue or topic in an entry of the reserved maps
`__legio.service-data:collections/queues` and `__legio.service-data:collections/topics`, and the cursors of the subscribers in `__legio.service-data:collections/topics-cursors`.
Adding, reading and removing the head run on the primary (`BufferAppend`, `BufferRead`,
`BufferPoll`, `BufferDrain`): only the elements concerned travel between client and primary. An addition or a
removal still rewrites the whole entry on the primary and replicates it to its backups, once per operation and
not per element; moving a cursor forward writes only its 8 bytes. The rarer removals (an element in the middle through the iterator) read
the entry again and replace it if it has not changed; after a conflict, the client reads again. After a
lost response, it reports an uncertain outcome to avoid replaying the removal. A network partition can create two primaries, as for the other maps.

`LegioQueue.drainTo` and `clear` remove in batches of at most 128 elements and 1 MiB (`BufferDrain`), `addAll` adds in batches of the same size
(`BufferAppend`). The limit bounds what a lost response takes with it and the time spent under the partition lock. The response carries the bounds of the queue after the
removal, which avoids a last call on an empty queue. A batch is never replayed. A typed view first reads the head without removing it (`peek`, a read, which can be replayed), checks the
elements, then removes those whose sequences follow one another from the first one checked: neither another reader nor a removal in the middle can make it take an
element that it has not seen. `BufferPoll` and `BufferDrain` cut the entry with the same method, `BufferEntry.take`. A primary of the previous version does not know code 22:
it answers with an error without removing anything, and the caller receives an `UnknownOutcomeException`.

`MultiMap` stores the values of a key in an entry of the reserved map
`__legio.service-data:collections/multimaps`, shared by all the multimaps. The key of the entry is the length of the name
of the multimap, this name, then the key. Its value is the number of values, then the length and the UTF-8
bytes of each one, in the order in which they were added. The commands `Add`, `Remove`, `RemoveAll`, `Values` and `Count`
(types 17 to 21) run on the primary and compare bytes: the module deserializes no object.
A command can delete its entry with `EntryCommand.Outcome.removal`: removing the last value leaves the same
tombstone as the removal of a map key. `Add` and `Remove` go through the whole entry, rewrite it and replicate it.

`RingBuffer` reuses the entry of a topic (`BufferEntry`: capacity, next sequence, elements with their own) in the reserved map
`__legio.service-data:collections/rings`, preceded by two fields. The term designates the primary of the last addition: the UUID of the
member and the epoch of the partition, given to the command by `EntryCommand.Primary`. The edge is the position that follows the last element overwritten.
`RingCommands.Add` (type 30) continues the numbering as long as the term is the same. Otherwise the sequence starts again from the hybrid
clock, at an offset derived from the term, if that is greater: a primary that is behind or that started again from nothing gives
no number twice. `RingCommands.Read` (type 31) accepts the sequence of an element, the position that follows an element, and the edge. Any other position
is a gap, which the caller receives as a `SequenceGoneException`. A run also stops after the last of the 65,536 numbers of a
millisecond, which keeps the numbers behind the clock. The offset can make it start close to this last number: it then counts only
a few elements, and so does the next one as long as the term is the same. A read that waits reads the primary again every 10 to 200 ms.
A topic keeps its own rule: after the loss of all the copies, its sequences start again from zero.

`SharedList` stores each list in an entry of the reserved map `__legio.service-data:collections/lists`: the order, the term of
the last write, the number of elements, then the length and the UTF-8 bytes of each one. `ListCommands.Insert`, `Set`, `Remove`
and `Read` (types 40 to 43) run on the primary. A write copies the bytes around the element concerned, without decoding
the others. The order is a number that names an arrangement of the elements. It is derived from the hybrid clock and the term, and changes at
creation, at an insertion before the end, at a removal and at the first write of another term. An addition at the end and a
replacement keep it. The cursor of a traversal carries the next index and the order: `Read` refuses a page if the order has changed,
or if the list has become shorter than the index, which happens when a primary that is behind has not written anything yet.

The console passes the cluster report to `CollectionCounts.from`. The module counts
the entries of the two storage maps and excludes the cursors. The display therefore
does not depend on the internal names of the maps.

`nextId()` concatenates in hexadecimal the hybrid clock and the UUID of the incarnation of the member.

## 14. Transport security

Traffic between nodes is protected **under** the `Transport`, never in the layers: `Messenger` and
the messages do not know whether the bytes go through TLS. The simulation has no network to protect
and ignores security; it replays the same scenarios as before.

- **Contract.** `spi.TransportSecurity(SSLContext tls, boolean verifyHostname, SecretKey
  clusterSecret)` reaches each `TransportFactory` in `Settings.security()` (`NONE` by default).
  A transport that cannot apply it must refuse to open, never ignore it. `Node`
  builds it from `LegioConfig.tls()` (`TlsConfig`: PKCS12 stores or PEM files, `ca` or
  `hostname` verification) and `LegioConfig.clusterSecret()` (HMAC-SHA256 key).
- **Certificates renewed while running** (`internal.net.LiveTls`, `internal.node.NodeTls`). The `SSLContext`
  of the contract is a facade: each socket factory or engine requested comes from the current JSSE context, which a
  reload replaces in one piece (key, chain, authorities). The new context starts without a TLS session: nothing that
  the old one had accepted is carried over. The facade serves `PeerHandshake`, a custom `TransportFactory`
  and `HttpsServer` (`LegioNode.followTls`) without any change to them.
    - `TlsConfig.load` reads all the files twice in a row and accepts only two identical reads: never a
      mix of two versions, even behind a symbolic link that is swapped. It also requires, startup included, that each
      certificate matches its key (trial signature). At a reload, `TlsMaterial.check` also requires
      certificates that are valid and accepted by the trust store beside them. A refusal leaves everything in place and is logged only if its reason changes.
    - **PEM.** The member gives `spi.PemProvider` the bytes of the stable read. The provider
      of `legio-pem` converts them into an in-memory `KeyStore`. Verification and renewal
      are shared with PKCS12. The JDK reads only PKCS#8: a PKCS#1 or SEC 1 key is wrapped with the algorithm and the curve of the
      public key of the certificate. The errors name the file and the problem, without any content or original exception.
    - `NodeTls` schedules one task per set of stores, none without TLS. The content is compared, without watching
      the file system.
    - **Open links.** Only the calling side can replace a link without loss, since the requests
      leave only from it. `TcpTransport.renewLinks` opens the new one, publishes it, then retires the old one, which
      closes when its table of pending requests is empty. A request registers in the table before it reads
      `retired`, and the retirement does the reverse: either the retirement sees the request and waits for its response, or the request sees the retirement and leaves
      on the new link, without having been written. The caller does not know when its peer has reloaded: any TLS link more than one hour old (`LINK_AGE`) is
      therefore renewed, which bounds the lifetime of an old certificate without a new message between members. A link that the
      peer refuses to renew stays open: cutting a healthy link because of a badly ordered rotation would isolate members.
- **[Trusted Nodes](guides/trusted-nodes.md)** is an optional mode of the built-in TCP transport.
  The CLI and the `legio-console --trust-admin` process share a locked local registry,
  replaced atomically. The HTTPS certificate of the authority, sent with the invitation, is distinct
  from the CA that signs the mTLS certificates of the members. The candidate creates its own key. The approval
  binds a request fingerprint to the address set by the administrator. The signing key never reaches
  the cluster. Only a managed profile requires `spi.PeerDirectoryProvider`. From the configuration phase on,
  `legio-trust` reads and validates `node.properties` and gives the member the paths of the stores.
  The member enforces mTLS, the verification of the host name and the approved certificate.
  An individual capability lets the `PeerDirectory` of `legio-trust` renew the list
  of admitted certificates. The validity period of ten seconds is measured on the monotonic clock
  from the start of the request. Each end checks the fingerprint of its peer after the
  handshake, including on a resumed TLS session, then during the exchanges. The renewal
  also closes the connections that have become forbidden. This authorization covers the TCP links.
  Discovery, local execution and the security of the HTTP API remain separate.
- **Handshake** (`internal.net.PeerHandshake`, once per TCP connection, before any frame):
    1. with TLS, TLS 1.3 only, client certificate required, name verification on the calling side in
       `hostname` mode. The accepting side reads the first byte: a TLS record (`0x16`) goes to
       `SSLSocket` (the byte read is given back to it); a Legio hello in clear receives a refusal in clear
       ("TLS required") that the caller can explain; a node without TLS that receives `0x16` refuses.
    2. Legio hello: `int "LGIO" | cluster protocol | flags | nonce of 32 bytes`; the response gives a
       status (OK, TLS required, secret required, no secret here, version), then, with a secret, the nonce
       of the acceptor and its proof; the caller checks it and sends its own, and the acceptor returns a verdict.
       Proof = HMAC(secret, label of the side, caller nonce, acceptor nonce): nothing can be replayed on
       another connection, nothing can be sent back to its author. Comparisons in constant time.

    Each read of the handshake is bounded by the `connectTimeout`; the handshake runs on its own
    virtual thread, never on the accept loop. The reads are not buffered: no
    byte of the first frame is consumed.

- **Acceptance** (`internal.net.Acceptor`). An accepted connection has three times the `connectTimeout` for its
  whole handshake (TLS, hello, proof). At most 1,024 are in progress at once, 512 of them per address: beyond that, the
  oldest is closed, and the connection that arrives keeps its chance. A failed `accept()` is retried
  after a pause that doubles, from 10 ms to 1 s. These warnings are logged at most once per minute.
- **Refusals.** `HandshakeException` carries a `Reason`; `TcpTransport` logs a refusal as a
  warning the first time per (reason, peer) pair, then at debug level: a badly configured node
  that tries again at each synchronization does not fill the logs.
- **Multicast.** With a secret, each announcement ends with its HMAC tag (base64). An announcement without a
  valid tag is ignored (logged once); a copied announcement only causes a call to the announced
  address, where the handshake refuses anyone who does not have the secret.
- **Without TLS**, the secret authenticates the opening of the connection but does not protect the frames
  that follow (no encryption, no integrity): an intermediary can inject frames, and therefore code.
  Warning at startup.
- **Closed by default** (`internal.node.NetworkExposure`, built-in TCP transport only). A member
  executes the code of the others (tasks, entry processors, applications): without a secret or TLS, being reachable
  amounts to executing anyone's code. Without a secret or TLS, the default listen address is
  `127.0.0.1` and the announced address follows; a listen, announced or seed address outside the
  loopback interface makes the constructor of `Node` fail (`LegioException`), except with `LegioConfig.insecure()`,
  which leaves only a warning. A node announced on the loopback interface sends its multicast announcements
  with a TTL of 0 (they do not leave the machine) and ignores those from non-local addresses.
- **Java deserialization** (`internal.serial.SerialFilter`, one `ObjectInputFilter` per node,
  built from `LegioConfig.javaSerializationAllow()` and the registered types): set on each
  stream of `JavaSerialization` (values) and of `TaskCodec` (tasks, mappers, entry processors, queries,
  dataset and stream plans, broadcasts, exceptions sent back). Allowlist: exported packages
  of `java.base`, `io.fginc.legio.**`, classes defined by the loader of a deployed
  application (the exact class that an `spi.DeploymentTrust` names), registered types, configured patterns; the JVM filter, if any, is
  merged (a refusal wins). A refused class throws the exception when its descriptor is read,
  before any instantiation; the message names the class.
- **Tasks**: `ComputeService` refuses (`TaskAnswer.refused("not a member")`) a request whose
  declared caller is neither itself nor a member of its view (uuid, address and role). The caller
  tries again: a member that has just entered is seen eventually. Without a secret, this identity is only
  declared; the secret or TLS establishes it.
- **Bounded lengths.** A connected peer cannot cause more to be allocated than what it sends. The
  body of a message is at most `maxMessageBytes` (64 MiB by default, from 16 MiB to 1 GiB,
  `LEGIO_MAX_MESSAGE_BYTES`, the same value on all the members); a frame announced beyond that closes
  the connection before any read of the body, and an admitted body is allocated in steps of 1 MiB that
  double as the bytes arrive. What grows with the data travels in chunks:
  partition copies and transfers, batches (`putAll`, `executeOnEntries`), events, state of the replicated
  maps, repaired ranges, state of the checkpoints and Raft snapshots (at most 1 MiB
  each, `Messenger.PIECE_BYTES`, a larger item going alone), query responses and
  entry lists (8 MiB per page, plus one partition), ranges of shuffle blocks (at most 8 MiB
  per response, `DatasetService.FETCH_BYTES`, a larger record read in several ranges), file blocks (4 MiB). What stays in one piece is refused at once beyond
  the limit minus 128 KiB (`Messenger.maxItemBytes`): a map entry (half of this size,
  so that an event carries the old and the new value), a replicated map entry, a
  task and its result (the task fails), a CP command or request (`LegioException`, the group
  continues). These remain bounded only by the size of a message: the response of a partition to a
  query and the result of a dataset job on a member (`collect`). Each
  body is read in an `spi.BoundedInput`, which knows the remaining bytes:
  `Wire.readBytes` and `BoundedInput.count(in, minBytesPerElement)` refuse (`IOException`,
  `Failure` response) a length that is negative or larger than what follows, before any allocation; any array or collection
  sized by a length that was read goes through them. The records stored in the maps (files,
  streams, datasets, CP) are read in the same way. The sender refuses to send a message beyond the
  limit, without closing the connection: the request fails with `MessageTooLarge` (the message names the
  type, the size and `maxMessageBytes`), and a response that is too large is replaced by a `Failure` that
  says so. An `OutOfMemoryError` while a message is decoded or
  served makes only this message fail (`Failure`, or closing of the connection), not the node;
  with `-XX:+ExitOnOutOfMemoryError`, the JVM stops anyway.
- **Hash collisions.** The indexes of the stores (`InMemoryPartitionStore`, the off-heap table)
  hash the keys with `spi.KeyHash`: SipHash-2-4 under a seed drawn at random per store, never
  sent or stored. Keys chosen to share an `Arrays.hashCode` no longer follow one another in
  a probe chain. The **placement** in partitions keeps its hash without a seed (see
  "Affinity"): it must be the same on all the members and from one restart to the next (persistent
  maps). Chosen keys can therefore fall into the same partition, which loads one
  primary without making an operation linear.
- **HTTP API** (`legio-server`): `HttpSecurity` chooses HTTPS (`HttpsServer`, TLS 1.3) and a
  `com.sun.net.httpserver.Authenticator` set on each context except `/health`. Each token
  corresponds to a `MapAccess` principal. The global routes are reserved for the operator, and `/metrics` also for the
  `metrics` right. A caller that has only this right is refused before the handler of any other route.
  The map handlers check the decoded name before they request the map from Legio, and filter
  the JSON catalog according to the same rights. Embedded members remain trusted.
- **Secrets in files** (`legio-server`, `legio-console`): at startup, `SecretFiles.resolve` replaces each
  variable `LEGIO_<NAME>_FILE` with `LEGIO_<NAME>` read from the file, then this view of
  the environment is used by `HttpSecurity` and `LegioConfig`; both forms together stop the
  server. The chart thus mounts each secret read-only, outside the environment of the
  container. `ArrowPython` starts Python with `-I`, in a private directory, with a reduced
  environment (`childEnvironment`): a script reads neither the settings nor the secrets of the node.

## 15. CP mode (Raft)

The core provides `spi.ConsensusGroup` to submit a command, do
a linearizable read or wait for an answer from the leader. Each provider
describes a deterministic `spi.StateMachine`. A member without CP loads
no consensus provider. When CP is configured, the core looks for a
single provider of `engine.Consensus.Provider` before it opens the transport.
[`legio-raft`](../legio-raft/README.md) provides `RaftService`, which replicates the
commands and the snapshots. `RaftNode` handles the elections and the log.

- **Binding.** `ConsensusHost` provides the view of the members and publishes their storage
  identity. It limits the messages of the provider to the identifiers 160 to 169.
  The module uses the contracts `spi.Message`, `spi.MessageType` and `spi.JournalDisk`
  on the same transport and the same disk as the member, including in simulation.
- **Registration.** The Raft provider creates `metadata` when CP is enabled. With
  fixed voters, it also creates `legio.engines` for the engines. At startup,
  the `MemberConsensus` provider of [`legio-cp`](../legio-cp/README.md) registers
  its two groups before the member joins the cluster. The voters and
  the members that call the CP structures must load the same provider.
- **CP members.** Candidates: the data members that publish the reserved attribute `legio.cp`
  (`CpAttribute`: `<raftId>;<p:|b:|a:><boot>`), sorted by generation (start of the process) then
  uuid. This order does not change for the members already there when another one arrives, and all compute it
  the same way. The first `count` members propose the identifier of their list (`p:`, FNV hash of the raft ids);
  when all the data members publish and the first `count` members have proposed the same one for
  `bootSettle` (1 s), each one records it (`RaftStore.Boot`, durable) and forms the groups with these
  initial members (`b:`). A member without a formation that sees a candidate publish `b:X` or `a:X` joins
  X and records it (durable `Boot`, empty list), as an initial member if X is a list that it has
  itself proposed; from then on it proposes nothing more. A network partition that isolates the CP members therefore cannot
  form second groups on the other side: its members have seen X and none proposes
  (`SimulatedCpFormationTest`). What remains out of reach is a set of at least `count` data members
  that have never seen X (started separately): they form their own. Each Raft message carries
  the identifier of the list and the raft id of the recipient: two formations or two incarnations do not
  mix. A member added later by the leader receives `Append`; it publishes `a:` as soon as it
  holds a copy (it is listed among the members of the group), nothing otherwise.
- **Raft id.** Persistent with persistent maps (`<persistenceDir>/raft/node`), otherwise new at
  each start: an in-memory member that restarts is a new peer, and the old one is replaced.
- **Election.** Random timeout of 1 to 2 s. Pre-vote first (no term goes up without a possible
  majority); a member that has heard from a leader within the minimum timeout refuses its vote
  (leader stability). A message from a peer whose term exceeds 2^62 (`RaftNode.MAX_TERM`,
  never reached by real elections) is refused and logged: no term can block
  the elections by reaching `Long.MAX_VALUE`. The term and the vote are synced to disk before the answer. A leader
  without an acknowledgment from a majority during the maximum timeout steps down (check-quorum).
- **Replication.** Heartbeat every 100 ms, `Append` grouped under 64 KiB, conflict index to
  step back quickly. The leader writes a NOOP entry at the start of its term and commits only entries
  of its own term (the older ones are committed with them). `apply` receives the index and the log time
  at which the entry was written: never the clock of the member that applies it. This time is not a date:
  a new leader starts from the time of the last entry of its log and moves it forward with its
  monotonic clock (`RaftNode.logTime`), so a wrong wall clock makes it neither jump nor
  freeze, and the time of an election does not count. The leader passes each
  command to `StateMachine.check` (full decoding from the bytes alone: known type, no
  truncated field, no extra byte, no length and no count beyond the end) before
  it adds it to the log; a refused command does not enter it and the caller receives `Rejected`
  (`ForwardResponse.REJECTED` with the reason when the call is forwarded). Each copy runs
  `check` again before `apply`: a refused entry (from a faulty leader) is skipped in the same way
  everywhere, its submitter receives `Rejected`, and the copies stay equal, including when the
  log is replayed after a restart. A request refused by `query` also gives `Rejected`. An
  exception in `apply` of an accepted command is a bug, logged as an error. Since `apply` is
  deterministic, each copy meets it at the same entry, including when it replays its log: the
  submitter receives `Rejected` and the group goes on with the next entry, everywhere. What the
  command changed before it threw stays, the same on each copy. CP clients do not send again
  a command refused in this way.
- **Membership change.** One `CONFIG` entry per member added or removed, effective as soon as it is
  added to the log, never two in progress. Every second, the leader removes a CP member that has gone
  for good (dead or left in the membership, or published again with another raft id), then adds the
  first candidate that is not a CP member.
- **Snapshots.** After applying a batch, the group checks the number and encoded size of entries
  applied since its last snapshot. Each entry contributes its data and 21 bytes of metadata, excluding
  disk framing. The first threshold reached triggers a snapshot. The count threshold is
  `cpSnapshotEntries` and the size threshold is the larger of 16 MiB and the previous snapshot's
  encoded state size. This lets a large state absorb more changes before a size-triggered snapshot.
  The machine freezes its state under the monitor of the group. It copies the mutable structures and shares
  the immutable byte arrays. The cost of this step depends on the number of elements. A task
  then encodes this state outside the monitor. Only one local snapshot per group can be in progress,
  writing included. The log keeps the entries received in the meantime. If the threshold has
  been crossed again, the group then takes a single snapshot at the most recent index. If a more recent
  remote snapshot has been installed, the group discards the local result. Otherwise, it keeps the
  suffix of the log as it is at the time the snapshot is published.
  On disk, the group computes one CRC over the metadata and the encoded state. It writes the
  header and metadata followed by slices of at most 1 MiB from the state array. It syncs the file
  before replacing the previous snapshot, then rewrites the log suffix.
  The in-memory log also keeps the most recent entries through the snapshot index within both
  thresholds. The leader keeps any further entries needed to finish sending an older snapshot
  to a responsive follower.
  A follower that is slightly behind therefore catches up through `AppendRequest`. A follower that is too far behind receives
  `SnapshotRequest` in pieces of 64 KiB, and the transfer completes the snapshot with which it
  started, even if the leader takes a more recent one in the meantime. The follower refuses a snapshot
  larger than the largest array, or that its machine cannot read back, without changing anything. A
  follower refuses in full an `Append` that has an unreadable `CONFIG` entry: its in-memory
  log and the one on disk stay the same.
- **Reads.** `query`: the leader notes its commit index, confirms that it is still the leader with
  a round of heartbeats acknowledged by a majority, waits until it has applied up to that index, then queries
  its `StateMachine`. `watch(request, wait)` reads in the same way through `StateMachine.watch`, but as long as
  the machine has no answer (null) the leader keeps the read and evaluates it again after each
  applied entry; it answers empty at the end of the wait (checked at each tick), and the read
  fails like the others if it stops leading. A wait, not a poll: nothing in the log.
- **Forwarding.** A member that does not lead sends `SubmitRequest`/`QueryRequest`/`WatchRequest` to the leader it
  knows (otherwise to a CP member, live ones first); `ForwardResponse` gives the result or the leader
  to try. Each attempt is limited to the minimum election timeout (a lost message does not block
  the whole operation), plus the wait of a `watch`, and the whole to `operationTimeout`. A repeated attempt can apply a command
  twice: commands must be idempotent. A member outside the group hears about the
  leader only through its own operations: `RaftGroup.leader()` stays empty there until the first
  answer, then gives the member that answered, or the leader designated by a member that was not the leader.
- **Concurrency.** The state of a group changes under its monitor; the sends and the completions of
  futures go out through a queue drained outside the lock. All timers go through `Scheduler`:
  the simulation (`SimulatedRaftTest`, `RaftProbe`) replays each scenario deterministically and
  checks at most one leader per term, the matching of the logs, the preservation of committed
  entries and equal state machines at the same index.
- **Storage** (`DiskRaftStorage`, per group under `raft/groups/<name in hexadecimal>`): `vote` and
  `snapshot` replaced atomically (temporary file, sync, rename, sync of the directory);
  `log` append-only (records of length + CRC-32: entry or truncation), rewritten at
  startup and at each snapshot (snapshot first, log next). At load time, only the last
  record of the log can be torn (header or content cut by the end of the file, wrong CRC
  at the very end, zeros after the last complete record): it is ignored, since it had not been
  acknowledged. Any other damage (wrong CRC followed by data, gap in the indexes, `vote` or `snapshot`
  unreadable or empty) makes `load` fail with the file and the position: nothing is rewritten. After
  a stop between the two writes of `saveSnapshot`, the old log remains: if it holds the index of the
  snapshot with another term, it predates the snapshot and its entries are thrown away. A failure of
  `load` or of any write stops the copy of the group for good (`RaftNode.storageFailed`):
  the state in memory (term raised, vote) can differ from the disk, so the copy no longer votes, acknowledges,
  leads or applies anything, answers like a member without a copy (term 0, `REFUSED`), and
  its role becomes `FAILED`.
- **Grouped writes** (group commit). Under the monitor, a copy only appends to the in-memory
  log and puts the write in a queue (`LogWrite`: append, truncation, snapshot, in log
  order). A write task (`cp-log`) takes the whole queue at once and gives it to the storage
  outside the monitor: contiguous appends become a single `append`, so a single sync for all
  the commands that arrived during the previous sync. The leader sends an entry to the followers without
  waiting for its own disk, and counts itself in the majority only up to `written`, the last
  index that its storage holds (lowered by a truncation). A follower writes the queue before it
  answers `AppendRequest` or `SnapshotRequest`: it acknowledges only what its disk holds. The batches
  go one by one (`writer` lock), in the order in which they were taken. The vote is still written under
  the monitor, before any answer. With in-memory storage (`onDisk()` false), nothing is put
  in the queue.
  `SimulatedRaftGroupCommitTest` (on disk): a burst of 40 commands costs the leader at
  most 10 syncs, and a history of concurrent appends and reads, crossed by two
  crashes of the leader including a power cut, stays linearizable (each acknowledged value is
  in the final log, in real-time order; each read is a prefix of it that contains
  what was acknowledged before the read, and no less than a read finished before it).
- **Messages** 160 to 169 (`RaftMessages`): vote (and pre-vote), `AppendRequest`, `SnapshotRequest`,
  forwarded `Submit`, `Query` and `Watch` (169), and their answers.

### CP structures: sessions, locks, counters, references, semaphores, countdown latches

`legio.cp().lock(name)`, `atomicLong(name)`, `atomicReference(name, codec)`, `semaphore(name)` and
`countDownLatch(name)` go through a single Raft group,
`cp-structures`, registered at the start of each member by `ConsensusProvider`. Its state
machine, `CpStructuresStateMachine` (`legio-cp`), holds the sessions, the locks, the semaphores,
the counters, the references and the countdown latches; the client of each member, `CpStructures`, holds its
session, retries the commands and makes the threads wait through the `ServiceScheduler`.

- **A single group.** A session that expires releases all its locks and all its permits in the same log
  entry; two groups would need coordination between them.
- **Sessions.** Opened by a command (its id is the index of that command), with its TTL
  (`cpSessionTtl`, 30 s) and a secret drawn at random by the member that opens it: every command of
  the session (heartbeat and close included) carries this secret, and a command with another secret
  is refused (`REFUSED`) without changing anything; a member therefore cannot release the lock of
  another session by guessing its id. Each command of the session renews it, and so do the heartbeats (one
  every third of the TTL, as long as the member holds something or has used the session within the last
  TTL; otherwise it closes it). Expiration is measured with the `time` of the entries (the clock of the leader
  when it appends), never with the local clock: all members expire the same session at the same
  entry. An entry that arrives more than half a TTL after the previous one (no leader during that
  time, since a live member sends a heartbeat every third of the TTL) counts as a
  renewal of each session whose last command of its own precedes this silence by less than
  one TTL: an election never expires a live member, and the session of a dead member expires one
  TTL of activity after the group comes back, even if the live members, with a longer TTL,
  write less often (a silence renews a silent session only once).
- **Fencing token.** The log index of the command that grants the lock to a new
  owner (session, thread): strictly increasing across owners, leaders and
  restarts, without a separate counter. Reentrancy keeps the token.
- **Applied only once.** Each command of a session carries (session, sequence, floor). The
  answer is kept until the floor of the client (its smallest sequence in progress)
  passes it; a retry receives the kept answer; a sequence below the floor (abandoned) is
  refused. An expired session keeps its answers for as long as its client can retry (two
  `operationTimeout`), and applies nothing more; a lock or permit acquisition that it had
  granted nevertheless answers `EXPIRED` to the retry (what it held is free), never the old token.
  If the session expired while a command was being retried, a lock or permit acquisition
  therefore starts over in a new session; a counter change fails rather than
  count twice. A counter change that was sent and got no answer, or whose caller is
  interrupted, throws `UnknownOutcomeException`; any other failure guarantees that nothing was applied.
- **Functions.** `alter`, `alterAndGet` and `getAndAlter` never send their function. Running it
  in the state machine would require its class on each member and a determinism that nothing
  checks: a function that reads the time would be enough to make the copies diverge and to change the state when
  the log is replayed. `OptimisticChange` therefore runs it on the caller: linearizable read,
  function, `compareAndSet`, then again after a random pause if another write
  came between the two, for at most `operationTimeout` (`CpConflictException`). A
  `compareAndSet` with an unknown outcome stops the loop, without a new run. The loop knows
  only `Cell<T>` (read, `compareAndSet`, equality): it serves any value that offers these three operations.
- **Asynchronous calls.** Commands and requests are futures all the way to the group: the synchronous
  call waits for this future, the asynchronous call returns it. Sending and delivery go through short-lived
  virtual threads, so that neither the caller nor its chained actions block a Raft or network
  thread; a variant with a function keeps one, where the function runs. The group keeps the answers
  of a session from its oldest command in progress: the number of asynchronous calls is limited
  per member (`CpAtomicLong.MAX_ASYNC`), and a call beyond the limit is refused without sending anything.
- **Permits.** A semaphore keeps its free permits and those of each session. Its total is their sum, never
  written to the snapshot, whose format therefore does not change. `SEMAPHORE_INCREASE` and `SEMAPHORE_REDUCE` touch
  only the free permits, which go below 0 after a reduction larger than them, and refuse (`REFUSED`) a total
  outside 0 to `Integer.MAX_VALUE`. A lost answer throws `UnknownOutcomeException`, as for a counter.
  `SEMAPHORE_DRAIN` is an acquisition: its answer carries the number of permits, which `CANCEL` reads back to return them.
- **References.** A reference is a sequence of bytes per name, or nothing (`null`). The codec runs on
  the caller, and the state machine compares the bytes without interpreting them: no copy needs the
  class of the value. `REFERENCE_SET` returns the replaced value only for `getAndSet`, since the answer
  is kept until the floor of the session. The limit (`LegioReference.MAX_BYTES`, 64 KiB) is checked by
  the caller before sending, then by `check` before the entry goes into the log. The snapshot moves to version 2 as soon
  as a reference has a value, and otherwise stays at version 1. The contract is that of `legio-api`: an HTTP
  client goes through `/portable/reference/`, where the server uses the CP session of its member. The client therefore
  has no session, and retries nothing: the retry stays in the cluster, where the sequence makes it harmless.
- **Countdown latches.** `LATCH_SET` opens a round, named by the index of its log entry: no other round
  has this number. The machine keeps a name only while its count is above 0, so a finished round costs nothing.
  `countDown` reads the open round, then sends `LATCH_COUNT_DOWN` with its number: a late command does not find
  this round and changes nothing. `await` also reads the round, then watches for its end on the leader (`WATCH_LATCH`, without
  a log entry): the answer is the same whether the round is finished, or finished and followed by another. A wait
  has no session, and closing the member ends it. The snapshot moves to version 3 while a round is
  open, and otherwise keeps version 1 or 2. Over HTTP, `/portable/latch/` follows the rules of `/portable/reference/`.
- **Abandoned acquisitions.** An acquisition whose caller is gone (`lock()`/`acquire()` that failed on
  `operationTimeout` while the command may have been applied, thread interrupted during the wait)
  is given back by `CANCEL(sequence)`, sent again by the client until it gets an answer or the session ends:
  the machine cancels the acquisition if it took place, or has the command refused (`STALE`) if it arrives
  later. The client counts what its session holds when the answer arrives, before the thread
  goes on, and subtracts it only on return or cancellation: it never closes as idle a
  session that still holds something. A command counts in its session as soon as it receives its sequence, under
  the same monitor as the read of the session; if that session has just ended, the command is not sent and takes
  the next one. An acquisition granted in a session that the client knows has ended is not returned to anyone:
  the command starts again, as after `EXPIRED`.
- **Waiting.** A `LOCK` or a `SEMAPHORE_ACQUIRE` that cannot be granted enters the queue
  of the lock or of the semaphore, in the state machine, and answers `QUEUED` (answer kept under its
  sequence). Whatever frees something (return, expiration or close of a session, cancellation, initialization, added permits)
  grants in the same entry to the first in the queue: the lock, with the index of that
  entry as its token, or the permits, in strict order of arrival (a requester that wants fewer permits does not
  go ahead). The kept answer then becomes that of the grant. The client keeps the sequence
  in progress and waits through `RaftGroup.watch` (`WATCH_GRANT`, session, sequence): a ReadIndex read
  without an entry, which the leader keeps and evaluates again after each applied entry
  (`StateMachine.watch`), and which it answers as soon as the command no longer waits, or with an empty answer after
  at most `operationTimeout / 2`. A member that is not the leader forwards through `WatchRequest`. A
  bounded wait that fails, or an interrupted thread, gives up its place with `CANCEL` (which also cancels
  a grant that arrived in the meantime); a session that expires leaves all the queues, and its client
  starts again in a new session. `tryLock()` without a wait does not enter the queue (`WAIT`).
  Waiting therefore writes nothing to the log.
- **Interruption and grant.** The future on which the thread waits decides: if it already carries the grant, the call
  returns it and sets the interrupt flag again; otherwise the interruption makes it fail, and the grant that arrives afterwards
  finds this future completed and goes into a `CANCEL`. The sequence of a grant stays in progress until then: removing it earlier
  would let another command of the member move the floor forward, and the group would forget the answer that `CANCEL` must cancel.
  `unlock()` and `release()` wait for their answer despite the interruption.
- **Ownership.** The client keeps what each thread holds (lock, thread, token, number of holds), written when the call returns
  the token, erased with the session. This table is enough to answer no, and to refuse an `unlock()`: a grant that is being
  given back belongs to nobody. To answer yes, `QUERY_LOCK` must give the same token, which identifies the grant, and the
  current session. The number of holds is the smaller of the two: the group sometimes counts a grant that is being
  given back, and the member a release whose answer was lost.
- **Reads.** `get()`, `isLocked()`, `availablePermits()` go through `query` (ReadIndex, without
  an entry); an expired session still counts until the next entry.

Tests: `CpStructuresStateMachineTest` (pure machine: tokens, reentrancy, expiration, silences,
retries, snapshots, replay of a random log, secrets, cancellation, wait queues),
`CpStructuresTest` (client on a fake group: lost answers, missing majority, holder cut off,
idle sessions closed, one command per wait, order of arrival), `CpStructuresFailuresTest` (abandoned acquisitions: lost
answer, interrupted thread, slow commit, retry after expiration), `CpSessionEndTest` (session closed or expired while a command is on its way), `CpAtomicLongTest` (values before and after, lost answers,
unknown outcomes, conflicts of functions, limit and threads of the asynchronous calls),
`SimulatedCpAtomicLongTest` (real Raft: leader killed after the command is applied and before the answer, crash
of the leader under concurrent changes, missing majority),
`FencedLockTest` (inspection, interruptions, grant and interruption forced in both orders, session lost without the member
knowing), `CpLockStateTest` (log and snapshot of version 0.9.0), `SimulatedCpLockTest` (real Raft: interruptions around
a change of leader, on a member that is cut off and during the grant),
`CpSemaphorePermitsTest` (pure machine: limits, queues, expiration, retry, random model, log and snapshot of
version 0.9.0), `CpSemaphoreTest` and `SimulatedCpSemaphoreTest` (lost answers, leader killed, dead holder),
`CpAtomicReferenceTest` and `SimulatedCpAtomicReferenceTest` (same failures, compared bytes, a single
winner per replaced value), `CommonReferenceContractTest` (`legio-server`: same scenarios on a member, a
lite member and the HTTP client),
`CpLatchStateTest` (pure machine: rounds, retries, late commands, snapshot versions, log of version
0.9.0), `CpCountDownLatchTest`, `SimulatedCpCountDownLatchTest` (leader killed before its answer or during the waits,
dead participant, restart of the whole cluster) and `CommonCountDownLatchContractTest` (`legio-server`: the four accesses),
`SimulatedCpStructuresTest` (real Raft, holder killed, holder isolated and fenced,
exact counter during the crash of the leader, waits served in order without a log entry); `SimulatedCpRejectTest` (real Raft:
malformed commands and requests refused by the groups of the structures and of the maps, no broken copy).

**CP maps.** `CpMap` (API) relies on `CpMaps` (client, one per member) and `CpMapStateMachine`,
in the group `legio.cp.maps` registered by `ConsensusProvider`. All CP maps live
in this group: a `TreeMap` of the maps by name, each one a `TreeMap` of the keys by bytes (unsigned order)
to value and version, the version being the index of the log entry that wrote the key (0: absent). Everything
is ordered, so the snapshot is the same everywhere. The protocol (`CpMapProtocol`) has only one
command, `TRANSACTION`: identifier, resend or not, versions read, expected values (for `compareAndSet`),
writes (value or deletion), and whether the answer returns values. `apply` checks
all the versions and values then applies all the writes, or none (`CONFLICT`). An answer
with values carries those that the writes replaced or, on a conflict, those of the expected keys:
`putIfAbsent` is such a command (expected key absent, one write) and finds the present value in it.
`set` and `delete` ask for no value: their answer is the status byte. Each
write of the API, a simple `put` included, is such a command: the answer is kept under
the identifier for 5 minutes of log time (purge in `apply`, by the time of the entry, so
deterministic), and a command submitted again after a lost answer receives the same answer
without being applied twice. The kept answers are limited (`MAX_DONE` = 10,000 and
`MAX_DONE_BYTES` = 4 MiB, since the answer of a `put` carries the replaced value): beyond that, the
oldest are forgotten and the machine remembers the time of the most recent one forgotten in this way. A resend
whose answer is unknown while an answer from the period has been forgotten applies nothing and
answers `UNKNOWN`: the client throws `UnknownOutcomeException`. For the machine to recognize every resend,
both that of `CpMaps` and that of the Raft layer carry the "resend" mark: `ConsensusGroup.submit(command, resend)`
receives both forms, and `RaftService` switches to the second as soon as an attempt may have been applied (timeout exceeded,
connection lost after the send, leader deposed after the append to the log). `NOT_LEADER` guarantees that nothing was added.
`CpMaps` no longer resends anything when the answer may have outlived the time it is kept. The requests (`READ` of several keys
at once, `VALIDATE`, `SIZE`, `KEYS`) go through `query`. Transactions are optimistic, on the client side: reads
remembered with their version, writes buffered, one command at the end; on a conflict the function
starts over (random pause of 1 to 50 ms, 20 attempts by default, then `CpConflictException`). A
transaction without a write is committed with `VALIDATE`, without a log entry. The validation covers
the versions read, at the time of the application: each transaction is serialized at the index of its
command. Simulation: `SimulatedCpMapTest` (concurrent transfers during a crash of the leader, a
network partition with the leader on the minority side, message losses: exact total and counter equal
to the acknowledged transfers; a single creator per key during the death of the leader; answer forgotten before the
resend: unknown outcome, never its own value). `CpMapStateMachineTest` reads back a log and a
snapshot written by 0.9.0.

## Moving from 0.1

The build is green at each step. The cluster tests of 0.1
(crash, arrival, departures, simultaneous start, network partition, multicast) remain acceptance
criteria at each step.

1. ✅ **Packages and interfaces**: split into the packages of section 2, `spi` interfaces, assembly
   in `internal.node`, events in place of cross calls, one class per `MapOperation`.
   No change in behavior.
2. ✅ **Simulation**: simulated `Transport` and `Clock`, seeded testkit, architecture test. The
   test hooks leave the TCP transport.
3. ✅ **HLC** in place of the wall clock.
4. ✅ **SWIM** in place of the master. `MembersUpdate`, `MasterQuery`, `MergeTo` and cluster
   merging disappear.
5. ✅ **Primaries with epochs** and partition states (`SYNCING`, `ACTIVE`, `LEAVING`), stable identity.
6. ✅ **Tunable consistency**, hinted handoff, read repair.
7. ✅ **Anti-entropy** with Merkle trees.
    - [x] Comparison of the digests per range and repair of only the diverging ranges (`merkle` demo).
