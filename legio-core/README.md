<!-- Keep in sync with README.fr.md. -->

# legio-core

[Français](README.fr.md)

The core starts a member and replicates the maps between JVMs. With the default
configuration, the dependency `io.fginc.legio:legio` is enough. To use Dataset, Streaming
or shared files, [choose the modules of the member](../docs/reference/member-capabilities.md#facades-and-contracts)
and enable the corresponding services.

- **Artifact**: `io.fginc.legio:legio` (the folder is called `legio-core`, the jar `legio`).
- The core depends only on [`legio-api`](../legio-api/README.md) and the JDK.
  It logs through `System.Logger`.
- **JPMS module** `io.fginc.legio`. The core exports `io.fginc.legio` (API), `io.fginc.legio.spi` (extensions)
  and `io.fginc.legio.engine` (contracts of the engines). `io.fginc.legio.internal.*` can change with each version.
- **Java 25 or later** (code compiled for 25).

## Usage

```kotlin
// build.gradle.kts: GitHub Packages repository and version, see "Gradle dependency and publishing" in docs/REFERENCE.md
dependencies { implementation("io.fginc.legio:legio:$legioVersion") }
```

```java
try (LegioNode legio = LegioNode.start()) {                 // joins or creates the cluster
    Map<String, String> prix = legio.memberMap("prices"); // java.util.Map, shared by all the nodes
    prix.put("apple", "3");
}
```

Each node that starts with the same cluster name joins the cluster (multicast on the local network, or
`LEGIO_SEEDS`). The entry point is `LegioNode`.

| Method | Gives | See |
|---|---|---|
| `map(name)`, `map(name, keys, values)` | Map of strings or typed map with codecs, shared with Nuntius | [Java 17 contract](../legio-api/README.md) |
| `memberMap(name)` | `io.fginc.legio.LegioMap`, a partitioned and replicated `ConcurrentMap` | [Features](../docs/REFERENCE.md#features) |
| `nextId` | identifier produced locally by the core | [Distributed structures](../docs/REFERENCE.md#distributed-structures) |
| `replicatedMap` (portable), `memberReplicatedMap` (native), `queue`, `topic`, `counter`, `crdtSet` | distributed structures with `legio-collections` | [Distributed structures](../docs/REFERENCE.md#distributed-structures) |
| `memberMap()` with a distributed predicate, `project`, `aggregate`, indexes | [`legio-query`](../legio-query/README.md) on callers and data members | [Queries](../docs/reference/maps.md#queries) |
| `compute()`, `applications()`, `executor()`, `jobs()` | queries and applications with `legio-compute`, tasks and jobs with the service enabled | [Distributed compute](../docs/reference/compute.md#distributed-computation) |
| `keyActivity(name, key)` | Placement and temporary counters of the copies, without reading the value | [Flows](../docs/guides/observatory-flux.md) |
| `info()`, `clusterInfo()` | state of the cluster | [Cluster state](../docs/reference/cluster.md#cluster-state) |

Extensions plug in through `LegioConfig.Builder`: `Serializer` and `TypeSerializer`, `Transport`,
`Discovery`, `PartitionStore`, `BlockStore`, `KeyProvider` (encryption), `MapTracer`, `Clock`
(interfaces of `io.fginc.legio.spi`). The modules [`legio-metrics`](../legio-metrics/README.md) and
[`legio-otel`](../legio-otel/README.md) are examples of them.

For an embedded member, add the modules of the same version that correspond
to the options you enable. The facades compile with their module or their client. The server includes the four engines. The console embeds
Compute, Dataset and Files.

| Option of the member | Required module |
|---|---|
| Positive `cpMemberCount` or `cpVoters` | [`legio-raft`](../legio-raft/README.md) on all the configured members, also provided by `legio-cp` and `legio-coordination` |
| CP sessions, locks, semaphores, counters and maps | [`legio-cp`](../legio-cp/README.md) on the voters, their possible replacements and the calling members |
| `backupMaps` and `restoreMaps` | [`legio-backup`](../legio-backup/README.md) on the member that starts the operation |
| Fully replicated maps, counters, sets, queues and topics | [`legio-collections`](../legio-collections/README.md) on all the members |
| `service(ClusterExecutor.SERVICE)` | [`legio-compute`](../legio-compute/README.md) |
| `service(Datasets.SERVICE)` | [`legio-dataset`](../legio-dataset/README.md), which also brings and enables compute |
| `service(Streams.SERVICE)` | [`legio-stream`](../legio-stream/README.md) |
| `service(LegioFiles.SERVICE)` | [`legio-files`](../legio-files/README.md), which also provides the NIO file system `legio:` |
| Banner, table of `ClusterInfo` and text inspection of the default serializer | [`legio-reports`](../legio-reports/README.md) on the member that displays or inspects |
| [JVM measurements](../docs/guides/observatory-jvm.md) of `jvmInfo` | [`legio-metrics`](../legio-metrics/README.md) on the member queried |
| `KeyProvider` or `LEGIO_KEY_CURRENT` | [`legio-crypto`](../legio-crypto/README.md) |
| `NearCacheConfig` | [`legio-nearcache`](../legio-nearcache/README.md) |
| `TlsConfig.builder().pem(...)` or `LEGIO_TLS_CERTIFICATE` | [`legio-pem`](../legio-pem/README.md) |
| `trustedNode` or `LEGIO_TRUST_DIR` | [`legio-trust`](../legio-trust/README.md) |

A member that only replicates the encrypted values can run without keys
and without `legio-crypto`. mTLS with directly configured PKCS12 stores works
without `legio-pem` or `legio-trust`.

On the module path: `requires io.fginc.legio;` (see [Java modules](../docs/REFERENCE.md#java-modules)).

## Services between members

A [`MemberService`](src/main/java/io/fginc/legio/spi/MemberService.java) provider is enabled
on a member with `LegioConfig.Builder.service(capability)`. The other members can
discover it and send it bytes with `LegioNode.serviceDirectory()`, without loading
its implementation. See [the test with two JVMs](../legio-service-test/README.md).
This experimental SPI is meant for the trusted extensions of the cluster. No service
of this kind is enabled by default.

A [`Connector`](src/main/java/io/fginc/legio/spi/Connector.java) describes a capability
that complements an active service. To query the directory from a storage
member without loading the connectors, use the names and versions of the contracts.

```java
var readers = node.serviceDirectory().targets(
        new ServiceDirectory.Capability("dataset", 1),
        Set.of(new ServiceDirectory.Capability("dataset.parquet", 1),
               new ServiceDirectory.Capability("files", 1)));
```

Each target meets the requirements in one and the same process. The restart of the member
invalidates its target, and the executor checks the requirements before it starts its task.
A connector receives no direct calls. See the [contracts provided](../docs/reference/member-capabilities.md#capabilities-provided-by-connectors).

## Configuration

`LegioNode.start()` reads the environment variables `LEGIO_*`; `LegioNode.start(LegioConfig.builder()…build())`
sets the same things in code (the core reads no system property). The most useful ones:

| Variable | Default | Effect |
|---|---|---|
| `LEGIO_CLUSTER_NAME` | `legio` | Only nodes with the same name form a cluster |
| `LEGIO_PORT` | `5701` | First port tried (+1 if taken) |
| `LEGIO_SEEDS` | none | `host[:port]` separated by commas; disables multicast |
| `LEGIO_BACKUP_COUNT` | `1` | Backup copies of each entry |
| `LEGIO_LITE_MEMBER` | `false` | `true`: member that stores nothing |
| `LEGIO_DATA_DIR` | `~/.legio/<cluster>/node-<n>` | Folder of the identity of the node |
| `LEGIO_BIND_ADDRESS` | `127.0.0.1` without a secret or TLS, otherwise `0.0.0.0` | Listen address of the TCP transport; without a secret or TLS, outside the loopback interface, the node refuses to start except with `LEGIO_INSECURE=true` |
| `LEGIO_MULTICAST_GROUP`, `LEGIO_MULTICAST_PORT` | `239.255.76.73`, `54327` | Group and port of the multicast discovery |

The [complete table](../docs/reference/configuration.md#configuration) also covers failure detection, files, encryption, TLS,
the cluster secret and the protocol versions. The settings per map
(`MapConfig`, expiration, maximum size) and per tree (`FileTreeConfig`) are made in code.

## Develop the module

```bash
./gradlew :legio-core:test                        # unit and cluster tests on real sockets
./gradlew :legio-core:simTest -Dlegio.sim.seeds=50   # 50 seeds for Seeds.check
./gradlew :legio-core:simTest -Dlegio.sim.firstSeed=20261223001 -Dlegio.sim.seeds=3   # seeds 20261223001 to 003
./gradlew :legio-core:simTest -Dlegio.sim.seed=7     # replays seed 7 with Seeds.check
./gradlew :legio-core:moduleSmoke                 # the modular jar, used from outside the module
```

`check` also runs these three tasks; the architecture (layers, no access to `io.fginc.legio.internal`
from the API) is checked by `ArchitectureTest`. See [ARCHITECTURE.md](../docs/ARCHITECTURE.md) (§2 layers,
§10 tests and simulation).

### Read the simulation results

Locally, `check` runs `simTest`. With `Seeds.check`, it goes through seeds 1 to 5. On GitHub,
the build of the PRs and of main does not run `simTest`: the simulations run [separately](../docs/REFERENCE.md#rejouer-une-simulation).
The full campaign requests 1 to 1,000 and 1,000 new seeds drawn from the date. The loops specific to a
test (`Seeds.seeds(n)`, `Seeds.seeds(n, limit)`) follow the same settings. The number of JUnit tests is not the
number of seeds, because the trials of a scenario run in the same method.

Each of these four regressions has its own test in the report of `simTest`. They stay
present even if the requested range is smaller. From the root of the repository, this command replays them alone.

```bash
./gradlew :legio-core:simTest --rerun \
  --tests '*MigrationSimulationTest.acknowledgedWritesSurviveChurnAtSeed110' \
  --tests '*PartitionEpochSimulationTest.aWriteRefusedByTheBackupSurvivesTheNextPrimaryRestart' \
  --tests '*FullStoreSimulationTest.theFullMemberReallyBecomesPrimaryAtSeed153' \
  --tests '*SimulatedForgedMessagesTest.aFollowerCatchesUpBeforeTermRejectionAtSeed66'
```

The second filter targets seed 628 and also checks the values on each member.
Seed 110 replays the writes during arrivals and departures, in addition to the targeted tests
of primary transfer. Seed 153 uses the stable placement of the saturated member.

A scenario also keeps seeds that failed one day: `Seeds.plus(496, 687).check(…)`. They run after the requested
range, at each `build`, except with `-Dlegio.sim.seed=S`, which replays only S. Add the seed when you fix its cause.

Some methods choose their seeds directly. Here are the limits to consider when you
qualify a version.

| Family | Particular trials |
| --- | --- |
| `MigrationSimulationTest` | Arrival with large partitions limited to five seeds (from the first one requested). Transfers of 1,000 MiB and 200 MiB on seed 1. |
| `ConflictResolverSimulationTest` | Convergence on 200 seeds by default, configurable number. Counterexamples and comparisons on 10, 3 or 5 fixed seeds. |
| `PersistenceSimulationTest`, `WriteBehindSimulationTest` | Fixed loops from 1 to 10. Also 82 to 84 for write-behind. |
| `MapBatchSimulationTest`, `MessageLimitSimulationTest`, `MapEventLossSimulationTest` | Fixed loops from 1 to 3 or from 1 to 5. |
| `AntiEntropySimulationTest`, `ExpirySweepSimulationTest`, `StorageCountersSimulationTest` | Series of three fixed seeds. |

The fixed-seed calls of `Seeds.runOne` and `Simulation.builder` keep their seed,
even with `-Dlegio.sim.seed=S`. Use `--tests` to isolate the method you want.

### Contract of the stores

The test fixtures of the module (`testFixtures(project(":legio-core"))`)
contain `io.fginc.legio.testing.PartitionStoreContract`: extend it and create your store in
`create(int)` to check a `PartitionStore` (reads, tombstones, traversals,
counts, samples, accesses, 20 seeds of random operations compared with a `Map`). The heap
store, the journal of the persistent maps and `legio-offheap` pass it.

## See also

[Root README](../README.md) · [ARCHITECTURE.md](../docs/ARCHITECTURE.md) · demos of
[`legio-examples`](../legio-examples/README.md): `map`, `entry-processor`, `files`, `compute`, `queue`,
`redundancy`, `split-heal`… (one per feature).
