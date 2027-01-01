<!-- Keep in sync with REFERENCE.fr.md. -->

# Legio — Reference

[Back to the quickstart](README.md) · [Français](REFERENCE.fr.md)

[![Build](https://github.com/fg1nc/legio/actions/workflows/build.yml/badge.svg)](https://github.com/fg1nc/legio/actions/workflows/build.yml)

*Divide et impera.*

**[Online documentation](https://docs.getlegio.dev/)** · [Repository index](docs/README.md) · [First cluster](docs/guides/getting-started.md) · [Compute in Java](docs/guides/compute.md) · [Backup and restore](docs/guides/persistence.md)

Legio is a distributed data and compute grid for the JVM. The core runs on
a JDK 25 with no external dependency. Connectors and integrations are separate [modules](#modules).
Legio is released under the [Apache 2.0](LICENSE) license. Copyright Vincent Wiencek.

**Public beta 0.10.0.** APIs and formats can still change. To try
this version, state `0.10.0` explicitly for the Java modules, the server and the console.
The [changelog](CHANGELOG.md) presents the features and the files to download.

To access data from Java, choose how your application connects to the cluster.

| Use | Entry point | Java | Gradle dependency |
| --- | --- | --- | --- |
| Join the cluster as a member | [`LegioNode.start()`](legio-core/README.md) | 25+ | `io.fginc.legio:legio` |
| Call a server over HTTP without joining the cluster | [`Nuntius.connect(uri, token)`](legio-nuntius/README.md) | 17+ | `io.fginc.legio:legio-nuntius` |

Both implement [`io.fginc.legio.api.Legio`](legio-api/README.md). Use the
[same version](#gradle-dependency-and-publishing) for the libraries and the server.

[Configuration](docs/reference/configuration.md) · [Maps](docs/reference/maps.md) · [Security](docs/reference/security.md) ·
[Compute](docs/reference/compute.md) · [Datasets](docs/reference/datasets.md) · [Streaming](docs/reference/streaming.md) ·
[All pages](#reference-by-topic) · [CLI](#command-line) ·
[Diagnosis](docs/guides/operations.md) · [Contributing](CONTRIBUTING.md)

```java
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.Legio;

class Hello {
    public static void main(String[] args) {
        try (Legio legio = LegioNode.start()) {
            var greetings = legio.map("greetings");
            greetings.put("hello", "world");
            System.out.println(greetings.get("hello"));
        }
    }
}
```

This program prints `world`, then closes the member. To watch replication, follow the
[first cluster guide](docs/guides/getting-started.md): two servers, a value written
on one and read on the other, then one server stopped.

By default, a node listens on `127.0.0.1`. Because members can run code on their
peers, keep the cluster to trusted machines. For several machines, generate a secret **only
once** with `openssl rand -base64 32`, set the same value of `LEGIO_CLUSTER_SECRET`
on every machine and enable [TLS](docs/reference/security.md#security).

## Features

In the example above, `legio.map("greetings")` opens a map of strings. The same call
works with Nuntius. For [typed keys and values](legio-api/README.md#maps-typées),
pass their codecs to `map`.

In the examples specific to the member, `legio` denotes a `LegioNode`.
Declare it with `try (LegioNode legio = LegioNode.start())` to access these methods.

- **Member maps.** `legio.memberMap(nom)` returns an `io.fginc.legio.LegioMap<K,V>`
  that implements `java.util.concurrent.ConcurrentMap`. It offers, among others,
  `get`, `put`, `remove`, `putIfAbsent`, `replace`, `compute`, `merge`, `entrySet`… Operations
  on a key are atomic on the node that owns it. Iterations (`entrySet`, `keySet`,
  `values`, `page`) read the map page by page, never whole; `putAll` sends its entries in batches,
  one request per member (see [Iteration and batch writes](docs/reference/maps.md#iteration-and-batch-writes)).
- **Values**: compact format for the common JDK types, collections, records and
  enums, without Java serialization; registrable serializers for the other classes;
  Java serialization as a last resort, which you can disable (see [Serializers](docs/reference/serialization.md#serializers)).
  Nodes store bytes and never deserialize: a node does not need the classes of
  the application.
- **Partitioning**: 271 partitions placed by rendezvous hashing, 1 backup copy by default
  (`LEGIO_BACKUP_COUNT`).
- **Failures**: no node is special. The nodes probe each other (SWIM gossip);
  a node that no longer answers is suspected, then declared dead after 5 s if it has not
  shown up. Its backup copy becomes the primary and a new copy is made. A clean shutdown
  (`shutdown()`, SIGTERM) hands over its data first, and sends each other copy only what
  it lacks.
- **Migrations**: when a node arrives or leaves, the copies that change place travel in
  chunks of at most 1 MiB, 32 partitions at a time per node. A new copy counts as
  a copy (`SAFE`) only once all its data is received, whatever the size of the partition.
  A primary that keeps its place keeps serving during that time.
- **Stable identity**: a node keeps its identifier between two restarts (file `node.id`
  in `~/.legio/<cluster>/node-<n>` by default, `LEGIO_DATA_DIR` or `LEGIO_NODE_ID`). Once restarted,
  it is the same member: it keeps its partitions and fetches their data from the other
  copies, without moving anything else. Wait for `info()` to show `SAFE` before you restart the next one.
- **Network partition**: each half carries on alone; when the network comes back, the nodes find each other
  and the last write wins for each key (deletions included, for 10 min), or the
  [conflict resolver](docs/reference/cluster.md#conflicts-between-copies) of the map. Any
  write acknowledged on one side survives the return, unless a more recent write of the same key
  exists; a former holder lets go of a partition only once every owner is served.
- **Files**: `LegioFiles.on(legio, "docs")`, a shared tree in replicated 4 MiB blocks, atomic
  write, streamed read, and `Path.of(URI.create("legio:/docs/a.pdf"))` for `java.nio.file`
  (see below).
- **“Lite” members** (`LEGIO_LITE_MEMBER=true`): cluster members that store no
  partition (see below).
- **Topology** (`LEGIO_ZONE`, `LEGIO_HOST`): the copies of a partition go to different hosts and
  zones; the loss of a whole zone loses no data (see [Topology](docs/reference/cluster.md#topology)).
- **Expiration and maximum size**: time to live (TTL) per map or per entry, maximum
  idle time, LRU or LFU eviction beyond a maximum size, statistics per map (see below).
- **End-to-end encryption**: maps and file trees encrypted with AES-256-GCM
  in the JVM that writes; the nodes store only ciphertext and never have the key (see
  [Encryption](docs/reference/security.md#encryption)).
- **Cluster state**: `legio.info()` and `legio.clusterInfo()` (members, partitions, redundancy,
  transfers, maps), `GET /info` on `legio-server`, the `info` command of the console (see below).
- **Discovery**: multicast on the local network by default, or a `LEGIO_SEEDS` list
  (a DNS name with several addresses, such as a Docker Compose or Kubernetes service, gives all the nodes).

## Modules

`legio-server` and `legio-console` already include the common modules. For a Java application, the guide
[Choose your modules](docs/guides/modules.md) says which ones to add, on which members, and how to enable them.
All of them are in [Legio Community](docs/COMMUNITY.md), which builds and runs without an account or a key.
The READMEs of the modules detail their dependencies, their use and their configuration.

| Module | Role |
|---|---|
| [`legio-operations-api`](legio-operations-api/README.md) | Java 17 views of jobs and files, contracts of the commands and reports |
| [`legio-api`](legio-api/README.md) | Java 17 API common to the member and Nuntius for maps, compute and cluster services |
| [`legio-core`](legio-core/README.md) | Java 25 engine (`io.fginc.legio:legio`), JPMS module `io.fginc.legio` |
| [`legio-metrics`](legio-metrics/README.md) | On-demand JVM probe, JMX and Prometheus measurements with the JDK alone |
| [`legio-spring-boot-starter`](legio-spring-boot-starter/README.md) | Embedded node configured by properties, injected and stopped by Spring Boot; [Spring cache](legio-spring-boot-starter/README.md#cache-spring) (`@Cacheable`) shared by all the instances, with a near cache and a single `sync` computation for the cluster |
| [`legio-otel`](legio-otel/README.md) | Optional traces of map operations through the OpenTelemetry API |
| [`legio-otlp`](legio-otlp/README.md) | Optional sending of the logs, metrics and traces of `legio-server` over OTLP, to Grafana |
| [`legio-crypto`](legio-crypto/README.md) | Application-level encryption of maps and files |
| [`legio-persistence`](legio-persistence/README.md) | Journals, map snapshots and file blocks on disk |
| [`legio-nearcache`](legio-nearcache/README.md) | Local read cache and invalidations |
| [`legio-query-cache`](legio-query-cache/README.md) | Java 17 local views of the entries that match a predicate, on a member or a client |
| [`legio-trust`](legio-trust/README.md) | Reading of the managed profile and HTTPS authorization of members |
| [`legio-pem`](legio-pem/README.md) | Reading of TLS certificates and keys in PEM format |
| [`legio-offheap`](legio-offheap/README.md) | Map entries outside the Java heap (FFM API): large volumes without garbage collector pauses (see [Off-heap storage](docs/reference/maps.md#off-heap-storage)) |
| [`legio-server`](legio-server/README.md) | Standalone node for Docker/Kubernetes, with a small HTTP API and a web console |
| [`legio-console`](legio-console/README.md) | Interactive console to try with two machines: key-value, files and distributed compute |
| [`legio-examples`](legio-examples/README.md) | A short, runnable demo per key feature (see the [catalog](docs/examples/demos.md#catalogue)) |
| [`legio-python`](legio-python/README.md) | GraalPy scripts and CPython processes with Arrow |
| [`legio-nuntius`](legio-nuntius/README.md) | Java 17 HTTP client, API and JDK only |
| [`legio-nuntius-spring-boot-starter`](legio-nuntius/README.md#injection-dans-une-application-java-21) | Java 21 remote client injected by Spring Boot |
| [`legio-nuntius-quarkus`](legio-nuntius/README.md#injection-dans-une-application-java-21) | Java 21 remote client injected by Quarkus ArC |
| [`legio-render`](legio-render/README.md) | Java 21 text and JSON renderings common to the CLI and the reports |
| [`legio-reports`](legio-reports/README.md) | Text and JSON renderings of the server and the embedded console |
| [`legio-raft`](legio-raft/README.md) | Consensus, log, snapshots and registry of the engines with fixed voters |
| [`legio-cp`](legio-cp/README.md) | Sessions, locks with a token, semaphores, atomic counters and references, count down latches, CP maps |
| [`legio-backup`](legio-backup/README.md) | Backup and restore of persistent maps |
| [`legio-collections`](legio-collections/README.md) | Fully replicated maps, counters, sets, multimaps, lists, queues, topics and ring buffers |
| [`legio-query`](legio-query/README.md) | Java queries on maps, projections, aggregations and secondary indexes |
| [`legio-compute`](legio-compute/README.md) | Distributed tasks, named jobs, Java applications and portable queries |
| [`legio-batch`](legio-batch/README.md) | Adaptive, detached and durable batches of tasks |
| [`legio-workflow`](legio-workflow/README.md) | Durable workflows of Batch, Dataset and export steps: parallel branches, recovery after a stop, status, cancellation and deletion |
| [`legio-workflow-yaml`](legio-workflow-yaml/README.md) | Workflows described in a YAML file: read CSV, Parquet, a database or a map, prepare columns, check, filter, join, add up, write, without Java code |
| [`legio-coordination`](legio-coordination/README.md) | Assignment of mandates and exclusive validation of job progress |
| [`legio-dataset-client`](legio-dataset-client/README.md) | Submission and tracking of Dataset plans without a local engine |
| [`legio-dataset`](legio-dataset/README.md) | Computation in stages, remote reads, exchanges and results |
| [`legio-dataset-files`](legio-dataset-files/README.md) | Common base of the file connectors: find the files, write one file per partition |
| [`legio-dataset-csv`](legio-dataset-csv/README.md), [`-jdbc`](legio-dataset-jdbc/README.md), [`-parquet`](legio-dataset-parquet/README.md) | Sources and destinations of datasets: CSV files, JDBC databases, Parquet files (see [Datasets](docs/reference/datasets.md#datasets)) |
| [`legio-sql`](legio-sql/README.md) | SQL queries on datasets: Apache Calcite parses them, Dataset runs them (`SELECT … FROM` joined tables `WHERE … GROUP BY … HAVING …`) |
| [`legio-stream-client`](legio-stream-client/README.md) | Starting, tracking and canceling streams remotely |
| [`legio-stream`](legio-stream/README.md) | Continuous streams, distribution of subtasks and checkpoints |
| [`legio-files`](legio-files/README.md) | Shared trees and `legio:` NIO provider |
| [`legio-stream-kafka`](legio-stream-kafka/README.md) | Kafka source and destination of streams, on kafka-clients |
| [`legio-jcache`](legio-jcache/README.md) | JCache provider (JSR-107, `javax.cache`): caches shared by the cluster, TCK compliant |
| [`legio-cli`](legio-cli/README.md) | `legio` command for terminals and scripts, on Nuntius, as a GraalVM native binary (see [Command line](#command-line)) |
| [`legio-bench`](legio-bench/README.md) | JMH measurements of maps, serialization, files and compute |
| [`legio-benchmark`](legio-benchmark/README.md) | Comparison with Hazelcast and Caffeine, feature by feature |
| [`legio-chaos`](legio-chaos/README.md) | Real failure bench under Docker Compose (see [Real failure bench](#real-failure-bench)) |
| [`legio-service-test`](legio-service-test/README.md) | Unpublished echo provider, to check the contract of services between members |
| `legio-testing` | Tools shared by the tests of the modules, unpublished |
| [`legio-stress`](legio-stress/README.md) | Load bench for release candidates: Vagrant VMs, failures, comparative report |
| [`charts/legio`](charts/legio/README.md) | Helm chart: a `legio-server` cluster in Kubernetes |

## Distributed structures

To use these structures in an embedded cluster, add [`legio-collections`](legio-collections/README.md)
at the same version on every member. The server and the console already include it.
Partitioned maps and `nextId()` work with the core alone.

The table presents the methods of `LegioNode`. Each structure has its demo in
[`legio-examples`](#examples). Try `./gradlew demo -Pdemo=topic`, for example.

| Demo | API | Behavior |
|---|---|---|
| `replicated-map` | `legio.memberReplicatedMap("prix")` | A complete Map per member, local read, asynchronous propagation |
| `queue` | `legio.memberQueue("travail", 32)` | FIFO BlockingQueue of 32 elements, shared capacity |
| `topic` | `legio.memberTopic("actu", 128)` | The last 128 messages and one position per subscriber name |
| `ring-buffer` | `legio.ringBuffer("mesures", 1000)` | The last 1,000 elements, [read again by sequence](docs/reference/ring-buffer.md) by any number of readers |
| `counter` | `legio.counter("ventes")` | Local increments and decrements, summed after reconnection |
| `set` | `legio.memberSet("tags")` | Replicated Set, the add wins over a concurrent remove |
| `multimap` | `legio.multiMap("orders")` | Several [distinct values under one key](docs/reference/multimap.md), in the order they were added |
| `list` | `legio.list("steps")` | An [ordered list](docs/reference/list.md) with duplicates, read and changed by index |
| `objects` | `legio.objects()` | [List, statistics and final destruction](docs/reference/objects.md) of the objects of every type |
| `ids` | `legio.nextId()` | Unique sortable strings, strict order locally and approximate order between members |

[Collections and services](docs/reference/services.md) compares these methods with the common contract, for code that
also runs on an HTTP client.

Try `legio queue offer jobs x`, then `legio queue poll jobs --wait 5`.
The [console](legio-cli/README.md#structures-distribuées) also offers `counter`, `set`,
`topic publish` and `id` over HTTP and embedded. In a second terminal, run
`legio watch cities FR` before you change this key, or `legio subscribe actu --json` to read
the messages of the topic. Ctrl-C ends the [listening](legio-cli/README.md#événements-en-direct).

The encryption of maps and files does not cover these structures.
The local copies (map, counter and set) converge after a network cut. A member that has just
arrived can read a copy that is still empty. A local write can be lost if its author fails
before any transmission. Keys and elements must have a deterministic encoding. Keep these
structures for small volumes, because each member also keeps the tombstones.
An entry of a replicated map can have a [time to live](docs/reference/maps.md#time-to-live-in-a-replicated-map).

Queues and topics use the backup copies of maps. Choose the same capacity on every member.
For a removal, the primary returns only the head of the queue to the client. A modification
still replicates the complete entry from the primary to the backup copies. The timeout of blocking
operations covers the wait for a free slot or an element, to which network time can be added.
For a one-off read, `topic.read(séquence, limite)` gives the number of the first message
and an immutable list, without advancing a subscription. Sequence 0 starts from the oldest retained message.
A call to `subscribe("lecteur").poll()` advances the position as soon as it reads. If messages have been
overwritten, `poll()` throws an `IllegalStateException`. Call `resumeAtOldest()` on the subscription to
accept the loss and resume at the first available message. `addMessageListener` calls your code for each message
instead, see [Listen to a topic](docs/reference/services.md#listen-to-a-topic). A network failure during a write
can leave its result unknown. Exactly-once processing is not guaranteed.

### Other console commands

These commands are common to the [HTTP client](legio-cli/README.md) and the
[embedded console](legio-console/README.md). Use `help <commande>` in the shell.

| Domain | Example |
|---|---|
| [Queries and indexes](legio-cli/README.md#requêtes-et-index) | `legio query cities "this='Paris'" --select __key` |
| [Files](legio-cli/README.md#arborescences-et-transferts) | `legio ls --tree docs` |
| [Administration](legio-cli/README.md#administration-du-cluster) | `legio partitions --json` |
| [Compute and applications](legio-cli/README.md#jobs-et-applications) | `legio jobs` |
| [Persistence](legio-cli/README.md#état-sauvegarde-et-restauration) | `legio persistence --json` |
| [Dataset](legio-cli/README.md#jobs-dataset-et-suivi-des-étapes) | `legio dataset run cities distinct` |

## Java modules

On the module path, declare `requires io.fginc.legio;`. The core exports `io.fginc.legio`,
`io.fginc.legio.spi` and the common contracts `io.fginc.legio.engine`. See also the [optional facades and their imports](docs/reference/member-capabilities.md#facades-and-contracts). For private records serialized by reflection,
open their package with `opens mon.paquet to io.fginc.legio;`. The JDK discovers the
`legio:` NIO provider through `provides` when `legio-files` is present. The core also discovers through `ServiceLoader` the
providers of off-heap storage, application-level encryption, local cache and
authorization of managed members, on the module path or the classpath.
For these last three functions, a missing or ambiguous provider blocks
startup as soon as the function is configured. The server and the console embed
the three JARs. For an embedded Java member, add only the modules
you use with `runtimeOnly`, at the same version as the core.

The unit tests and ArchUnit stay on the classpath to examine the internal
classes. The build also runs `:legio-core:moduleSmoke` on the modular jar to
check the exports and the startup without an engine. The [service tests](legio-service-test/README.md)
check the discovery of Streaming and Files separately. The launchers and Jib keep
the classpath. The console uses the aggregate module `org.jline` required by Picocli,
with the FFM and exec terminal providers. The Docker bench requires only
java.net.http in addition to java.base. JMH produces no application jar.

## Try it

The [quickstart](README.md#get-started) starts two servers with Docker Compose. The
[first cluster guide](docs/guides/getting-started.md) details each step.

This section describes the console and the servers started without Docker. It assumes that the launchers
`legio-server` and `legio-console` are in the `PATH`. They come from the [packages with Java included](#packages-with-java-included)
or, from a copy of the repository, from [`./gradlew devInstall`](CONTRIBUTING.md#launchers-in-the-path).

```bash
export LEGIO_CLUSTER_SECRET=…         # the same everywhere, for several machines (see Security)
legio-console --data                  # on each machine of this example without a server
```

```
Legio node 192.168.0.10:5701 (7237dd87) in cluster 'legio', 1 member (1 data), redundancy AT_RISK (271 partitions at risk)
Logs in ~/legio-console.log, warnings also here (logs on: all)
Type help for the commands, quit or Ctrl-D to leave
legio> use salutations
legio:salutations> put bonjour monde
legio:salutations> get bonjour
monde
```

The two launchers share the same basic commands. Select a map with `use` or
name it in each command, for example `get salutations bonjour`. By default, `get` prints the
value and the commands `put` and `del` stay silent. The colors (keys and paths in
cyan, errors in red) follow `LEGIO_LOG_COLOR` and `NO_COLOR`, like the logs. `help` lists the
commands, `help <commande>` or `<commande> --help` gives their arguments and options. Words are
separated by spaces; inside quotes, spaces are kept (`put note "deux  espaces"`).

**Launch modes**

By default, `legio-console` joins the cluster as a **lite** member. It can read, write and submit
computations to the servers without hosting partitions. To host data, in particular
for a trial without a server, add `--data` before the command, for example `legio-console --data tui`.

| | Line editing | Use |
|---|---|---|
| `legio` or `legio shell` | yes, in a terminal | HTTP client without joining the cluster |
| `legio-console` in a terminal | yes: arrows, history in `~/.legio_history`, Ctrl-R, Tab | the full console |
| `./gradlew console` | no: Gradle passes the input through a pipe, lines read as they are | quick trial from a copy of the repository, without installation |
| `legio-console < commandes.txt` | no | script: only the results on standard output |
| `legio-console --ui` | yes, plus a local web page | the console in the browser, as a lite member ([details](legio-console/README.md#interface-web)) |

In a terminal: Tab completes the commands, the map names, the options and the local paths of `upload` and
`download`; Ctrl-R searches the history; Ctrl-C clears the current line (and does nothing
while a command runs). Ctrl-D or `quit` leaves the cluster cleanly. In data mode,
the node tries to hand its partitions over to the other data members. `./gradlew console` runs in the folder Gradle is started from.

**Node logs.** They go to a file, `legio-console.log` in the current folder
(`LEGIO_CONSOLE_LOG=/chemin/fichier.log` for another one; two consoles started from the same folder
write to the same file). On screen, only the warnings and the errors appear,
on one short line (`WARN  MasterMembership: …`), above the prompt without cutting the line
being typed. `logs on` also shows the INFO messages live, `logs off` goes back to
warnings only, `logs` gives the state. In script mode, the warnings go to standard
error.

The same console shares files (tree selected by `use files`, by default `legio:/demo/...`): sent on one machine,
read on the other. `upload` and `download` go through `Files.copy` between a local path and a
`legio:` path; each transfer gives its size, its duration and its throughput.

```
# machine 1
legio> upload /tmp/video.mp4 films/video.mp4
uploaded /tmp/video.mp4 -> legio:/demo/films/video.mp4: 28.6 MiB in 65 ms, 461.0 MB/s

# machine 2
legio> ls
legio:/demo/: 1 entry
  dir    films
legio> ls films
legio:/demo/films: 1 entry
  file 28.6 MiB  video.mp4
legio> download films/video.mp4 /tmp/copie.mp4
downloaded legio:/demo/films/video.mp4 -> /tmp/copie.mp4: 28.6 MiB in 34 ms, 869.7 MB/s
```

Other commands: `cat <chemin>` (small text file, 64 KiB at most), `mkdir <dossier>`,
`mv <de> <vers>`, `rm <chemin>`, `members`, `info` (see [Cluster state](docs/reference/cluster.md#cluster-state)).

If multicast is blocked (corporate Wi-Fi, macOS without “Local Network” access for Java), give
the addresses: `LEGIO_SEEDS=192.168.0.10,192.168.0.11`.

Distributed computation in the same console (`ClusterExecutor`, see [Distributed computation](docs/reference/compute.md#distributed-computation)):

```
# machine 1 (192.168.0.10)
legio> fill 100000
100,000 orders written to map orders in 1034 ms (seed 2026), e.g. Order[id=ORD-000001, customer=Vincent Marchand, city=Saint-Étienne, amount=159.26, date=2026-10-31]

# machine 2 (192.168.0.11); LEGIO_SEEDS=192.168.0.10,192.168.0.11 in front if multicast is blocked
legio> total
total: 100,000 orders, 15,117,205.42 EUR, average 151.17 EUR, in 74 ms: 271 partitions computed on 2 data members, only their 271 partial results crossed the network
  192.168.0.10:5701 (7237dd87): 54,181 orders, 8,186,815.28 EUR (54.2 % of the orders), summed on that member
  192.168.0.11:5701 (2fd5f7b2): 45,819 orders, 6,930,390.14 EUR (45.8 % of the orders), summed on that member
legio> top 3
top 3 of 136 cities by amount, in 82 ms over 271 partitions:
  1. Paris: 2,159,405.84 EUR, 14,195 orders
  2. Marseille: 925,277.51 EUR, 6,095 orders
  3. Toulouse: 459,759.64 EUR, 3,116 orders
legio> use salutations
legio:salutations> put bonjour monde
legio:salutations> where bonjour
bonjour is on 192.168.0.11:5701 (2fd5f7b2) (this node): read there without a network call, value = monde (0 ms)
legio:salutations> nodes
192.168.0.10:5701 (7237dd87): 14 processors, heap 294 / 16384 MiB, primary for 0 entries of salutations and 54,181 of orders
192.168.0.11:5701 (2fd5f7b2) (this node): 14 processors, heap 52 / 16384 MiB, primary for 1 entry of salutations and 45,819 of orders
```

`fill` replaces the content of the map `orders` with varied fictitious orders (customers, cities
weighted by their population, amounts, dates of the year), the same ones for the same seed
(`fill <n> --seed <graine>`, or `fill <n> <graine>`). `total` and `top` are map/reduce operations: each node computes its partitions and
returns only one result per partition; the share of each member, summed on that member, shows
that no order crossed the network. `where` runs a task on the primary of the key,
`nodes` broadcasts a task to all the announced executors. By default, the lite
console submits the tasks and the Dataset jobs without running them. So it does not appear
in `nodes`. With `--data`, it stores the partitions and also runs the tasks.
In a Java application, `LegioConfig.builder().computeWorker(false)` lets you submit
without running, independently of the storage of data.

A server node:

```bash
legio-server                                # HTTP API on 8080, or the next free port
curl -X PUT --data monde localhost:8080/maps/demo/bonjour
curl localhost:8080/maps/demo/bonjour
curl -X PUT --data 42 "localhost:8080/maps/demo/jeton?ttl=30"   # expires in 30 s
curl localhost:8080/stats/demo                                  # statistics of the map
```

Several nodes on the same machine: `legio-server` in several terminals. The ports of the
cluster (5701, 5702…) and of the API (8080, 8081…) shift by themselves; the port taken is written
in the log.

**On Windows.** At startup, the system reserves ranges of UDP ports (Hyper-V, WSL, Docker:
`netsh int ipv4 show excludedportrange protocol=udp`) and the multicast port 54327 often falls in them:
the node then stops on `Cannot start discovery: Address already in use`. In that case, give the
same free `LEGIO_MULTICAST_PORT` to all the nodes, or go through `LEGIO_SEEDS`.

**With Docker.** [`docker/quickstart.yaml`](docker/quickstart.yaml) starts the two servers of the
quickstart from the published image `ghcr.io/fg1nc/legio`. [`docker/compose.yaml`](docker/compose.yaml)
serves as a base for a deployment: three nodes, a required cluster secret and a port chosen by Docker
for each node. It uses the image `legio-server:latest`,
[built from source](CONTRIBUTING.md#docker-image-and-a-three-node-cluster).
In both files, the container runs read-only, with no capability, and the API is published
only on `127.0.0.1`. The image runs as uid/gid 1000.

### Kubernetes

The Helm chart [`charts/legio`](charts/legio/README.md) deploys a `legio-server` cluster: a
StatefulSet whose pods find each other through a headless Service (`LEGIO_SEEDS`), a Service for the HTTP
API, a PodDisruptionBudget and probes on `/health/live` and `/health/safe/1`.

From the root of the repository, adapt `image` to your registry. The tag identifies the compiled commit.

```bash
image=registry.example.com/legio-server
tag=$(git rev-parse --short HEAD)
./gradlew :legio-server:jib --image="$image:$tag"   # pushes the image
kubectl create secret generic legio-cluster --from-literal=secret="$(openssl rand -base64 32)"
helm install grille charts/legio --set image.repository="$image" --set-string image.tag="$tag" \
  --set security.clusterSecret.secretName=legio-cluster
kubectl port-forward service/grille-legio 8080:8080
curl -X PUT --data monde localhost:8080/maps/demo/bonjour
```

Maps stay in memory, except [persistent maps](docs/reference/maps.md#persistent-maps): in that case, give the
StatefulSet a volume for the data folder. The file blocks can
go on one persistent volume per pod with `--set files.store=disk` (see
[the README of the chart](charts/legio/README.md#blocs-sur-disque)).

### Packages with Java included

The GitHub releases provide one archive per program and per system
for `legio-server` and `legio-console`. Unpack the archive wherever you want. Java is included.

| System | Archive | Program |
|---|---|---|
| Windows x64 | `legio-server-<version>-windows-x64.zip` | `legio-server\legio-server.exe` |
| macOS arm64 | `legio-server-<version>-macos-arm64.tar.gz` | `legio-server.app/Contents/MacOS/legio-server` |
| Linux x64, arm64 (glibc) | `legio-server-<version>-linux-<arch>.tar.gz` | `legio-server/bin/legio-server` |

On Windows, run `.\legio-server\legio-cluster.bat` after extraction to start three local servers,
each in its own window. For two servers and the interactive console, extract the console ZIP into
the same parent directory and run `.\legio-server\legio-cluster.bat 2 console`. The script selects
another multicast port if Windows reserves UDP 54327 and respects `LEGIO_MULTICAST_PORT`.
When running the `.exe` files directly, set the port yourself if needed. Press Ctrl-C in each
server window to stop it.

The same list exists for `legio-console`. On three machines of the same network, whatever their system,
with the same version and the same secret file:

```bash
legio-server --cluster-name=maison --cluster-secret-file=cluster.secret
```

- **Firewall**: open TCP 5701, and UDP 54327 for multicast discovery, between these machines. Without
  multicast, add `--seeds=<adresse>,<adresse>`.
- **First launch.** The packages have no publisher signature recognized by macOS or Windows.
  These systems can ask for a confirmation or block a download. Check the origin
  and the checksum of the archive before you allow it.
- **Java settings** (`-Xmx`…): file `legio-server.cfg` of the package, section `[JavaOptions]`, or the variable
  `JAVA_TOOL_OPTIONS`.
- **Java updates**: they come with the Legio versions.

The releases that include the `SOURCE` file have a GitHub attestation for the files
attached by the [release workflow](.github/workflows/release.yml), including `SHA256SUMS`.
With a recent version of GitHub CLI, verify the downloaded archive directly, adapting its name.

```bash
gh attestation verify 'legio-server-<version>-linux-x64.tar.gz' \
  --repo fg1nc/legio --signer-workflow fg1nc/legio/.github/workflows/release.yml
```

The `SOURCE` file gives the tag and the commit used, including when the workflow was rerun from
`main` after a failure. Verify it with the same command and compare these two values with the version you target.
For earlier releases, compare the checksum of your archive with the one in `SHA256SUMS`.

To build these archives yourself, see [Archives with Java included](CONTRIBUTING.md#archives-with-java-included).

## Examples

The examples have their pages in [`docs/examples`](docs/examples/demos.md):

| To | Read |
| --- | --- |
| run a demo per feature, from the web gallery or the terminal | [Run the demos](docs/examples/demos.md) |
| chat in real time on three nodes, then on three machines | [Rostra](docs/examples/rostra.md) |
| call Legio over HTTP from Python, Go, JavaScript, C#, Ruby or Swift | [HTTP clients](docs/examples/http-clients.md) |

## Reference by topic

Everything has a default value. Each topic has its page in `docs/reference`: the settings, the guarantees
and the limits are complete there.

| Page | Content |
| --- | --- |
| [Configuration](docs/reference/configuration.md) | Options of the launchers, `LEGIO_*` variables, logs |
| [Maps](docs/reference/maps.md) | [Consistency per operation](docs/reference/maps.md#consistency-per-operation) · [Iteration and batch writes](docs/reference/maps.md#iteration-and-batch-writes) · [Expiration, maximum size and statistics](docs/reference/maps.md#expiration-maximum-size-and-statistics) · [Type-checked writes](docs/reference/maps.md#type-checked-writes) · [Map in front of a database](docs/reference/maps.md#map-in-front-of-a-database) · [Persistent maps](docs/reference/maps.md#persistent-maps) · [Off-heap storage](docs/reference/maps.md#off-heap-storage) · [Processing on the primary](docs/reference/maps.md#processing-on-the-primary-entry-processors) · [Affinity keys](docs/reference/maps.md#affinity-keys) · [Queries](docs/reference/maps.md#queries) · [Entry listeners](docs/reference/maps.md#entry-listeners) · [Near cache](docs/reference/maps.md#near-cache) |
| [Collections and services](docs/reference/services.md) | [The same code on a member and on a client](docs/reference/services.md#the-same-code-on-a-member-and-on-a-client) · [Typed elements](docs/reference/services.md#typed-elements) · [Counters and sessions](docs/reference/services.md#counters-and-sessions) · [Listen to a queue or a set](docs/reference/services.md#listen-to-a-queue-or-a-set) · [Waits and limits](docs/reference/services.md#waits-and-limits) · [Capabilities and errors](docs/reference/services.md#capabilities-and-errors) · [After a disconnection](docs/reference/services.md#after-a-disconnection) |
| [MultiMap](docs/reference/multimap.md) | Several values under one key: order, duplicates, limits, cost and failures |
| [RingBuffer](docs/reference/ring-buffer.md) | Bounded log read by sequence: capacity, expired positions, promise on sequences, cost and failures |
| [List](docs/reference/list.md) | Ordered list read by index: limits, concurrent changes, reading by pages, cost and failures |
| [Distributed objects](docs/reference/objects.md) | List, measure and destroy the named objects: types, open handles, listeners, returning copies, rights |
| [Serializers](docs/reference/serialization.md) | Formats of keys and values, type serializers |
| [Security and encryption](docs/reference/security.md) | [Encryption](docs/reference/security.md#encryption) · [Security](docs/reference/security.md#security) |
| [Cluster](docs/reference/cluster.md) | [Background repair](docs/reference/cluster.md#background-repair) · [Split-brain protection](docs/reference/cluster.md#split-brain-protection) · [Conflicts between copies](docs/reference/cluster.md#conflicts-between-copies) · [Cluster state](docs/reference/cluster.md#cluster-state) · [Topology](docs/reference/cluster.md#topology) · [“Lite” member](docs/reference/cluster.md#lite-member) · [CP mode](docs/reference/cluster.md#cp-mode-raft) |
| [Metrics, traces and web console](docs/reference/observability.md) | [Metrics and traces](docs/reference/observability.md#metrics-and-traces) · [Web console](docs/reference/observability.md#web-console) |
| [Compute](docs/reference/compute.md) | [Distributed computation](docs/reference/compute.md#distributed-computation) · [Replicated jobs and services](docs/reference/compute.md#replicated-jobs-and-services) · [Detached computation](docs/reference/compute.md#detached-computation) · [Code and languages](docs/reference/compute.md#code-and-languages) |
| [Datasets](docs/reference/datasets.md) | Read, transform and write data in parallel |
| [Streaming](docs/reference/streaming.md) | [Streaming](docs/reference/streaming.md#streaming) · [Stream sources and destinations](docs/reference/streaming.md#stream-sources-and-destinations) |
| [Files](docs/reference/files.md) | Files split into blocks, storage on disk, deduplication, copies |
| [Member services and capabilities](docs/reference/member-capabilities.md) | Services enabled per member, contracts between modules, taking over a piece of work |

<!-- Anciennes ancres de cette page : un lien venu d’ailleurs vers l’une de ces sections arrive sur ce tableau. -->
<a id="configuration"></a><a id="logs"></a><a id="cohérence-par-opération"></a><a id="parcours-et-écritures-en-lot"></a>
<a id="expiration-taille-maximale-et-statistiques"></a><a id="écritures-vérifiées-par-type"></a><a id="map-devant-une-base-de-données"></a><a id="maps-persistantes"></a>
<a id="stockage-hors-tas"></a><a id="traitements-sur-le-primaire-entry-processors"></a><a id="clés-daffinité"></a><a id="requêtes"></a>
<a id="écouteurs-dentrées"></a><a id="near-cache"></a><a id="sérialiseurs"></a><a id="chiffrement"></a>
<a id="sécurité"></a><a id="renouveler-les-certificats"></a><a id="réparation-en-arrière-plan"></a><a id="protection-split-brain"></a>
<a id="conflits-entre-copies"></a><a id="état-du-cluster"></a><a id="topologie"></a><a id="membre--lite-"></a>
<a id="mode-cp-raft"></a><a id="verrous-compteurs-et-sémaphores-cp"></a><a id="maps-cp-et-transactions"></a><a id="métriques-et-traces"></a>
<a id="console-web"></a><a id="calcul-distribué"></a><a id="jobs-répliqués-et-services"></a><a id="calcul-détaché"></a>
<a id="code-et-langages"></a><a id="exécuter-des-tâches-java-avec-executorservice"></a><a id="datasets"></a><a id="streams-distribués-sur-dataset"></a>
<a id="streaming"></a><a id="sources-et-destinations-des-streams"></a><a id="exactement-une-fois--checkpoints"></a><a id="fichiers"></a>
<a id="blocs-sur-disque"></a><a id="blocs-dédupliqués"></a><a id="copies-dun-fichier"></a><a id="statistiques-des-blocs"></a>

## Command line

`legio` talks to the HTTP API of a `legio-server` without joining the cluster. With no argument, or with
`legio shell`, it opens an interactive session. The `legio-console` command offers the same session
by joining the cluster as a member.

```bash
export LEGIO_SERVER=http://localhost:8080   # default; --server for one call, LEGIO_TOKEN or --token for the token
legio put cities FR Paris
legio get cities FR                         # Paris
legio info                                  # cluster state; --json for JSON
```

The GitHub releases include the native binary of `legio` (~10 ms per command) for macOS, Linux
and Windows. [`legio-cli`](legio-cli/README.md) describes the commands, the options, the exit codes
and how to build the native binary.

## HTTP client protocol v1

Use GET, PUT and DELETE on `/v1/maps/{name}/entries/{key}` to access
maps of strings without a JVM on the client side. The [client guide](clients/README.md)
describes the rights, the encoding and the errors. The [Python library](clients/python/README.md)
wraps these calls in `Legio.get`, `Legio.put` and `Legio.delete`. It also includes
[`Nuntius`](clients/python/README.md#nuntius), which takes up the operations of the Java HTTP client.
The [OpenAPI contract](clients/openapi.yaml) also lets you integrate another language.

## Performance

Run `./gradlew :legio-bench:jmh` to measure the operations on maps,
serialization, files and compute. The [reference measurements](legio-bench/README.md)
state the machine and the parameters. The normal build runs no measurement.
[`legio-benchmark`](legio-benchmark/README.md) compares Legio with Hazelcast and Caffeine on your machine.

## Contributing

The [contribution guide](CONTRIBUTING.md) explains how to build Legio from source,
run the checks and propose a PR.

<a id="rejouer-une-simulation"></a>

A failing simulation gives its seed and the command that replays it alone. See
[Replay a simulation](CONTRIBUTING.md#replay-a-simulation).

## Real failure bench

[`legio-chaos`](legio-chaos/README.md) starts five servers under Docker Compose, breaks the cluster while
clients write and read, then checks that no acknowledged write is lost. Its README
gives the command, the scenarios and what the report counts.

## Known limits

- Only [persistent maps](docs/reference/maps.md#persistent-maps) survive the shutdown of all the nodes. When
  the whole cluster restarts, no map is served before the expected members are back (or
  `persistenceRecoveryTimeout`).
- Without a secret or TLS, a node stays on its machine; with `LEGIO_INSECURE=true`, any host of the network
  that reaches the cluster port can join the cluster and run code on the nodes. Outside
  the loopback, enable the cluster secret and mTLS ([Security](docs/reference/security.md#security)). Also configure
  the HTTP rights on each server.
- A write whose result stays uncertain throws `UnknownOutcomeException`. Read again
  before you retry. This is also the case for a batch (`executeOnKeys`, `executeOnEntries`, `removeAll` with a predicate) when one
  member no longer answers: the other members may have applied their part.
- “Last write wins” relies on a hybrid logical clock: a write made after
  seeing another one always wins, even if the clock of its machine is behind. Between two
  concurrent writes (on either side of a network partition), the time of the machines decides: keep them
  synchronized (NTP). The clock of a node that is ahead by more than `maxClockDrift` (1 min) is not followed.

- [Off-heap maps](docs/reference/maps.md#off-heap-storage): a member whose native memory is full also refuses the
  backup copies and the partition transfers that it cannot keep. The primary retries the
  copy later; the periodic comparison of the copies (anti-entropy) catches up the rest when
  space comes back. In the meantime, this member has one copy fewer.
- With a [MapStore](docs/reference/maps.md#map-in-front-of-a-database) in direct-write mode (write-through), the database
  receives the write before memory does: a write refused for lack of off-heap memory has already reached
  the database, and the map does not show it (it will read it back from the database if it loads on demand).

## Gradle dependency and publishing

For the HTTP client, see the [Gradle and Maven examples](README.md#use-legio-from-java).

### Install the client locally

If the version you want is still missing from the public repository, clone the matching tag
and install the client and its two dependencies with a JDK 25.

```bash
git clone --branch v0.10.0 --depth 1 https://github.com/fg1nc/legio.git
cd legio
./gradlew :legio-api:publishToMavenLocal :legio-operations-api:publishToMavenLocal :legio-nuntius:publishToMavenLocal
```

In your application, Maven uses this local repository automatically. With Gradle,
add `mavenLocal()` first in `repositories`.

### Remote repositories

For the versions also published on the [public Maven repository of Community](scripts/release/MAVEN-R2.md#vérifier-laccès-anonyme-après-publication),
Gradle and Maven can download the modules without a GitHub account. Check that your version is present
in the index of the module before you choose this repository.

The modules are published in GitHub Packages. GitHub asks for an account and a token even to read a public
package: create a [classic personal token](https://github.com/settings/tokens) with the single right `read:packages`.
Put your user name in `GITHUB_ACTOR` and the token in `GITHUB_TOKEN`. In the `gradle.properties` of
your application, set `legioVersion` to the number of the chosen version, without the `v` prefix of the tag.

To embed a member, add this block to `build.gradle.kts`. For an HTTP client,
use `io.fginc.legio:legio-nuntius:$legioVersion` as the dependency. In both cases,
Gradle also fetches `legio-api`.

```kotlin
repositories {
    mavenCentral()
    maven {
        url = uri("https://maven.pkg.github.com/fg1nc/legio")
        credentials {
            username = System.getenv("GITHUB_ACTOR")
            password = System.getenv("GITHUB_TOKEN")
        }
    }
}
val legioVersion: String by project
dependencies { implementation("io.fginc.legio:legio:$legioVersion") }
```

The core is enough for partitioned maps. For the other features, [choose your modules](docs/guides/modules.md#java-application).

To check locally, run `./gradlew build publishAllPublicationsToStagingRepository :legio-server:jibBuildTar`.
The jars, sources, Javadoc and POMs go to `build/staging`, the image to
`legio-server/build/jib-image.tar`.
