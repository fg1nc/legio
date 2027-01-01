[Legio guides](README.md) / Community · [Français](COMMUNITY.fr.md)

<!-- Keep in sync with COMMUNITY.fr.md: the same sections, rows and links. -->

# Legio Community

Community is this repository, all of it. It builds, runs and recovers its data with no account, no key, no licence server
and no connection to a Legio service.

## What is free, what is paid

> What one team needs on one cluster is in Community. What an organization asks for (several teams, several sites,
> auditors) belongs to Legio Enterprise.

Legio Enterprise is a commercial offer: optional [extensions](../legio-server/README.md#extensions), kept outside this
repository. Community shows the present state and opens up to standard tools such as Prometheus and Grafana. Enterprise
keeps and centralizes over time.

The rule has one exception. A few optional modules can be in Enterprise even if they serve a single team. They add to
Community and take nothing away from it.

Four guarantees come with this rule.

- **Nothing is taken back.** A feature delivered in Community stays there.
- **No commercial cap.** No limit on nodes, processors, memory, users or time.
- **Complete security.** A security fix or a basic protection is never reserved for Enterprise.
- **Your data can leave.** Page-by-page reads, file downloads and full backups.

## Features delivered

The [public beta 0.10.0](../CHANGELOG.md#0100) includes the following features.

| Feature | Community | Modules |
| --- | :---: | --- |
| Cluster with no master, distributed maps, replication, expiration | ✓ | Core |
| Near cache and off-heap storage | ✓ | `legio-nearcache`, `legio-offheap` |
| Raft consensus, CP locks and transactions | ✓ | `legio-raft`, `legio-cp` |
| Persistent maps, backup and restore | ✓ | `legio-persistence`, `legio-backup` |
| Queries, SQL, Dataset and streaming | ✓ | `legio-query`, `legio-sql`, `legio-dataset`, `legio-stream` |
| Tasks and adaptive batches | ✓ | `legio-compute`, `legio-batch` |
| Detached batches, hot takeover, control over HTTP, Nuntius, Python and `legio batch` | ✓ | `legio-batch`, `legio-server` |
| Durable batches, resumed after every machine has stopped or from a backup | ✓ | `legio-batch`, `legio-server` |
| Command line, HTTP, Java and Python clients | ✓ | `legio-cli`, `legio-server`, `legio-nuntius` |
| Observatory, metrics, logs and OpenTelemetry | ✓ | `legio-reports`, `legio-metrics`, `legio-otel`, `legio-otlp` |
| TLS, encryption, rights per token and administration log | ✓ | Core, `legio-crypto`, `legio-pem`, `legio-trust`, `legio-server` |

## Modules

Every module is in Community. `./gradlew check` fails if a new module is missing here.
`legio-ids`, `legio-jdbc`, `legio-jdbc-server` and `legio-workflow-yaml` arrive with 0.11.0.

| Module | Role | Published |
| --- | --- | :---: |
| [`legio-api`](../legio-api) | API for applications | ✓ |
| [`legio-core`](../legio-core) | Core: cluster and maps (`io.fginc.legio:legio`) | ✓ |
| [`legio-operations-api`](../legio-operations-api) | Operations API | ✓ |
| [`legio-server`](../legio-server) | HTTP server | ✓ |
| [`legio-console`](../legio-console) | Console, Observatory and SQL Studio | ✓ |
| [`legio-cli`](../legio-cli) | `legio` command | ✓ |
| [`legio-nuntius`](../legio-nuntius) | Java HTTP client | ✓ |
| [`legio-python`](../legio-python) | Python tasks | ✓ |
| [`legio-nuntius-spring-boot-starter`](../legio-nuntius-spring-boot-starter) | HTTP client in Spring Boot | ✓ |
| [`legio-nuntius-quarkus`](../legio-nuntius-quarkus) | HTTP client in Quarkus | ✓ |
| [`legio-spring-boot-starter`](../legio-spring-boot-starter) | Member in Spring Boot | ✓ |
| [`legio-collections`](../legio-collections) | Queues, topics, ring buffers, counters, sets, multimaps, lists | ✓ |
| [`legio-query`](../legio-query) | Queries and indexes | ✓ |
| [`legio-raft`](../legio-raft) | Consensus | ✓ |
| [`legio-cp`](../legio-cp) | CP structures | ✓ |
| [`legio-persistence`](../legio-persistence) | Maps and blocks on disk | ✓ |
| [`legio-backup`](../legio-backup) | Backup and restore | ✓ |
| [`legio-files`](../legio-files) | `legio:` files | ✓ |
| [`legio-offheap`](../legio-offheap) | Off-heap storage | ✓ |
| [`legio-nearcache`](../legio-nearcache) | Near cache | ✓ |
| [`legio-query-cache`](../legio-query-cache) | Local views of a predicate | ✓ |
| [`legio-jcache`](../legio-jcache) | JCache (JSR-107) | ✓ |
| [`legio-coordination`](../legio-coordination) | Coordination of computations | ✓ |
| [`legio-ids`](../legio-ids) | Numeric identifiers in CP blocks | ✓ |
| [`legio-compute`](../legio-compute) | Tasks and jobs | ✓ |
| [`legio-batch`](../legio-batch) | Batches, detached and durable | ✓ |
| [`legio-workflow`](../legio-workflow) | Batch, Dataset and export steps chained in a durable workflow | ✓ |
| [`legio-workflow-yaml`](../legio-workflow-yaml) | Workflows described in a YAML file, with ready-made steps | ✓ |
| [`legio-dataset`](../legio-dataset) | Dataset engine | ✓ |
| [`legio-dataset-client`](../legio-dataset-client) | Dataset client | ✓ |
| [`legio-dataset-files`](../legio-dataset-files) | Datasets on files | ✓ |
| [`legio-dataset-csv`](../legio-dataset-csv) | CSV datasets | ✓ |
| [`legio-dataset-parquet`](../legio-dataset-parquet) | Parquet datasets | ✓ |
| [`legio-dataset-jdbc`](../legio-dataset-jdbc) | Datasets on a database | ✓ |
| [`legio-sql`](../legio-sql) | SQL | ✓ |
| [`legio-jdbc`](../legio-jdbc) | JDBC driver (Java 17) | ✓ |
| [`legio-jdbc-server`](../legio-jdbc-server) | Discovery of maps and JDBC tables with writes by key | ✓ |
| [`legio-stream`](../legio-stream) | Streaming engine | ✓ |
| [`legio-stream-client`](../legio-stream-client) | Streaming client | ✓ |
| [`legio-stream-kafka`](../legio-stream-kafka) | Kafka | ✓ |
| [`legio-crypto`](../legio-crypto) | Encryption | ✓ |
| [`legio-pem`](../legio-pem) | PEM certificates | ✓ |
| [`legio-trust`](../legio-trust) | Managed members | ✓ |
| [`legio-metrics`](../legio-metrics) | Metrics | ✓ |
| [`legio-otel`](../legio-otel) | OpenTelemetry traces | ✓ |
| [`legio-otlp`](../legio-otlp) | OTLP export | ✓ |
| [`legio-reports`](../legio-reports) | Observatory tables and pages | ✓ |
| [`legio-render`](../legio-render) | Text rendering | ✓ |
| [`legio-examples`](../legio-examples) | Examples and demos | ✓ |
| [`legio-bench`](../legio-bench) | Measurements | — |
| [`legio-benchmark`](../legio-benchmark) | Comparison with Hazelcast and Caffeine | — |
| [`legio-chaos`](../legio-chaos) | Failure bench | — |
| [`legio-stress`](../legio-stress) | Load test | — |
| [`legio-testing`](../legio-testing) | Test tools | — |
| [`legio-service-test`](../legio-service-test) | Test provider | — |

## Limits

These are the limits of Community today. The [roadmap](../ROADMAP.md) (in French) says which ones are due to go, such as
the refused writes during a backup. The audit archive and the administration of several clusters belong to Enterprise.
See also the [known limits](../REFERENCE.md#known-limits).

- **Backup.** The cluster refuses writes during the copy. Every backup is a full one.
- **Audit.** Each server keeps the last 256 administration requests in memory and copies them to its logs.
- **Identity.** HTTP access goes through tokens. There is no sign-in through an identity provider yet.
- **Several clusters.** Each one is administered separately. No replication links them.
- **Building** needs the Internet the first time, for the public dependencies. After that, `--offline` is enough.

## Check it yourself

| Check | When | What it proves |
| --- | --- | --- |
| `./gradlew checkCommunity` | On every `check` | Dependencies come from Maven Central, the Gradle portal, nodejs.org and npm only. Every module is listed |
| `CommunityProcessTest` | On every `check` | Two servers with no extension compute, read back, export, restart from their disks, then from a backup on empty disks |
| `python3 -B scripts/ci/community.py` | On demand, on Mac or Linux | The same trial from the files of the commit alone, with an empty home directory and empty caches, and no secret in the environment. The network is cut after the downloads |

Behind a company mirror declared in a Gradle init script, `checkCommunity` reports that mirror.
Build with `-x checkCommunity` in that case.
