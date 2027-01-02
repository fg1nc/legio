<!-- Keep in sync with README.fr.md. -->

# Legio guides

Legio shares data and runs computations between Java processes. For your first trial, you need Docker. Two servers start on your machine. You write a value through one, read it through the other, and watch what happens when a server stops.

These guides and the reference by topic are also published on **[docs.getlegio.dev](https://docs.getlegio.dev/)**.

[Français](README.fr.md) · **[Start your first cluster →](guides/getting-started.md)** · [Quick start](../README.md) · [Project reference](REFERENCE.md) · [Roadmap](ROADMAP.md) · [Examples](examples/demos.md) · [Contributing](CONTRIBUTING.md)

## Legio 0.11.0

Explore the [JDBC driver](../legio-jdbc/README.md), [YAML workflows](guides/workflow-files.md)
and stream savepoints in the [changelog](CHANGELOG.md).

To [upgrade from 0.10.0 to 0.11.0](guides/upgrade.md), plan to stop the entire cluster.
The two versions cannot run together in one cluster.

## Choose a path

| I want to… | Guide | Result to check |
| --- | --- | --- |
| start a cluster and see where a key goes | [First cluster](guides/getting-started.md) | The second server reads `world` after the first one stops |
| share a map between two members | [Getting started with Map](guides/getting-started-map.md) | The first member reads `SHIPPED` after the second updates the order |
| distribute a computation across two members | [Getting started with Compute](guides/getting-started-compute.md) | The Monte Carlo estimate of π matches the sequential count of 784,953 points |
| know which modules to add | [Choose your modules](guides/modules.md) | My application ships only the features it uses |
| know what is free, what is paid, and check it | [Legio Community](COMMUNITY.md) | The build passes from an empty folder, with no account and no key |
| decide when to accept a write | [Data and consistency](guides/data.md) | I know how many copies must answer during a network partition |
| process orders in Java | [Compute and streaming](guides/compute.md) | A Dataset counts two orders for Paris and one for Lyon |
| chain computations up to an export | [Workflows](guides/workflows.md) | After all the members stopped, the table receives the report only once |
| describe a job without writing Java | [Workflows in YAML](guides/workflow-files.md) | My file reads a CSV and writes the rows I want to keep |
| get my data back after a full stop | [Persistence and restore](guides/persistence.md) | An empty target reads the saved order again |
| test recovery with volumes | [Kubernetes](guides/kubernetes.md) | I find the 40 orders on an empty installation after the restore |
| approve or remove a member | [Trusted Nodes](guides/trusted-nodes.md) | I can isolate a machine, then bring it back on mTLS links |
| try an HTTPS server on my Mac | [Two consoles and a server](guides/trusted-nodes.md#two-consoles-and-an-https-server-on-a-mac) | I read over HTTPS a value written in the console |
| understand an alert | [Operations and troubleshooting](guides/operations.md) | I can tell a replication fault, a pending recovery and a refused write apart |
| follow the metrics of all the servers | [Metrics in Grafana](guides/metrics-grafana.md) | I see in Grafana the number of entries of each cluster |
| follow the logs of all the servers | [Logs in Grafana](guides/logs-grafana.md) | I filter in Grafana the errors of one cluster |
| remove a server | [Maintenance and restart](guides/maintenance.md) | I can transfer its data, check the acknowledgments and bring it back in |
| go to a new version | [Upgrade](guides/upgrade.md) | Every member runs the new version and serves the persistent maps again |

## Examples

| I want to… | Page | Result to check |
| --- | --- | --- |
| see a feature run | [Run the demos](examples/demos.md) ([Français](examples/demos.fr.md)) | The gallery runs a demo and shows its output |
| show Legio to a group | [Rostra](examples/rostra.md) ([Français](examples/rostra.fr.md)) | The discussion goes on after a member stops |
| call Legio without a JVM | [HTTP clients](examples/http-clients.md) ([Français](examples/http-clients.fr.md)) | The example prints `Legio v1 OK` |

## Who does what in the cluster?

```mermaid
flowchart LR
    C["HTTP client"] --> S["Legio server"]
    S --> A["Member A · primary of the key"]
    J["Embedded Java application"] --> A
    A -->|replication| B["Member B · backup copy"]
    B -->|ack| A
```

This diagram follows **one key**. For another key, B can be the primary and A can hold the backup copy. A data member can also run tasks. A lite member can submit a computation without holding partitions. A server is a data member. The console starts a member too. The HTTP client connects to an existing server.

## Reference by topic

The settings, the guarantees and the limits of each feature, with no guided path.

| Topic | Page |
| --- | --- |
| launcher options, `LEGIO_*` variables, logs | [Configuration](reference/configuration.md) |
| consistency, expiry, persistence, queries, near cache | [Maps](reference/maps.md) |
| queues, sets, counters, topics, CP sessions and tasks, on a member and on a client | [Collections and services](reference/services.md) |
| several values under one key | [MultiMap](reference/multimap.md) |
| bounded log read by sequence | [RingBuffer](reference/ring-buffer.md) |
| ordered list read and changed by index | [List](reference/list.md) |
| list, measure and destroy the objects of a cluster | [Distributed objects](reference/objects.md) |
| formats of keys and values | [Serializers](reference/serialization.md) |
| cluster secret, TLS, HTTP tokens, encryption of values | [Security and encryption](reference/security.md) |
| repair, network partition, states, topology, CP mode | [Cluster](reference/cluster.md) |
| what a member exposes so that it can be observed | [Metrics, traces and web console](reference/observability.md) |
| tasks, replicated jobs, detached computation | [Compute](reference/compute.md) |
| read, transform and write data in parallel | [Datasets](reference/datasets.md) |
| windows, sources, sinks, checkpoints | [Streaming](reference/streaming.md) |
| files split into blocks | [Files](reference/files.md) |
| what Windows is supported for, and its limits | [Legio on Windows](reference/windows.md) |
| services enabled per member, contracts and resuming a piece of work | [Services and member capabilities](reference/member-capabilities.md) |

The [project reference](REFERENCE.md) keeps the overview: features, modules, installation and known limits.

## References by component

- **Access the cluster** with the [embedded console](../legio-console/README.md), the [command-line client](../legio-cli/README.md) or the [HTTP server](../legio-server/README.md).
- **Integrate Legio into an application** with the [Spring Boot starter](../legio-spring-boot-starter/README.md).
- **Read and write external data** with [CSV](../legio-dataset-csv/README.md), [Parquet](../legio-dataset-parquet/README.md), [JDBC](../legio-dataset-jdbc/README.md) and [Kafka](../legio-stream-kafka/README.md).
- **Query datasets in SQL** with [`legio-sql`](../legio-sql/README.md).
- **Operate** the [Helm chart](../charts/legio/README.md), the [metrics](../legio-metrics/README.md) and how to [send them to Grafana](guides/metrics-grafana.md), the [traces](guides/traces-grafana.md) and the [logs in Grafana](guides/logs-grafana.md).
- **Assess the guarantees** with the [known limits](REFERENCE.md#known-limits) and the [fault bench](../legio-chaos/README.md).

## Versions and evolution of the project

The guides follow the code of the branch you are reading. For a published version, read
the guides of the matching tag.

- **Follow the changes** in the [changelog](CHANGELOG.md).
- **Transfer persistent data** with [backup and restore](guides/persistence.md).
- **Understand the technical choices** with the [architecture](ARCHITECTURE.md) and the
  [performance measurements](../scripts/performance/README.md).
- **Understand the modularity of the core** with the [modularity rules](guidelines/modularity.md).
