[Legio guides](../README.md) / Modules · [Français](modules.fr.md)

<!-- Keep in sync with modules.fr.md. -->

# Choose your modules

| You use… | What you have to do |
| --- | --- |
| [`legio-server`](../../legio-server/README.md) or [`legio-console`](../../legio-console/README.md) | Nothing. The common modules are included and enabled. See [what each binary contains](#server-and-console) |
| An HTTP client ([Nuntius](../../legio-nuntius/README.md), [`legio`](../../legio-cli/README.md), Python) | Nothing. The modules are on the server |
| A Legio member in your Java application | Add the core, then [one module per feature you use](#java-application) |

You never have to recompile Legio to add a feature.
To plug your own sign-in or your own audit into `legio-server`, write an [extension](../../legio-server/README.md#extensions).

## Server and console

| Feature | `legio-server` | `legio-console` |
| --- | --- | --- |
| Maps, queries, collections, CP structures, backups | Yes | Yes |
| Persistent maps and blocks on disk | Yes, depending on the configuration | Yes, depending on the configuration |
| Tasks, jobs, Dataset and `legio:` files | Yes, enabled | Yes, enabled |
| Encryption, local cache, PEM certificates, managed members | Yes, depending on the configuration | Yes, depending on the configuration |
| Parquet and JDBC reading | Yes, [JDBC driver to provide](../../legio-console/README.md#tables-dune-base-de-données) | Yes, JDBC driver to provide |
| SQL | Runs the queries | Prepares and runs the queries |
| Streaming | Yes, enabled | No |
| Off-heap storage | Yes, depending on the configuration | No |
| Workflows in Java or in [YAML](workflow-files.md), with CSV and Parquet | Yes, with `LEGIO_CP_VOTERS` | No |
| CSV outside a workflow, Kafka, JCache | No | No |
| OpenTelemetry export (OTLP) | In the Docker image, idle until a destination is given. Not in the archive: copy its JARs into its `drivers` folder | No |

**Write SQL.** Start your `legio-server` instances, then `legio-console --ui`, and open
[**Calculs → SQL Studio**](../../legio-console/README.md#sql-studio) (Compute → SQL Studio). No setting is needed on the server.
To try it on a single machine, `legio-console --ui --data` is enough.

The server includes Calcite. Enable [JDBC](../../legio-server/README.md#jdbc) to plan and execute queries on the member.

## Java application

Start from the core. It is enough for partitioned maps, their replication and atomic operations on a key.
Configure the [Maven repository and the Legio version](../../REFERENCE.md#gradle-dependency-and-publishing) in your Gradle project: the public repository `https://maven.getlegio.dev`, with no token, or GitHub Packages.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    runtimeOnly("io.fginc.legio:legio-collections:$legioVersion")   // queues, topics, counters, sets
}
```

Three rules avoid most mistakes.

1. **A single version** for the core and all the modules, on all the members.
2. **The right member.** Some modules are needed everywhere, others only where the feature runs.
3. **Activation.** Compute, Dataset, streaming and files also need a call to `service(...)`.
   Without it, the JAR is present but the engine stays stopped.

### Data

| To use… | Add | On which members |
| --- | --- | --- |
| Partitioned maps, `nextId()` | Nothing more | |
| 64-bit numeric IDs | [`legio-ids`](../../legio-ids/README.md) | Embedded application or Nuntius client. The cluster must support CP references |
| Persistent maps or file blocks on disk | [`legio-persistence`](../../legio-persistence/README.md) | Data members concerned |
| Queues, topics, ring buffers, counters, sets, multimaps, lists, replicated maps | [`legio-collections`](../../legio-collections/README.md) | All |
| Java queries, aggregations and indexes on maps | [`legio-query`](../../legio-query/README.md) | Callers and data members |
| CP locks, semaphores, counters, references, count down latches and transactions | [`legio-cp`](../../legio-cp/README.md) | Callers and voters, current or future |
| Backup and restore of persistent maps | [`legio-backup`](../../legio-backup/README.md) | The one that starts the operation |
| `legio:` files | [`legio-files`](../../legio-files/README.md) and `service(LegioFiles.SERVICE)` | Those that open files |
| Maps outside the Java heap | [`legio-offheap`](../../legio-offheap/README.md) | Data members |
| JSR-107 caches | [`legio-jcache`](../../legio-jcache/README.md) | Those that use the `javax.cache` API |

### Compute

| To use… | Add | On which members |
| --- | --- | --- |
| Named tasks and jobs | [`legio-compute`](../../legio-compute/README.md) and `service(ClusterExecutor.SERVICE)` | Executors. For named jobs, all the data members |
| Indexed batches, bound to the session or detached | [`legio-batch`](../../legio-batch/README.md) and `service(ClusterExecutor.SERVICE)` | Caller and executors |
| Batches resumed by another member | [`legio-batch`](../../legio-batch/README.md#reprendre-un-lot-sur-un-autre-coordinateur), `service(Batch.COORDINATION)` and `cpVoters(…)` | All the possible coordinators |
| Batches whose code and inputs are frozen on disk | [`legio-batch`](../../legio-batch/README.md#figer-le-code-et-les-entrées), `legio-persistence`, `service(Batch.COORDINATION)` and `cpVoters(…)` | All the data members and all the voters |
| Batch, Dataset and export steps linked in a durable workflow | [`legio-workflow`](../../legio-workflow/README.md) | Every one that computes |
| Workflows described in a [YAML file](workflow-files.md) | [`legio-workflow-yaml`](../../legio-workflow-yaml/README.md) | The one that submits and every one that computes |
| Dataset | [`legio-dataset`](../../legio-dataset/README.md) and `service(Datasets.SERVICE)` | Executors |
| Streaming | [`legio-stream`](../../legio-stream/README.md) and `service(Streams.SERVICE)` | Participants in the streams |
| Dataset or streaming, with nothing run locally | [`legio-dataset-client`](../../legio-dataset-client/README.md) or [`legio-stream-client`](../../legio-stream-client/README.md) | The one that submits |
| SQL | [`legio-sql`](../../legio-sql/README.md), with the Dataset engine or client | The one that prepares the query and the executors |
| CSV files, Parquet files or JDBC databases | [`legio-dataset-csv`](../../legio-dataset-csv/README.md), [`-parquet`](../../legio-dataset-parquet/README.md) or [`-jdbc`](../../legio-dataset-jdbc/README.md) | The one that prepares the read and the executors concerned |
| Kafka | [`legio-stream-kafka`](../../legio-stream-kafka/README.md) | The one that submits and the participants |

### Security, performance and monitoring

| To use… | Add | On which members |
| --- | --- | --- |
| Encryption of maps and files | [`legio-crypto`](../../legio-crypto/README.md) | Those that own the keys |
| PEM certificates (the TLS transport reads PKCS12 stores directly) | [`legio-pem`](../../legio-pem/README.md) | Those that read these files |
| Managed members | [`legio-trust`](../../legio-trust/README.md) | Those that have a managed profile |
| Local read cache | [`legio-nearcache`](../../legio-nearcache/README.md) | Those that enable the cache |
| Local views of a predicate | [`legio-query-cache`](../../legio-query-cache/README.md) | None: the application, member or client, that opens them |
| JVM and Prometheus metrics | [`legio-metrics`](../../legio-metrics/README.md) | Those to measure |
| OpenTelemetry traces | [`legio-otel`](../../legio-otel/README.md) | Those to trace |
| Cluster banner and table | [`legio-reports`](../../legio-reports/README.md) | Those that display them |

The [Spring Boot starter](../../legio-spring-boot-starter/README.md) brings the core and `legio-nearcache`. Add the
other modules to it in the same way.

### What each module already brings

Gradle and Maven fetch these dependencies without you declaring them.

| Module added | Main modules obtained on top of the core |
| --- | --- |
| `legio-compute` | `legio-query` |
| `legio-batch` | `legio-compute`, `legio-query`, `legio-operations-api`, `legio-coordination`, `legio-raft` |
| `legio-workflow` | `legio-batch` and its modules, `legio-dataset-client` |
| `legio-workflow-yaml` | `legio-workflow` and its modules, `legio-dataset-csv`, `legio-dataset-parquet`, `legio-dataset-jdbc`, SnakeYAML Engine |
| `legio-cp` | `legio-raft` |
| `legio-dataset` | `legio-dataset-client`, `legio-compute`, `legio-query`, `legio-coordination`, `legio-raft` |
| `legio-stream` | `legio-stream-client`, `legio-compute`, `legio-query`, `legio-coordination`, `legio-raft` |
| `legio-sql` | `legio-dataset-client`, `legio-dataset-parquet`, `legio-dataset-jdbc` and Apache Calcite |

`legio-sql` and the connectors do not bring the engine. On an executor, add `legio-dataset` or `legio-stream`.

## Example: SQL in an application

This application stores sales, prepares the query and runs it, without `legio-server`.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    implementation("io.fginc.legio:legio-dataset:$legioVersion")
    implementation("io.fginc.legio:legio-sql:$legioVersion")
}
```

```java
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.LegioSql;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.util.List;

public class Ventes {
    public static void main(String[] args) {
        var config = LegioConfig.builder().service(Datasets.SERVICE).build();
        try (var node = LegioNode.start(config)) {
            var colonnes = List.of("ville", "montant");
            var ventes = node.<String, Row>memberMap("ventes");
            ventes.put("v1", Row.of(colonnes, "Lyon", 120L));
            ventes.put("v2", Row.of(colonnes, "Paris", 80L));
            ventes.put("v3", Row.of(colonnes, "Lyon", 30L));

            var schema = SqlSchema.of(
                    new SqlColumn("ville", SqlType.VARCHAR),
                    new SqlColumn("montant", SqlType.BIGINT));
            var sql = LegioSql.on(Datasets.on(node)).withMap("ventes", schema, "ventes");
            System.out.println(sql.query("""
                    SELECT ville, SUM(montant) AS total
                    FROM ventes
                    WHERE ville = 'Lyon'
                    GROUP BY ville
                    """).rows().collect());   // [{ville=Lyon, total=150}]
        }
    }
}
```

- **Run on `legio-server` instances.** Replace `legio-dataset` with `legio-dataset-client`, remove
  `service(Datasets.SERVICE)` and use `LegioSql.on(DatasetClient.connect(node))`. The application joins the cluster,
  for example as a [lite member](../reference/cluster.md#lite-member).
- **Read Parquet in `legio:/`.** Add `legio-files` and `service(LegioFiles.SERVICE)` on the member that prepares the
  query and on the executors.

## If a module is missing

| Message | Fix |
| --- | --- |
| `Distributed structures require legio-collections on all members` | Add `legio-collections` to all the members |
| `Expected one provider of Capability[name=compute, version=1], found 0` | The service is enabled without its JAR. Add `legio-compute` |
| `Service compute is disabled on this member` | Add `legio-compute` if needed, then `service(ClusterExecutor.SERVICE)` |
| `Service dataset is disabled on this member` | The JAR is present but the service is inactive. Call `service(Datasets.SERVICE)` |
| `Files unavailable on this member` | Add `legio-files` if needed, then `service(LegioFiles.SERVICE)` |
| `CP membership requires legio-raft on this member` | Add `legio-cp` for the CP structures, or `legio-raft` for a plain voter |
| `Map indexes require legio-query on all data members` | Add `legio-query` to the data members |
| `class … is not allowed` | The module is there. Allow your classes on each member, for example `javaSerializationAllow("com.acme.**")`. See [Security](../reference/security.md#security) |

The encryption, local cache, PEM certificate, managed member and off-heap storage modules block
startup if they are configured but missing. Legio does not continue silently without them.

[Module reference](../../REFERENCE.md#modules) · [Member roles](../reference/member-capabilities.md#facades-and-contracts) · [Java modules (JPMS)](../../REFERENCE.md#java-modules)
