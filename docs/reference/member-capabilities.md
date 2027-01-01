[Legio guides](../README.md) / [Reference](../REFERENCE.md) · [Français](member-capabilities.fr.md)

<!-- Keep in sync with member-capabilities.fr.md. -->

# Member services and capabilities

To start two members, follow the [getting started guide](../guides/getting-started.md).

**First implementation.** The [echo service](../../legio-service-test/README.md)
implements per-member discovery and the round trip between two JVMs. Services
announce their name/version pairs directly through SWIM, in a bounded attribute.

**Compute and Dataset.** [Compute](../../legio-compute/README.md) and
[Dataset](../../legio-dataset/README.md) are now providers enabled per member.
The `:legio-dataset:moduleSmoke` test reproduces the three-JVM count and a read
with a transformation. The client module contains the planner and the Dataset contracts.

**Dataset recovery.** [Coordination](../../legio-coordination/README.md)
assigns mandates to executors. The [`countRecoverable` and `collectRecoverable`](../../legio-dataset/README.md#resume-a-job-after-the-loss-of-c) calls
turn on this guarantee for replayable reads. Ordinary tracked actions
keep their previous behavior. Raft consensus is provided by [`legio-raft`](../../legio-raft/README.md).

**Streaming.** [`legio-stream`](../../legio-stream/README.md) runs streams
on the members that enable `Streams.SERVICE`. Storage members stay
outside the barriers. With the CP voters configured, the registry arbitrates
recovery between executors and the commit of checkpoints.

**Files.** [`legio-files`](../../legio-files/README.md) provides the `legio:` file system
and the trees on the members that enable `LegioFiles.SERVICE`.
Block copies can migrate while all Files clients are stopped.

**First deployment.** The [three-JVM walkthrough](../../scripts/qualification/first-cluster/README.md)
uses the locally published artifacts. A and B store the data. C combines
Dataset and Files to run SQL on a Parquet file.

**Placement by capability.** Executors publish the contracts of the
connectors installed with their service. The coordinator looks for the required
capabilities on **one single process**. It checks each Dataset stage separately.
For Streaming, each participant receives the whole plan and so must combine the
capabilities of the stream’s sources and destinations, late outputs included.

Use the same version of the modules on all members. Dataset plans
move to format 2 and Streaming job states to format 4. The first
deployment starts from a new cluster, without resuming jobs from an older version.

### Remote submission

A data member or a lite member can submit a plan and follow its
execution without installing the engines. It joins the cluster with the same
transport settings as the other members. Each client depends on the core and on its API.

| Use | Requester’s dependency | Entry point |
|---|---|---|
| Run a finite plan or query a map | [`legio-dataset-client`](../../legio-dataset-client/README.md) | `DatasetClient.connect(node)` |
| Start, follow or stop a stream | [`legio-stream-client`](../../legio-stream-client/README.md) | `StreamClient.connect(node)` |

The `Datasets.on(node)`, `Streams.on(node)` and `LegioFiles.on(node, ...)` calls still
require the corresponding local service. The [two-JVM test](../../legio-service-test/README.md#submission-without-a-local-engine)
checks submission with only the core, the API and the two clients on the requester’s side.
A lost call may have produced effects. The client does not retry automatically.
A Dataset action with recovery distinguishes acceptance by the majority from
observation of the decision. The same identifier and the same plan let you
find this decision on another executor.

### Facades and contracts

For a first installation, choose the role of each JVM. The Gradle and Maven
dependencies of the engines bring their facade. Enable the service on the member
that must run it with `LegioConfig.builder().service(...)`.

| Role | Direct artifact | Package to import | Call on a started member |
|---|---|---|---|
| Storage | `legio` | `io.fginc.legio` | `node.memberMap("prix")` |
| Local finite computation | `legio-dataset` | `io.fginc.legio.dataset.api` | `Datasets.on(node)` after enabling `Datasets.SERVICE` |
| Local stream | `legio-stream` | `io.fginc.legio.stream.api` | `Streams.on(node)` after enabling `Streams.SERVICE` |
| Tree and NIO | `legio-files` | `io.fginc.legio.files.api` | `LegioFiles.on(node, "docs")` and `LegioFiles.fileSystem(node)` after enabling `LegioFiles.SERVICE` |

The two submission clients above contain the plans, the execution
contracts and the Java code of their domain. A stream does not depend on the
Dataset client. The [legio-operations-api](../../legio-operations-api/README.md) module
provides the Java 17 views on a member or on Nuntius. A storage-only
member loads none of these modules. The local call fails if the service is missing.

```java
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.DatasetOptions;
import io.fginc.legio.dataset.api.Datasets;

var config = LegioConfig.builder()
        .service(Datasets.SERVICE)
        .option(DatasetOptions.SHUFFLE_MEMORY, 64L << 20)
        .build();
try (var node = LegioNode.start(config)) {
    long total = Datasets.on(node).range(0, 100, 4).count();
}
```

Choose the Dataset options with `DatasetOptions.SHUFFLE_DIR` and
`DatasetOptions.ADAPTIVE`. For checkpoints, use
`StreamOptions.CHECKPOINT_INTERVAL` and `StreamOptions.CHECKPOINT_TIMEOUT`.
The installed modules read the corresponding environment variables.
For a tree, use `storagePolicy("docs", FileTreeConfig.builder().build())`.

These changes assume a **new cluster**. The types of the serialized plans
change package and the control maps now use
`__legio.service:<service>/`. Do not reuse the old job states.
The core applies the same rule to all services during maintenance.
Control writes can complete, application writes
are refused and passive mode blocks both.

### What stays local

Preparing a SQL query on `legio:` locally requires Files to
look up the metadata. The requester and the executors that read this file
must have the required modules. A stage without file access can be
given to another executor. The [five-JVM walkthrough](../../scripts/qualification/first-cluster/README.md#placement-with-five-jvms)
checks this configuration with different sets of JARs.
[A sixth JVM](../../scripts/qualification/first-cluster/README.md#sql-submission-with-six-jvms)
can prepare the query and read its result without running any task.

## How an operation finds its executors

A **capability** denotes an operation that a member can serve remotely, with
a stable identifier and a contract version. The presence of a module, the storage
role and instantaneous availability are three independent pieces of information.

| Requested operation | Where must the capabilities be present? | If an element is missing |
|---|---|---|
| Read or write a key | On the holders of the partitions, according to the requested consistency | Apply the map’s copy and quorum rules. |
| Count a map | A Dataset coordinator and at least one Dataset executor, possibly on the same member | Refuse before the job is created. No partition is moved. |
| Query Parquet on `legio:/` with SQL Studio | SQL planning on the requester, a Dataset engine available, and Parquet reading and Files together on each read task | Name the missing combination before starting the tasks. |
| Consume Kafka with recovery | Streaming engine and connector on the readers, checkpoint storage and recovery coordination | Refuse the requested guarantee if the chain is incomplete. No early consumption. |

For example, having Parquet on C and Files on D is not enough to assign
a task that needs both at once. Each module describes the requirements of
its tasks. The core knows none of these names.

### Capabilities provided by connectors

A [connector descriptor](../../legio-core/src/main/java/io/fginc/legio/spi/Connector.java)
announces a versioned contract under the name of the service. The descriptor is discovered
with `ServiceLoader`. Only a service enabled on the member publishes the contracts
of its connectors. The presence of a JAR starts no service.

| Work | Placement requirements |
|---|---|
| Ordinary Dataset stage | `dataset@1` |
| CSV, JDBC or Parquet read or write | Dataset and the corresponding contract, `dataset.csv@1`, `dataset.jdbc@1` or `dataset.parquet@1` |
| SQL stage | Dataset and `dataset.sql@1`, plus the requirements of the stage’s connectors |
| Kafka stream | `stream@1` and `stream.kafka@1` |
| Access to `legio:` | `files@1` in addition to the other requirements of the processing |

These announcements check that the code is available. They guarantee neither
access to the data, nor the presence of the driver of a given database, nor the connection
to a Kafka broker. Application classes still have to be installed on the
members that run them.

### Discovery and check on receipt

1. **Membership.** Check the identity of the cluster and the version of the base protocol
   before the member enters placement. For the first delivery, deploy one common
   version of the core. A difference in modules is normal.
2. **Announcement.** Each process publishes the UUID of the member, its start generation,
   a revision and the ready capabilities. SWIM can carry the revision and make it possible
   to fetch a bounded description on demand. A restart invalidates the
   previous announcements. A missing announcement leaves the optional capabilities unknown.
3. **Choice.** The requester checks the requirements of each task and the exact version
   of each contract used. It rules out the members in maintenance for new
   work. It waits at most for the timeout of the call if discovery is incomplete.
4. **Receipt.** Before any effect, the target checks its generation, the service, the
   version, its state and the permissions of the caller. A stale announcement can
   cause a refusal. It gives no right to execute.

The list of executors can change without changing the owners of the keys.
Preparing a plan does not reserve the resources. A failure between the
check and the sending remains possible.

## Who takes over the work

The submission contract distinguishes a computation tied to a call from work that must
outlive its coordinator. The user chooses this guarantee before the launch.

| Mode | Commitment | If the coordinator disappears |
|---|---|---|
| Simple call, the default | The coordinator follows the call. A read task can be recomputed if the rules of its source allow it. No consensus group to configure. | The client receives a failure or an unknown outcome and decides whether to run it again. No automatic recovery of the whole job. |
| Job with recovery | The engine confirms acceptance after recording the identifier, the plan and the references to the data needed for recovery. | Another compatible coordinator can acquire a new mandate. With no candidate or no majority, recovery waits. |

A **mandate** is an increasing number assigned to the member in charge of a job. The registry
refuses any commit carried by a stale number. The coordination module provides
the exclusive decision. The engine defines the content to record and the recovery rules.

### Example of a failure during a job with recovery

A and B hold the data. C and D run Dataset. The coordination service
is configured on three members that can also hold other roles. These members
keep a registry of the jobs to recover, which can be queried without scanning the user
maps. The configuration of the voters is explicit and independent of placement.

1. C accepts the job under the stable identifier provided by the requester. The registry associates this identifier
   with the engine, the stored plan, the member in charge, C, and mandate 7. Sending
   the same identifier and the same plan again finds the job. A different plan is refused.
2. C becomes unreachable. D reads the registry and asks to take charge of the
   job. A majority must confirm the transfer at mandate 8. A SWIM suspicion
   is enough to attempt recovery, never to grant it.
3. D starts again from the last committed state. Publishing a result or a checkpoint
   checks the mandate in the same decision as the commit. If C comes back with
   mandate 7, it can no longer publish an authoritative result.
4. If D is absent and C stays unreachable, the work waits. The arrival of a compatible executor
   allows a new attempt. A and B keep serving the maps according to their
   own guarantees, even when the registry is unavailable.

Large data stays outside the registry. The engine first writes
the immutable objects, waits for the planned replication level, then commits their
references. An unavailable reference suspends recovery. Abandoned objects
are reclaimed by the owning module after the references are checked.

Recovery after the failure of a member assumes that copies are available. To survive
the simultaneous shutdown of all the JVMs, the registry **and** the referenced data
must be persistent. A mandate alone does not protect an external effect.
A destination must be able to reject old attempts, deduplicate or
take part in a transactional protocol, depending on the announced guarantee.

## What each engine handles

**Collections.** Install `legio-collections` on all the members of a cluster that
uses these structures. The provider receives updates as soon as the member joins.
Only opening a structure with a local copy or receiving changes
starts the periodic exchanges. Queues and topics use ordinary
partitions and their backups. A member that hosts only partitioned
maps can start with the two JARs of the core.

**Compute.** Installing [`legio-compute`](../../legio-compute/README.md) lets you prepare
a portable query or deploy an application without announcing an executor.
A primary equipped with the core only can apply a text modification on a
key. To load a deployed processor, it also needs the module.
Enabling `ClusterExecutor.SERVICE` starts the executor and the tracking of jobs.
Applications remain data, subject to the ordinary write rules.
Only the job registry uses the control space of the compute service.

**Dataset.** The coordinator splits the plan and asks the executors to read the
authorized partitions, locally or remotely. The core provides a bounded paginated
read with an indicator of a change of owner. The engine decides to read again
or to fail according to the read contract. A scan of a map modified concurrently
is not a snapshot. The engine manages its intermediate data and their
recomputation. The owner of a partition receives no task class to execute.

**Streaming.** The coordinator records the participants and their attempts for
each generation of the job. Only these tasks receive the barriers and acknowledge
the checkpoints. A change of participants invalidates the incomplete
checkpoint. Recovery uses the last committed checkpoint, the read positions
and the rules of the destination. A member that replicates bytes takes part
in no barrier.

**Files.** The module splits files into immutable blocks and stores their
bytes in reserved maps. It publishes the ordered list of blocks once their
copies are confirmed. Replication and migrations work on ordinary entries.
The module checks integrity on read, reports missing blocks and reclaims
unused blocks, taking the reads in progress into account. The capacity checks
of the storage apply to the bytes. The diagnostics specific to files belong
to the module. Only the JVMs that use the file system install the NIO
provider. It is therefore possible to store blocks without loading `legio-files`.


## Test the placement of computations

The [first cluster test](../../scripts/qualification/first-cluster/README.md) checks replication and the placement of computations on several JVMs.
