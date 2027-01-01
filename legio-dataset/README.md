<!-- Keep in sync with README.fr.md. -->

# legio-dataset

[Français](README.fr.md)

Import `io.fginc.legio.dataset.api.*` to use the local facade. See the [dependencies by role](../docs/reference/member-capabilities.md#facades-and-contracts).

Add `io.fginc.legio:legio-dataset`, at the version of the core, to the compute member.
This dependency brings [legio-compute](../legio-compute/README.md). The call
`service(Datasets.SERVICE)` enables `dataset@1` and `compute@1` on this member.

## Place a stage

Install the connector on the member that prepares the read or the write
and on the executors in charge of this stage. A Dataset member can therefore
process maps without having the connectors. A read and a write that are
fused require both connectors on the same member. After a
redistribution, each stage can use different executors.

A custom source or destination can declare the contracts of
the executor in `requirements()` and those of the member that submits the job in
`localRequirements()`. If placement is impossible, the engine refuses
the job before it calls `prepare` on the destination. The plan captures the
configuration of the destination before this call. See the [capabilities of the
connectors](../docs/reference/member-capabilities.md#capabilities-provided-by-connectors).

## Count a map without storing a partition

Start two members A and B with the core and its API. Once replication is
ready, write `a.map("prices").put("apple", "3")`. On the same machine, if A and B
listen on ports 5701 and 5702 and use the default cluster name,
start C with the Dataset module.

```java
var config = LegioConfig.builder()
        .seeds("127.0.0.1:5701", "127.0.0.1:5702")
        .liteMember(true)
        .service(Datasets.SERVICE)
        .build();
try (var c = LegioNode.start(config)) {
    var prices = Datasets.on(c).fromMap("prices");
    System.out.println(prices.count());           // 1, not recorded in the registry
    System.out.println(prices.values().count());  // 1, with a Dataset plan
}
```

The [three-JVM test](src/smoke/DatasetSmoke.java) creates the three processes
and also checks the read after C has left. A second trial enables the
registry and starts C and D in the same JVM. The two storage JVMs add `legio-raft` and vote without
loading the compute, coordination or Dataset JARs.

```shell
./gradlew :legio-dataset:moduleSmoke
```

## Request the count remotely

Install [`legio-dataset-client`](../legio-dataset-client/README.md) on the
requester, which can also submit plans with transformations, track
a job and find a decision again after a failure. In JPMS, declare
`requires io.fginc.legio.dataset.client;`. The engine module brings this client
as a transitive dependency.

```java
var client = new io.fginc.legio.dataset.client.DatasetClient(node.serviceDirectory());
long total = client.count("prices").join();
```

The client chooses an announced and available executor. Without a candidate, the
future fails with `No Dataset executor available`. A member can join the cluster
before the service is announced. The application can check
`node.serviceDirectory().targets(Datasets.SERVICE)` before the call.

## Guarantees of this stage

- The direct count of a stable map reads one partition at a time, by pages.
  If the primary or its generation changes during the read, the engine
  discards the partial total and reads the partition again within the operation timeout.
  Concurrent writes can change the result.
- `count()` and `countAsync()` on a map without transformation or publication
  keep neither plan nor result. If the coordinator is lost, the
  requester can run this read again. `countTracked()` keeps the tracking of the job.
- Plans with transformations, intermediate exchanges and tracked jobs
  use the Dataset engine. Only the members that announce Dataset
  receive its tasks. A member with only the compute module is not enough.
- The recovery of ordinary tracked actions stays tied to the primaries equipped
  with the engine. For a recovery that does not depend on storage, choose one of the
  actions below when you submit.

## Resume a job after the loss of C

The Dataset module also brings [legio-coordination](../legio-coordination/README.md).
Recovery requires explicit voters and [`legio-raft`](../legio-raft/README.md)
on the four members. Add it to the core on A and B, which store the data.
Dataset brings it at runtime on C and D. These two members
enable Dataset and store no partition. A, B and D vote. Configure
the four members before the first start, each with its own identifier.

```java
var builder = LegioConfig.builder().nodeId(id).cpVoters("A", "B", "D");
if (id.equals("C") || id.equals("D")) {
    builder.liteMember(true).service(Datasets.SERVICE);
}
// Complete the discovery and the ports as for the maps cluster.
```

Once the voters have met and replication is ready, submit on C.

```java
var job = Datasets.on(c).fromMap("prices").countRecoverable("prices-2026-12-25");
System.out.println(job.id());  // resume.prices-2026-12-25
```

The call returns after the plan is replicated to the quorum of the copies and the
submission is validated by a majority of the voters. If C disappears, D finds the job
in the registry and can resume it without any action from the requester. To read
the result on D, use the same key and the same plan again.

```java
var tracked = Datasets.on(d).fromMap("prices").countRecoverable("prices-2026-12-25");
long total = tracked.result().join();
var state = Datasets.on(d).job(tracked.id()).orElseThrow();
System.out.println(state.coordinator() + " / " + state.mandate());
```

- `countRecoverable` and `collectRecoverable` accept a stable key of 1 to 128
  ASCII letters, digits, dots, hyphens or underscores. Any difference between
  the serialized plans for the same key leads to a refusal. After a
  timeout on submission, use the key again to remove the doubt.
- Without a majority, a candidate or a valid plan, recovery waits. A
  new submission without configured voters is refused. The direct
  count and the maps keep their own availability rules.
- Use pure transformations and sources that can be read again. Tasks
  can be replayed and the reads of a map are not a
  snapshot. This mode ignores local caches and does not merge the
  accumulators of the requester. It excludes `publishing` and external writes.
- Canceling the future stops only the local wait. The validated
  results, the plans and the recovery keys are kept without automatic
  expiration. Plan for their storage. A plan written before an interruption of
  the submission can stay without a decision. The cleanup deletes it only
  when a decision makes it possible to rule out its reference. The simultaneous loss of all the JVMs
  without persistence of the data and of the registry is out of scope.

The [simulation](../legio-core/src/test/java/io/fginc/legio/sim/SimulatedDatasetRecoveryTest.java)
moves the plan, cuts C off, lets D finish, then brings C back with its old mandate.

```shell
./gradlew :legio-coordination:test :legio-core:simTest --tests '*SimulatedDatasetRecoveryTest'
```
