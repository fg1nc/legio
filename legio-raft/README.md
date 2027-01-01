<!-- Keep in sync with README.fr.md. -->

# legio-raft

[Français](README.fr.md)

This module replicates decisions among the voters of a cluster. It handles the
formation of the groups, the elections, the linearizable reads, the log and
the snapshots. It also provides the private registry of the engines with fixed voters.

## Choose the dependencies

| Role of the embedded member | Dependencies to add to the core |
|---|---|
| Map storage without CP configuration | None |
| Member configured with `cpVoters` or a positive `cpMemberCount` | `legio-raft` |
| Voter or caller of the CP structures | [`legio-cp`](../legio-cp/README.md), which brings `legio-raft` |
| Dataset or Streaming execution | The engine brings `legio-raft` through [`legio-coordination`](../legio-coordination/README.md) |

The server and the console include both modules. The presence of their JARs
triggers no election. The member loads the consensus provider
only if the configuration enables CP. If the provider is absent, startup fails
before the connections open and the message names `legio-raft`.

## Start a storage voter

For a first use with fixed voters, add these dependencies
on the storage members A and B.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    runtimeOnly("io.fginc.legio:legio-raft:$legioVersion")
}
```

Give each member a unique identifier. Declare the same set of
voters on all the members of the cluster, including the clients of the registry.
For example, for member A in the [Dataset recovery scenario](../legio-dataset/README.md#resume-a-job-after-the-loss-of-c), use
`LegioConfig.builder().nodeId("A").cpVoters("A", "B", "D")`.
During the initial formation, A, B and D must meet. After that, two
voters are enough to validate a decision.

On a voter without CP structures, `node.cp().groups()` displays `metadata` and
`legio.engines`. A lock request reports that `legio-cp` is missing.
With automatic selection through `cpMemberCount`, the engine registry
stays disabled.

To survive an outage of all the voters, use data members
with persistent maps and a separate durable directory per voter.
A member identifier alone restores neither the vote nor the log.
See the [recovery conditions](../legio-coordination/README.md#configure-the-voters).

## Verification

```sh
./gradlew :legio-raft:check :legio-core:moduleSmoke :legio-dataset:moduleSmoke :legio-server:providerSmoke
./gradlew :legio-core:test --tests '*Raft*Test' --tests '*MessageFormatsTest' --tests '*EngineRegistryTest'
./gradlew :legio-core:simTest --tests '*SimulatedRegistryRestartTest' --tests '*SimulatedRaft*' --tests '*SimulatedDatasetRecoveryTest' --tests '*SimulatedStreamExactlyOnceTest'
```
