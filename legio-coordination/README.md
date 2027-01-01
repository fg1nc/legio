<!-- Keep in sync with README.fr.md. -->

# legio-coordination

[Français](README.fr.md)

An engine uses `Mandates` to decide which member can validate the progress
of a job. The module depends on the public contracts of the core. It knows neither the
format of the plans nor how to recompute a partition.

## Configure the voters

Set `nodeId` on each voter (`LEGIO_NODE_ID`). Declare the same list `cpVoters("A", "B", "D")`
(`LEGIO_CP_VOTERS=A,B,D`) on **all** the members, including the clients of the registry. The list applies to
all the CP groups of the cluster. It replaces the automatic selection through
`cpMemberCount`. A member without partitions can vote. A member without an engine
can replicate the registry if you add [`legio-raft`](../legio-raft/README.md)
to the core. On members equipped with `legio-coordination`, Gradle and Maven
bring this dependency at runtime.

At least three distinct identifiers are needed. All the voters must
meet at the first startup. After that, two out of three are enough to validate
a decision. A suspected failure never changes the list.

The Raft log persists on the data members configured with persistent
maps. A member without partitions keeps its log in memory. After
a restart with an empty log, the same `nodeId` does not bring back the lost
vote. If the voters must take their place again after a restart, choose
data members with persistence. The scenario with A, B and D tests the loss
of a member during the life of the cluster.

## Decisions

The core provides `EngineHost.Registry`, a private space per service name and
version, in the Raft group `legio.engines`. The registry compares and replaces
a record and updates the index of the active jobs in the same transaction.
This decision is replicated by a dedicated state machine in `legio-raft`.
The CP maps of the application give no access to these entries. The module
[`legio-cp`](../legio-cp/README.md) is optional for a voter that takes part
only in the coordination of the engines. The old logs and snapshots
of the registry are not compatible with this format.

- `create` associates a free key with the plan, the member and mandate 1.
- `claim` compares the state read and increments the mandate at the transfer.
- `publish` requires the same owner, the same mandate and the same revision.
  A final decision closes the job and removes it from the active index.
- `forget` erases the record, if it has not changed since it was read. The key becomes free again.
- After a lost response, read the decision again. The time elapsed does not allow
  you to conclude that the write failed.

The engine checks the availability and the replication of the referenced objects.
External effects require their own deduplication guarantees.
See [Dataset recovery](../legio-dataset/README.md#resume-a-job-after-the-loss-of-c).
