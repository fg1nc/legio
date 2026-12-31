[Legio guides](../README.md) / Operations · [Français](operations.fr.md)

<!-- Keep in sync with operations.fr.md. -->

# Troubleshoot a cluster

To observe an existing cluster without changing the placement of the partitions, use the [`legio` HTTP client](../../legio-cli/README.md) if a [server](../../legio-server/README.md) is already available. The embedded console joins the cluster as a lite member by default. Use `--data` to host partitions. On a console that is already open, start with these read-only commands.

```text
members
info
persistence
```

Keep the time, the version, the members and their roles, the redundancy and the number of partitions affected. In shared logs, remove the secrets and the business values.

| Symptom | First check | Action |
| --- | --- | --- |
| Two processes each stay alone | Cluster name, port actually chosen and announced address | Check that both processes reach the same contact point and use distinct folders. A busy port can lead to the next port. |
| `AT_RISK` | Number of `ALIVE` data members | Plan at least `1 + LEGIO_BACKUP_COUNT` data members. A lite member hosts no copy. |
| A copy stays in `SYNCING` | Arrivals and departures, disk space, network errors | Stabilize the members and follow the catch-up before you remove another copy. |
| `WAITING` after a full stop | List of the expected members and recovery deadline | Restart the missing members with their original volumes. Keep the absent volumes for recovery. |
| Partition reported lost | Which copies are missing? | Look for the volumes or validate a backup on an isolated target. Accepting a loss resets the partitions concerned to empty. |
| Write refused | `PASSIVE` state, consistency threshold, capacity, disk synchronization errors | Identify the cause before you retry. After a synchronization error, check the disk before you restart the member. |
| Unknown result | Business identifier and result already observed | [Reconcile the operation](data.md) before any new attempt. |

Before a planned shutdown, follow the [maintenance guide](maintenance.md) to evacuate the copies and check that they are available on the other servers.

## Interpret a partition epoch after recovery

In `legio.clusterInfo().partitions()`, `PartitionInfo.epoch()` gives the highest epoch
reported for the partition. It lets a copy refuse the writes of a former
primary. A high value is therefore not enough to conclude that there was a failure. Check that
the copies are back to `ACTIVE`, the redundancy and the result of the operations.

An epoch stays in memory with no fixed expiry delay. If the only copy that knows it
restarts before passing it on, this epoch can disappear. If a copy communicates it
to the member that comes back, it can on the contrary survive the successive restart of all the
members. After a full stop, with no old exchange in transit, the members rebuild
the epochs. The journal of the persistent maps restores the versions of the entries. A lower
epoch after this recovery therefore does not, by itself, signal a loss of data.
The CP groups keep their Raft terms separately.

## HTTP diagnosis

Use the same version of the client and of the server (0.9.0 for the first public beta).
During an upgrade, see [which clients work with which servers](upgrade.md#clients-of-the-other-version).
Run the diagnosis from a terminal. If the server
requires authentication, give the file of the operator token in `LEGIO_TOKEN_FILE`.

```bash
legio --server https://noeud.example.org doctor --json
```

An exit code of `5` signals a detected anomaly. An `INCOMPLETE` report means that some
checks are unavailable. Read `checks.copies.status` all the same, and the other
[available checks](../../legio-cli/README.md#diagnostic-avec-doctor).
To reproduce the change from a degraded state to a healthy state without an existing server, run
`./gradlew demo -Pdemo=doctor` at the root of the repository.

If the responses slow down, compare the [TCP metrics](../../legio-metrics/README.md)
over the same interval. The ratio between the increases of `legio_tcp_request_seconds_total`
and of `legio_tcp_responses_total` gives the average time of the requests that received a response,
queueing and remote processing included. Without a response, this average is undefined.

## Go from the local machine to several machines

1. Note the [settings](../reference/configuration.md#configuration) that must agree, including the cluster name, partitions, replication, persistent maps and application classes.
2. Reserve the network of the members for trusted machines. Members can run tasks on their peers. Configure the cluster authentication and TLS encryption as described in the [security guide](../reference/security.md#security).
3. Check the listening address and the rights of the HTTP API separately. Do not infer any protection of the HTTP server from the configuration of the transport between members alone.
4. Before the first go-live, observe the loss of a member on a test platform, check the return to `SAFE` and [restore a backup](persistence.md) on a blank target.

[JMX and Prometheus indicators](../../legio-metrics/README.md) · [Kubernetes deployment](../../charts/legio/README.md) · [Back to the guide](../README.md)
