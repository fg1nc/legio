<!-- Keep in sync with README.fr.md. -->

# legio-backup

[Français](README.fr.md)

Add this module to the embedded member that runs a backup or a restore.
The server and the console already include it.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    runtimeOnly("io.fginc.legio:legio-persistence:$legioVersion")
    runtimeOnly("io.fginc.legio:legio-backup:$legioVersion")
}
```

The member finds the `MapArchive` provider through `ServiceLoader`, on the classpath
as well as on the module path. The other data members use
[legio-persistence](../legio-persistence/README.md) for the journal and the local
recovery of the persistent maps. Only the member that runs the backup or the
restore needs `legio-backup`.

## Back up and restore

1. Configure the [persistent maps](../docs/reference/maps.md#persistent-maps), then call
   `node.backupMaps(dir)` with a new or empty directory. The cluster suspends the
   writes during the copy. The module syncs the partition files to disk,
   checks that the cluster is still passive, then publishes the manifest last.
2. Keep the whole directory and leave it intact during the restore.
   On the target member, call `node.restoreMaps(dir)`. The number of partitions
   must match. By default, the target must make all the maps of the archive
   persistent. `RestoreMode.ALLOW_VOLATILE_MAPS` allows an import into memory.
3. Before it modifies the first partition, the module checks the manifest, the
   headers, the checksums, the counters and the total size. It then rereads
   the partitions in batches and waits for the confirmations of the replicas.
   If the network goes down during this second pass, some writes may
   already be visible. The error lists the confirmed and the uncertain partitions.
   The merge keeps the most recent version and can be run again.

The archives keep the `LGBK` version 1 partitions and the manifests of
versions 1 and 2. They exclude the write-behind queues and the Files trees.
For an exact copy, restore into an empty cluster.
After the restore, one more call restarts the
[unfinished durable batches](../legio-batch/README.md#on-blank-machines).

## SQL catalog

To back up a managed table and its rows together, turn on the two options
`--jdbc-persistent-catalog --persistent-maps=customers` on all the storage members
of both clusters. For an embedded member, configure
`LegioConfig.builder().persistentMaps(SqlMaps.DECLARED, "customers")` and add
`legio-sql` to the members that run the operations. Then use the same calls
`node.backupMaps(dir)` and `node.restoreMaps(dir)` as for the other maps.

The explicit configuration of the catalog does not depend on whether the JDBC port is open.
The pattern `*` selects no internal map. The copy of the catalog includes the
Java declarations and the managed definitions with their identity, their types, their key
and their constraints. The JDBC access rules and passwords stay in
the configuration of the target. A Java declaration alone does not make its map persistent.

The SQL provider checks that each managed table relies on a persistent map,
even an empty one. If not, the backup fails before the manifest is published.
The optional `catalog.N` properties of the v1 and v2 manifests identify the catalogs
checked in this way. Earlier backups stay readable. If an old managed
definition has no data entry in the archive, an empty table cannot be told apart
from an omitted volatile map. The restore then refuses the archive before the first write.

Restore a trusted archive into an empty cluster. The target member checks the
definitions before it modifies the partitions. It publishes the catalog after all the
replicas have confirmed the data. A network failure can leave part of the
rows, or part of the definitions if all the rows have already been confirmed.
Run the restore again with the same archive before you reopen JDBC access.
The merge keeps the most recent versions, without a global transaction.
`RestoreMode.ALLOW_VOLATILE_MAPS` allows an import into memory but cannot
make the catalog durable if the rows of a managed table stay volatile.
