<!-- Keep in sync with README.fr.md. -->

# legio-persistence

[Français](README.fr.md)

Add this module to the data members that keep [persistent maps](../docs/reference/maps.md#persistent-maps)
or [file blocks on disk](../docs/reference/files.md#blocks-on-disk). The server, the console and the examples
already include it. For an embedded member, use the same version as the core.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$version")
    runtimeOnly("io.fginc.legio:legio-persistence:$version")
}
```

For a first trial, give each member its own data directory.
Keep this directory and the name of the cluster at restart.

```sh
export LEGIO_DATA_DIR="$PWD/member-a"
export LEGIO_PERSISTENT_MAPS=commandes
export LEGIO_PERSISTENCE_SYNC=always
```

To store the blocks on disk too, set `LEGIO_FILES_STORE=disk`.
The provider selected by `PersistenceProvider` must be unique. If the member
asks for persistence and the module is missing, the startup fails. In-memory
storage and the preservation of the member identity stay autonomous.

The module locks the directories, writes each mutation to the journal before it applies it
and rereads the snapshots and the journals at startup. It verifies the
checksums and tries to move the damaged files to `corrupt/`.
If the move fails, it tries to delete the file. Its warnings
give the result for each file. The member reports the affected
partitions, orders the mutations, replicates the entries and decides when to serve them
again.
The format of the files is unchanged.

When a member comes back too late to serve its copies, the module keeps them in `set-aside/`
if they may contain writes that the others do not have.
See [Copies set aside](../docs/reference/maps.md#copies-set-aside).

For a copy that does not depend on the disk of the member, add [legio-backup](../legio-backup/README.md)
to the member that runs the backup. The [recovery guide](../docs/guides/persistence.md)
shows how to test a restart and a restore.

```sh
./gradlew :legio-persistence:test :legio-core:test --tests '*DurablePartitionStore*Test' --tests '*RestartTest' :legio-core:simTest --tests '*PersistenceSimulationTest'
```
