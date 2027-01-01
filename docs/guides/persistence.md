[Legio guides](../README.md) / Persistence · [Français](persistence.fr.md)

<!-- Keep in sync with persistence.fr.md. -->

# Check a restart and a restore

Replication keeps another copy while the cluster lives. To read a map again after **all** its members have stopped, configure its persistence on every data member. A separate backup lets you rebuild the persistent maps in another cluster.

## 1. Create an order and back it up

Open a terminal at the repository root, with no existing Legio settings. This exercise uses new temporary directories. Keep the same terminal for the three steps.

```bash
./gradlew :legio-console:installDist
console="$PWD/legio-console/build/install/legio-console/bin/legio-console"
atelier="$(mktemp -d)"
export LEGIO_CLUSTER_NAME=atelier-persistant LEGIO_MULTICAST=false
export LEGIO_BIND_ADDRESS=127.0.0.1 LEGIO_DATA_DIR="$atelier/membre"
export LEGIO_PERSISTENT_MAPS=commandes LEGIO_PERSISTENCE_SYNC=always
export LEGIO_BACKUP_DIR="$atelier/sauvegardes"
"$console" --data
```

```text
use commandes
put A Paris
get A
persistence
backup essai
quit
```

Check `Paris`, the state `SERVING` and a backup `essai` with one entry. The backup folder must be new or empty. During the copy, the cluster switches to `PASSIVE` for a while and refuses writes. In operations, plan this interruption and keep a copy of the backup outside the member’s volume.

## 2. Restart with the same folder

Run `"$console" --data` again in the shell, without changing the variables. In the console, run the following three commands.

```text
persistence
get commandes A
quit
```

The recovery line must report one entry read back and the query must answer `Paris`. This step uses the member’s journal. It does not need the backup `essai`.

## 3. Restore on an empty target

The next process uses a new identity and an empty directory. It keeps the same number of partitions, the same declaration of persistent maps and the access to the backup.

```bash
LEGIO_CLUSTER_NAME=verification LEGIO_DATA_DIR="$atelier/cible" "$console" --data
```

```text
restore essai
get commandes A
quit
```

Check one restored entry and `Paris`. To validate a real backup, also compare the numbers of entries and reference business values. On a target that is not empty, the restore **merges** the versions. Recent values can therefore remain, and old deletions whose tombstones have expired can be undone.

## Recover copies set aside

A member that comes back after the others have run without it may [set its copies aside](../reference/maps.md#copies-set-aside). Its `ERROR` log gives the directory. These copies can hold confirmed writes that no other member has. They can also hold entries removed since.

Work on a copy of the directory. Start a member alone on it, with a cluster name of its own. Give it the same persistent maps and the same number of partitions as the cluster, and no `MapStore`.

```bash
cp -a "<data dir>/maps/set-aside/<UTC time>" "$atelier/relecture"
LEGIO_CLUSTER_NAME=relecture LEGIO_DATA_DIR="$atelier/lecteur" \
  LEGIO_PERSISTENCE_DIR="$atelier/relecture" "$console" --data
```

```text
get commandes A
backup mises-de-cote
quit
```

Compare the values with those of the cluster. Copy the backup to the backup folder of a member, then run `restore mises-de-cote` on it. The newest version of each entry wins. An entry removed for longer than `tombstoneTtl` comes back: remove it again. If several members set copies aside, repeat for each.

## Choose what must survive

- `always` waits for the disk sync. `interval`, the default, syncs periodically with an interval of 100 ms. A power cut can then lose recent writes. `none` lets the system decide when to sync.
- Keep the data folder and its identity on a durable volume of its own for each member. The temporary folder of the exercise is only suitable for a trial.
- `LEGIO_FILES_STORE=disk` stores the file blocks. After a full stop, the blocks alone do not let you find the names and the tree again. The backup of the persistent maps is not a backup of the files.

[Recovery reference](../reference/maps.md#persistent-maps) · [Files](../reference/files.md#files) · [Next: operations](operations.md)
