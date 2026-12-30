[Legio guides](../README.md) / Data · [Français](data.fr.md)

<!-- Keep in sync with data.fr.md. -->

# Choose the consistency level of a map

A key determines its partition. By default, Legio spreads 271 partitions and tries to place one backup copy of each partition on another member. `LEGIO_BACKUP_COUNT` sets the number of backups. The data members must share this setting.

The choice is made **per operation on a key**. In this excerpt, `legio` is a started instance, `LegioMap` comes from `io.fginc.legio` and `Consistency` from `io.fginc.legio.api`.

```java
LegioMap<String, String> commandes = legio.memberMap("commandes");
var majorite = commandes.withConsistency(Consistency.QUORUM);
majorite.set("A", "payée");
String etat = majorite.get("A");
```

The view `majorite` keeps the requested level. The variable `commandes` keeps its original settings. Iterating over the map or calling `clear` through this view does not become a transaction.

## How many members must answer?

| Choice | With one backup | With two backups | Consequence |
| --- | --- | --- | --- |
| Default | The primary tolerates a replication failure | Same | A read can return an old value during a network partition |
| `ONE` | 1 | 1 | The primary replicates in the background |
| `QUORUM` | 2 | 2 | The strict majority of the configured copies must answer |
| `ALL` | 2 | 3 | A single missing copy can block the operation |
| `AVAILABLE` | Up to 2 | Up to 3 | All the copies possible in the current view must answer |

With two members and one backup, losing a member makes `QUORUM` unreachable. With three members and two backups, two answers are still enough for this level. These thresholds count the primary. The `SAFE` redundancy describes where the copies are placed. It guarantees no global transaction across keys.

```bash
./gradlew demo -Pdemo=consistency
./gradlew demo -Pdemo=redundancy
```

The first demo compares `QUORUM` and `ALL` during an outage. The second shows how the copies are rebuilt after a member is lost.

## What to do if the outcome of a write is unknown?

A timeout can occur **after** the write is applied. If you receive `UnknownOutcomeException`, keep the identifier of the operation and check the business state before you decide to retry. For example, after a debit, look for its identifier in the debit journal. The current balance alone does not tell you whether this particular operation succeeded. Design external effects so that a duplicate has no consequence.

[Reference of the levels](../reference/maps.md#consistency-per-operation) · [Next: compute in Java](compute.md)
