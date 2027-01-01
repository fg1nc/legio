<!-- Keep in sync with README.fr.md. -->

# 64-bit numeric identifiers

[Français](README.fr.md)

`LongIds` gives positive `long` values for a numeric key, for example an SQL
`BIGINT` column. For a text identifier that sorts by approximate date without a CP
group, the member and Nuntius keep `nextId()`.

## Use the generator

Add this Java 17 module to the application that asks for the identifiers.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio-ids:$legioVersion")
}
```

The cluster must provide [CP atomic references](../legio-cp/README.md#atomic-references).
For an embedded member, start for example three members with `cpMemberCount(3)` and
`legio-cp` at runtime. The server already includes this module. Once the group is formed,
pass the member or the client to the same Java method.

```java
import io.fginc.legio.api.Legio;
import io.fginc.legio.ids.LongIds;

final class Commandes {
    private final LongIds ids;

    Commandes(Legio legio) {
        ids = LongIds.on(legio);
    }

    long nouveauNumero() {
        return ids.nextLong();
    }
}
```

Keep one instance and share it between the threads. Each new instance that
serves a first identifier reserves its own block.

### From Nuntius

The client uses the `Capabilities.ATOMIC_REFERENCE` capability of the server and an operator
token. The remote application needs `legio-nuntius` and `legio-ids`.
The server uses its existing CP reference routes. Keep this token in a
trusted service: it also gives cluster administration rights.

```java
try (var client = io.fginc.legio.nuntius.Nuntius.connect(
        "https://legio.example.org", System.getenv("LEGIO_HTTP_TOKEN"))) {
    var ids = io.fginc.legio.ids.LongIds.on(client);
    long numero = ids.nextLong();
}
```

## Guarantees and limits

- **Uniqueness.** All the instances of the same cluster share a CP reference,
  `legio.long-ids.v1`. Reserve this name for the generator. Each instance reads the upper
  bound of the last block, then replaces it conditionally. A single caller wins
  a given block. This reservation stands in for the identity of the generator. There is no machine
  number to assign or to recycle.
- **Order.** The numbers strictly increase on the same instance, in the order
  of assignment. With two instances, A can produce 1, B produce 4,097, then A
  produce 2. A numeric sort across instances therefore does not give the chronology.
  Clock drift or a clock that goes backward changes no number.
- **Throughput.** Each block of 4,096 values costs one CP read and one conditional
  replacement if nobody reserves it in the meantime. The other calls in this block
  are local and serialized per instance. There is no limit per millisecond. The real
  cost depends on the throughput of the CP group and on contention. After 64 consecutive
  conflicts, the call throws `LegioException`. You can try again.
- **Network partition.** An instance can finish the block already confirmed, even without a connection.
  The next reservation requires a majority. If the reply is lost, the call
  propagates `UnknownOutcomeException` and hands out nothing from this attempt.
  Call `nextLong()` again. Gaps are possible.
- **Lifetime.** The values go from 1 to 9,223,372,036,854,775,807 inclusive.
  The last block is shorter. When the range is exhausted, `nextLong()`
  throws `IllegalStateException` instead of going back to zero. A process that stops
  abandons the unused values of its blocks. Never clone a JVM
  that contains a block in use.
- **Restart.** Uniqueness holds as long as the CP group keeps its state. For a
  full stop, use [fixed voters with persistence](../legio-coordination/README.md#configure-the-voters)
  and keep their Raft logs. Restoring the maps alone does not bring back
  this reference. Erasing or modifying the bound, starting again from empty or
  old logs, or using another cluster exposes you to duplicates.

## Verification

```bash
./gradlew :legio-ids:test :legio-server:test --tests '*LongIdsClusterTest'
```

The server test shares the generator between several threads on two
members and a Nuntius client, moves a clock backward and restarts the three
voters with their data directories.
