<!-- Keep in sync with README.fr.md. -->

# legio-cp

[Français](README.fr.md)

This module provides coordination sessions, fenced locks, semaphores,
atomic counters and references, countdown latches, and CP maps with transactions over several keys.
The server and the console include it. For an embedded member, add it at
runtime with the same version as the core. It brings
[`legio-raft`](../legio-raft/README.md) at runtime.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    runtimeOnly("io.fginc.legio:legio-cp:$legioVersion")
}
```

## First use

1. Install the module on all the voters and on each member that calls the
   structures, including the lite members. With automatic replacement,
   each data member can become a voter.
2. Choose the same configuration on each member. To begin, set
   `cpMemberCount(3)` and start three connected data members together.
   For a fixed list, see [the configuration of the voters](../legio-coordination/README.md#configure-the-voters).
3. Wait until the groups have formed. A call such as
   `node.cp().atomicLong("orders").incrementAndGet()` requires a majority.
   The [CP mode examples](../docs/reference/cluster.md#cp-mode-raft) explain in detail the renewal
   of the sessions, the tokens and the transactions.

`node.cp().enabled()` tells whether Raft is configured. Monitoring of the groups and
replication of the internal registry `legio.engines` with fixed voters are available
with only `legio-raft` in addition to the core. Without the provider, a call to a user structure
reports the missing module. Sessions stay closed until the first use.

## Locks

```java
FencedLock verrou = node.cp().lock("orders");
try {
    long jeton = verrou.lockInterruptibly(); // an interruption leaves the queue
    try {
        stockage.ecrire(commande, jeton);
    } finally {
        verrou.unlock();
    }
} catch (InterruptedException e) {
    // nothing is held
}
```

`isLockedByCurrentThread()`, `getLockCount()` and `getFence()` answer for the calling thread. The group confirms the
ownership: a lock lost with the session is never reported as held.

The [reference](../docs/reference/cluster.md#lock-ownership-and-interruption) details the answers without
ownership, an interruption at the same time as the grant, and access over HTTP.

## Atomic counters

```java
CpAtomicLong stock = node.cp().atomicLong("stock");
stock.set(100);
long remplace = stock.getAndSet(80);                      // 100
long reste = stock.alterAndGet(n -> Math.max(0, n - 30)); // 50
stock.decrementAndGetAsync().thenAccept(n -> LOG.info("Left {}", n));
```

A confirmed change is applied only once, even if the leader falls before it answers. A
change that was sent and got no answer throws `UnknownOutcomeException`: read the value again before you
retry.

The function of `alter`, `alterAndGet` or `getAndAlter` stays in the JVM of the caller, which reads the value
and then replaces it with `compareAndSet`. The function can therefore run several times and must have no side
effect. No copy of the group executes it.

The [reference](../docs/reference/cluster.md#atomic-counters) details the cost, the failures, the
bounds of the asynchronous calls and access over HTTP.

## Semaphore permits

```java
CpSemaphore connexions = node.cp().semaphore("connections");
connexions.init(10);
connexions.reducePermits(6);          // 4 at a time, as soon as enough are given back
connexions.increasePermits(6);        // those that wait go on
int pris = connexions.drainPermits(); // takes what is free, without waiting
connexions.release(pris);
```

A reduction takes nothing back from those that hold a permit: `availablePermits()` falls below 0, and the permits
given back first fill this gap. A change that would take the total outside 0 to `Integer.MAX_VALUE` is refused.

The [reference](../docs/reference/cluster.md#semaphore-permits) details the bounds, the waits, the failures
and access over HTTP.

## Atomic references

```java
LegioReference<String> actif = node.atomicReference("active-price-list");
boolean gagne = actif.compareAndSet(null, "2026-12"); // true for a single caller
String remplace = actif.getAndSet("2027-01");         // "2026-12"
```

The value is a text of at most 64 KiB, or a business type with a `Codec`. The comparison is made on the
encoded bytes. The same contract is also available through Nuntius. The
[reference](../docs/reference/cluster.md#atomic-references) details `null`, the codecs and the failures.

## Countdown latches

```java
LegioCountDownLatch chargements = node.countDownLatch("loads-2026-12-31");
chargements.trySetCount(3);                                       // before the three loads start
chargements.countDown();                                          // each load, once, when it is done
boolean complet = chargements.await(Duration.ofMinutes(5));       // false: some are missing
```

At zero, all those that wait go on, on all the members. Another round can then open under the same name,
without mixing with the previous one. The count belongs to no member: if one of them dies before it counts, only the
limit of `await` ends the wait. The same contract is also available through Nuntius. The
[reference](../docs/reference/cluster.md#count-down-latches) details the rounds and the failures.

## CP maps

```java
CpMap<String, String> reglages = node.cp().map("settings");
String present = reglages.putIfAbsent("closing-day", "5"); // null: this call created the key
reglages.set("closing-day", "6");                          // without bringing back the old value
reglages.delete("closing-day");
```

The group decides `putIfAbsent` in a single command: among concurrent calls, only one creates the key and the
others receive its value. If no answer arrives, the write throws `UnknownOutcomeException`: read the key again before you retry.
The [reference](../docs/reference/cluster.md#cp-maps-and-transactions) also describes the transactions over several keys.

## Groups and recovery

The `MemberConsensus` provider registers `cp-structures` and `legio.cp.maps`
before the member enters the cluster. `legio-raft` handles the elections, the replication,
the log and the snapshots. The state machines of the module interpret the
commands and the responses. Observation requests create no session.

The engine registry keeps its own state machine, separate from the CP maps.
Its format changes with this extraction. Start a new cluster with empty
data directories. Recovery of a registry from the previous version
and mixed-version clusters are not supported.

## Verification

```sh
./gradlew :legio-cp:check :legio-core:test --tests '*Cp*Test' --tests '*EngineRegistryTest'
./gradlew :legio-core:simTest --tests '*SimulatedCp*' --tests '*SimulatedDatasetRecoveryTest' --tests '*SimulatedStreamExactlyOnceTest'
./gradlew :legio-core:moduleSmoke :legio-dataset:moduleSmoke :legio-server:providerSmoke
```

The Dataset scenario uses voters whose module path contains only
`io.fginc.legio`, `io.fginc.legio.api` and `io.fginc.legio.raft`. They replicate the registry without loading `legio-cp`.
