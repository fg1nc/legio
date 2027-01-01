<!-- Keep in sync with README.fr.md. -->

# legio-query-cache

[Français](README.fr.md)

A local, read-only view of the entries of a map that match a predicate. The cluster keeps it up to date. A
read makes no request. Java 17, with `legio-api` as the only dependency: the view works on a member and with the
Nuntius client.

```kotlin
implementation("io.fginc.legio:legio-query-cache:$version")
```

```java
LegioMap<String, String> orders = legio.map("orders");           // a member, or Nuntius.connect(uri, token)
try (QueryCache<String, String> late = QueryCache.open("late", orders, new MapPredicate("this = 'late'"))) {
    if (!late.awaitReady(Duration.ofSeconds(10))) return;
    String order = late.get("order-7");                          // null: not late
}
```

- A view is `LOADING`, then `READY`. It becomes `STALE` when changes may be missing, answers with the last known
  entries and loads again by itself. It ends `CLOSED`.
- It holds at most 10,000 entries, or the `maxEntries` given to `open`. One entry too many closes it, with the reason in
  `status().cause()`.
- Close each view: `close()` stops the updates on the members and frees the entries.
- The name is used in the messages and in the log. Two views with the same name are independent.

Read consistency, costs and limits are described in
[Query cache](../docs/reference/maps.md#query-cache).

The [failover test on three members](../legio-collections/src/test/java/io/fginc/legio/collections/DurableQueueTest.java)
abruptly stops the JVM that owns an order. It checks that the view finds
only the late orders again, after status changes and a removal.
The view lets you read the current state again. It can miss the intermediate states.

```sh
./gradlew :legio-collections:test --tests '*DurableQueueTest'
./gradlew :legio-query-cache:test :legio-server:test --tests '*FollowTest' --tests '*CommonMapContractTest' :legio-core:simTest --tests '*FollowSimulationTest'
```
