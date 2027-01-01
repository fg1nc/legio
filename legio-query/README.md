<!-- Keep in sync with README.fr.md. -->

# legio-query

[Français](README.fr.md)

Install this module on **each data member** and on the members that
run Java queries, from the first start of the cluster. This choice also
covers the future primaries after a migration. The server and
console distributions already load it through `legio-compute`.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    implementation("io.fginc.legio:legio-query:$legioVersion")
}
```

Use the same version on all members. In a modular application,
declare `requires io.fginc.legio.query;`. If your attributes are read by reflection
in a private package, open this package to `io.fginc.legio.query` in addition to the access
that the serializer requires. The provider is discovered by `ServiceLoader`,
without enabling a compute service.

## First query

```java
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.query.Aggregators;
import io.fginc.legio.query.Predicates;

var cities = MapConfig.builder().index("this", MapConfig.IndexType.HASH).build();
var config = LegioConfig.builder().map("cities", cities).build();
try (var member = LegioNode.start(config)) {
    var map = member.<String, String>memberMap("cities");
    map.put("fr", "Paris");
    long paris = map.aggregate(Aggregators.count(), Predicates.equal("this", "Paris"));
    System.out.println(paris);  // 1
}
```

Without an index, the primaries scan the entries. The predicate applies to the
candidates in both cases. Each primary must know the classes of the
data and of the code sent. The deserialization rules of the member still
apply. Encrypted maps refuse distributed queries and indexes.

## Choose the modules

- With the core alone, simple reads and writes, atomic operations
  on a key, `entrySet()` and reading by pages stay available. An index
  declared without a provider prevents startup.
- The overloads of `values`, `keySet` and `entrySet` with a predicate, as well as
  `project` and `aggregate`, require the provider. If a primary does not
  have it, the query fails with a diagnostic that names `legio-query`.
- The portable queries of [legio-compute](../legio-compute/README.md)
  filter and project the pages on the caller. They can therefore read
  a storage-only primary. Their aggregations run on the primaries
  and also require this module on the data members.

## Source migration

Replace the imports `io.fginc.legio.Predicates` and `io.fginc.legio.Aggregators` with
those of the example, including the static imports. Keep `io.fginc.legio.Projection`,
`io.fginc.legio.EntryPredicate`, `io.fginc.legio.Aggregator` and the calls on `LegioMap`.
Recompile the consumers and start the members together at the same version.
The classes of the serialized queries have changed package.

[Predicates, projections and indexes](../docs/reference/maps.md#queries)
