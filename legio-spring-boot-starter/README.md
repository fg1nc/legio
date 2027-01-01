<!-- Keep in sync with README.fr.md. -->

# legio-spring-boot-starter

[Français](README.fr.md)

A Spring Boot application can inject a `LegioNode` as soon as the context starts.
By default, the starter starts a single local node, without automatic discovery of other nodes.
When the context closes, Spring calls `LegioNode.close()` to transfer the partitions
to the other members, leave the cluster and free the port and the directory of the member.

## Installation and injection

With Java 25 and Spring Boot 4.2.1, add the dependency in `build.gradle.kts`.

Use the [version of the cluster](../docs/REFERENCE.md#gradle-dependency-and-publishing).

```kotlin
dependencies {
    implementation("io.fginc.legio:legio-spring-boot-starter:$legioVersion")
}
```

The starter brings `io.fginc.legio:legio` and `spring-boot-starter`. Only this optional module
depends on Spring. Its JPMS name is `io.fginc.legio.spring.boot`. To run the application
on the module path, add `requires io.fginc.legio.spring.boot;` in `module-info.java`
and start the JVM with `--add-modules ALL-MODULE-PATH` to load the dependencies
of Spring's automatic modules, including Commons Logging. The usual start of
Spring Boot on the class path requires no additional option.

In an application annotated with `@SpringBootApplication`, inject the node through the constructor.
The services of the context share the same instance. Let Spring close it.

```java
import io.fginc.legio.LegioNode;
import java.util.Map;
import org.springframework.stereotype.Service;

@Service
class Orders {
    private final Map<String, String> statuses;

    Orders(LegioNode node) {
        statuses = node.memberMap("orders");
    }

    void markReady(String id) {
        statuses.put(id, "ready");
    }

    String status(String id) {
        return statuses.get(id);
    }
}
```

## Properties

Example configuration for a first local member in `application.yaml`.

```yaml
legio:
  cluster-name: orders
  port: 5801
  port-auto-increment: false
  data-dir: ./data/member-1
```

To start a second member on the same machine, keep the name of the cluster,
choose the port `5802` and the directory `./data/member-2`, then add
`legio.seeds=127.0.0.1:5801`.

| Property | Default | Effect |
| --- | --- | --- |
| `legio.enabled` | `true` | Enables the automatic creation of the node. |
| `legio.cluster-name` | `legio` | Name shared by the members of the cluster. |
| `legio.bind-address` | `127.0.0.1` | TCP listening address. |
| `legio.port` | `5701` | First TCP port tried. |
| `legio.port-auto-increment` | `true` | Tries the following ports if the first one is taken. |
| `legio.seeds` | Empty list | Members to contact, a YAML list or `host:port` addresses separated by commas. |
| `legio.multicast` | `false` | Enables multicast discovery. |
| `legio.backup-count` | `1` | Additional copies per partition. |
| `legio.data-dir` | `~/.legio/<cluster>/node-<n>` | Directory reserved for the member, to find its identity again at restart. |
| `legio.cluster-secret` | None | Shared secret to authenticate the members, at least 16 characters. |
| `legio.java-serialization-allow` | Empty list | Classes or patterns (`com.acme.*`) that Java deserialization accepts in addition to the JDK and Legio, for example cached `Serializable` values. |

Spring Boot binds these properties at startup. The starter does not read directly
all the `LEGIO_*` variables of the core. To provide a secret, use for example
`legio.cluster-secret=${CLUSTER_SECRET}` in `application.properties`. The secret alone
does not encrypt the exchanges. To configure TLS, provide your own node.

## Spring cache

With `@EnableCaching`, the starter declares a `CacheManager` backed by Legio. The annotations
`@Cacheable`, `@CachePut`, `@CacheEvict` and `@Caching` work as with Caffeine or
Hazelcast. Each cache is a Legio map named `cache.<name>`. All the instances of
the application that join the same cluster therefore share its entries, kept with their
copies on the members. An optional near cache serves repeated reads from the memory
of the JVM.

```java
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.stereotype.Service;

@SpringBootApplication
@EnableCaching
class ShopApplication {}

@Service
class Catalog {
    @Cacheable("products")
    Product product(long id) {
        return database.load(id); // only once for all the instances
    }

    @Cacheable(cacheNames = "reports", sync = true)
    Report report(LocalDate day) {
        return database.dailyReport(day); // a single computation even under concurrency
    }

    @CacheEvict(cacheNames = "products", key = "#id")
    void rename(long id, String name) {
        database.rename(id, name);
    }
}
```

```yaml
legio:
  cache:
    defaults:
      time-to-live: 10m
    caches:
      products:
        max-size: 50000
        near-cache:
          enabled: true
      reports:
        time-to-live: 1h
```

| Property | Default | Effect |
| --- | --- | --- |
| `legio.cache.enabled` | `true` | Declares the `CacheManager` when the application enables caching. |
| `legio.cache.map-prefix` | `cache.` | Prefix of the map name of each cache. |
| `legio.cache.allow-null-values` | `true` | Caches a `null` result. Otherwise, storing it is refused. |
| `legio.cache.dynamic` | `true` | Creates a cache at its first use. With `false`, only the `cache-names` exist. |
| `legio.cache.cache-names` | Empty list | Caches created at startup. |
| `legio.cache.sync-timeout` | `2m` | Maximum wait for a `sync = true` computation run by a member that is still present. Beyond it, another member computes. |
| `legio.cache.defaults.time-to-live` | None | Lifetime of each entry after it is written. |
| `legio.cache.defaults.max-size` | None | Entries kept per member before the least recently read ones are evicted. |
| `legio.cache.defaults.near-cache.enabled` | `false` | Keeps the entries read in the JVM. |
| `legio.cache.defaults.near-cache.max-size` | `10000` | Entries kept in the JVM. |
| `legio.cache.defaults.near-cache.time-to-live` | `5m` | Maximum time an entry stays in the JVM. |
| `legio.cache.caches.<name>.*` | Default values | Same settings for one cache, with priority over `defaults`. |

To turn the cache off, use `legio.cache.enabled=false`. A `CacheManager` declared by
the application replaces that of the starter. Without `@EnableCaching`, the starter declares none.

**Semantics.** `put` writes with `set` and the lifetime of the cache. `get(key, Callable)` and
`@Cacheable(sync = true)` compute an absent value only once for the whole cluster. In the
JVM, simultaneous calls for the same key wait for the first one. Between instances, the call that
records its reservation of the key (`putIfAbsent` in a companion map) computes, and the others
wait for the value to be written. `retrieve` answers asynchronously on a virtual thread.
Composite `SimpleKey` keys are supported. The values go through the serializer of
Legio. Records, enums and the types of the JDK need no setting. The other
`Serializable` objects require `legio.java-serialization-allow`.

**Failures.** A read and a `put` are retried by themselves after a lost response. When the outcome
of a `putIfAbsent` stays uncertain, the cache reads the entry again before it retries. An `evict` whose
outcome is uncertain is run again. At worst, it removes a value written in the meantime. If the member
that computes a `sync` value leaves the cluster, through a shutdown or a failure, its reservation is
removed as soon as its departure is known. Another member then computes the value. A reservation
also expires after `sync-timeout`, which bounds the wait behind a blocked member. A longer
computation can therefore be started twice. If the computation throws an exception, the calls of the same JVM
receive it. The other instances start the computation again.

**Metrics.** With `spring-boot-cache` and Micrometer, each cache publishes `cache.gets` (`hit`,
`miss`) and `cache.puts`, counted by the JVM. It also publishes `cache.size` and `cache.evictions` for the
entries held by the member, as well as `cache.removals` by `evict` and `cache.loads` for the values
computed in the JVM. Caches created on demand are registered too.

**Node provided by the application.** The lifetime goes with each write, so it applies
on all the nodes. The maximum size and the near cache are map settings, to give
when the node starts: `cacheProperties.mapConfigs().forEach(builder::map)`. The starter does this
for the node that it starts.

The demo `./gradlew demo -Pdemo=spring-cache` shows two instances that share their cache,
ten simultaneous calls for a single computation, expiration, an eviction, the near cache and the
loss of a member without a new computation.

## Provide your own node

As soon as the application declares a bean of type `LegioNode`, the starter leaves everything to it,
including the configuration and the life cycle. This example uses the configuration
of the core through environment variables.

```java
import io.fginc.legio.LegioNode;
import io.fginc.legio.LegioConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class GridConfiguration {
    @Bean(destroyMethod = "close")
    LegioNode applicationNode() {
        return LegioNode.start(LegioConfig.fromEnvironment());
    }
}
```

If the node belongs to another component that already stops it, use
`@Bean(destroyMethod = "")` so that Spring leaves it open.

## Local check

```sh
./gradlew :legio-spring-boot-starter:check :legio-spring-boot-starter:javadoc
./gradlew :legio-core:dependencies --configuration runtimeClasspath
```

The tests load the starter through the discovery mechanism of Spring Boot. They check
the injection, the replacement of the node, the deactivation, the rejection of an invalid port,
the connection to an existing member and the reopening on the same port with the same identity.
For the cache, they check two Spring contexts that share their entries, a single computation
for ten simultaneous `sync` calls on two nodes, the takeover of the computation after the failure of the member
that was computing, the lifetime, `null`, `SimpleKey`, `clear`, the near cache and the metrics.
The runtime dependency graph of the core stays empty.
