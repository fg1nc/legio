<!-- Keep in sync with README.fr.md. -->

# legio-jcache

[Français](README.fr.md)

JCache provider (JSR-107, `javax.cache`) of Legio (JPMS module `io.fginc.legio.jcache`): the standard cache
API of Java, as with Caffeine, Ehcache or Hazelcast, with Legio maps behind it.
A cache is shared by all the members of the cluster. Runtime dependencies: `legio-core`,
slf4j and `javax.cache:cache-api` 1.1.1. The core stays without dependencies.

```java
CachingProvider provider = Caching.getCachingProvider();      // found by the ServiceLoader
CacheManager manager = provider.getCacheManager();             // starts a node (LEGIO_* variables)
Cache<String, Price> prices = manager.createCache("prices", new MutableConfiguration<String, Price>()
        .setTypes(String.class, Price.class)
        .setExpiryPolicyFactory(CreatedExpiryPolicy.factoryOf(Duration.FIVE_MINUTES))
        .setReadThrough(true)
        .setCacheLoaderFactory(FactoryBuilder.factoryOf(new PriceLoader())));

prices.get("EUR");                                             // loaded once, read by all the members
prices.invoke("EUR", new AddSpread(), 0.002);                  // atomic, on the primary of the key
```

Demo: `./gradlew demo -Pdemo=jcache` (cache shared by two nodes, expiration, listener,
atomic counter with an `EntryProcessor`, node killed without loss).

## Configuration

- **On a node of the application.** The `legio.instance` property
  (`LegioCachingProvider.LEGIO_INSTANCE`) gives the manager the `Legio` to use; the manager
  never stops it.

    ```java
    Properties properties = new Properties();
    properties.put(LegioCachingProvider.LEGIO_INSTANCE, legio);
    CacheManager manager = provider.getCacheManager(URI.create("legio:orders"), null, properties);
    ```

- **On a node of the manager.** Without this property, the manager starts its node when
  the first cache is created and stops it at `close()`. Settings: the environment variables
  `LEGIO_*`, then the system properties `LEGIO_*`, then the `LEGIO_*` properties given to the
  manager. This node also accepts the `javax.cache.**` exceptions in deserialization.
- **One manager per URI and class loader** (default URI: `legio:default`).
- **Cache name.** The cache `prices` is the Legio map `jcache:prices`. Two members that create a
  cache with the same name share its entries. Each member creates the cache that it uses, with its
  configuration (loader, writer, expiration, listeners). `getCache` sees only the caches created
  by this manager.
- **Values.** Storage is by value only: `setStoreByValue(false)` is refused
  (`UnsupportedOperationException`). The values go through the serializer of the node. As for
  any Legio map, the members need their classes. Classes serialized by Java must
  be allowed (`LEGIO_JAVA_SERIALIZATION_ALLOW`).
- **Module.** `cache-api` has no module name: on the module path, it is the automatic
  module `cache.api`, which `io.fginc.legio.jcache` requires. Gradle leaves it on the class
  path; `legio-examples` shows an artifact transform that gives it this name.

## Where the work is done

In the JVM that makes the call. The expiration policy, the loader, the writer, the filters and the
listeners run there and do not need to be serializable. Each entry of the map is a
`CachedValue`: the value, its expiration and a version drawn at random at each write.

| JCache operation | Legio operation |
|---|---|
| `get`, `getAll`, `containsKey`, iteration | `get`, paged iteration over the map |
| `put` with an eternal, `Modified` or `Touched` policy, without a synchronous listener | `set` |
| `putAll` with an eternal policy, without a synchronous listener | `putAll` |
| `getAndPut` with one of these policies | `put` |
| creation, update (other cases) | `putIfAbsent` or `replace(key, old, new, ttl)` |
| `remove(k)`, `getAndRemove`, `removeAll` | `remove(key)` |
| `remove(k, v)`, extension on read | `remove(key, old)`, `replace(key, old, new, ttl)` |
| `invoke`, `invokeAll` | `executeOnKey` (see below) |
| `clear` | `clear` (without a writer or a listener, as the specification requires) |

- **Atomicity.** Two members that change the same key lose no write: each
  conditional operation compares the version it read and starts again if the entry has changed (at most
  100 times, then `CacheException`).
- **`EntryProcessor`.** It runs on the primary of the key, in a single atomic step, under the
  partition lock, if three conditions are met: no writer, a standard expiration
  policy (`Created`, `Accessed`, `Modified`, `Touched`, `Eternal`), and a serializable processor
  and arguments. If the primary cannot read its class, it runs in the calling
  JVM (one warning in the log). In the other cases too, it runs in the calling JVM and commits by compare-and-swap; it can then
  run several times if another write gets in between.
- **Expiration.** Each entry carries its expiration time, and the Legio map receives the same
  lifetime: the members remove the entry and its listeners are told. `Duration.ZERO` at
  creation writes nothing. The clocks of the members must agree.

## Guarantees in case of failure

- **No loss.** The entries have the backup copies of their map (one by default). A member
  that fails loses no confirmed entry.
- **Failures.** A Legio failure comes out as a `CacheException`, with the Legio exception as its cause.
- **Unknown outcome.** If the response to a write is lost (a member fails at that moment), the
  cause is an `UnknownOutcomeException`: the write may have been applied. Read again before you
  retry. This is the case for `getAndPut`, `putIfAbsent`, `replace`, `remove`, `invoke` and the
  conditional writes.
- **Repeatable writes.** A simple `put` or a `putAll` under an eternal,
  `Modified` or `Touched` policy, without a synchronous listener, becomes a `set` or a `putAll` of Legio. Legio sends them again by itself
  after a lost response, without ever applying them twice (receipts per partition).
- **Processor on the primary.** It runs at most once. If it throws an exception, it writes nothing,
  and the exception comes back to the caller as an `EntryProcessorException` (or as it is if it is a
  `CacheException`). It travels as class names and messages, then it is rebuilt with the
  classes of the caller.

## Listeners and statistics

- **Listeners.** They hear each change of the map, whichever member made it:
  creation, update (with the old value), removal, expiration. A write on an
  entry that has already expired gives an expiration, then a creation. A read that extends an entry
  gives no event.
- **Synchronous listeners.** A synchronous listener runs before the operation of *this*
  cache object that caused the event returns. The operations of the other members do not wait for it. What
  it throws comes back to the caller (`CacheEntryListenerException`; an `Error` as it is).
- **Asynchronous listeners.** An asynchronous listener receives its events one by one, on its own
  virtual thread.
- **Statistics.** `CacheStatisticsMXBean` and `CacheMXBean` are registered in the JMX server of
  the platform, under `javax.cache:type=CacheStatistics|CacheConfiguration,CacheManager=<uri>,Cache=<name>`.
  The statistics count only the operations of this cache object, in this JVM. The
  averages are in microseconds. Evictions are always at 0.
- **`unwrap`.** The cache gives `LegioCache`, its `LegioMap<K, CachedValue<V>>` or the `Legio` node.
  The manager gives `LegioCacheManager` or the `Legio` node.

## Limits

- **No cache registry.** The cluster has no registry of the caches: `getCacheNames` lists
  those of this manager.
- **`destroyCache` and `close`.** `destroyCache` empties the map for the whole cluster and closes the local
  cache. The cache objects of the other members stay open on an empty map. `close` removes
  no entry. Both stop the local `loadAll` calls and wait for them for up to 10 s before they
  close the loader. When a load triggers the closing, the closing waits only for the
  other loads. If the loader or the expiration policy answers after the closing,
  the cache ignores the loaded value.
  During the destruction, this manager refuses to create the cache again under the same name. If a
  load write already under way in the map lasts beyond the closing, `destroyCache`
  throws a `CacheException` without emptying the map. Wait for the end of this write, then run
  `destroyCache` again before you reuse the name.
- **No `storeByReference`.**
- **No optional feature of the specification.** `isSupported` answers `false` everywhere.
- **No transactions or annotations.** `@CacheResult` and the like belong to the container (Spring,
  CDI), not to the provider.
- **Evictions.** The evictions of Legio (maximum size of a map) do not produce
  a JCache event.
- **Network cost.** An extension on read (`AccessedExpiryPolicy`, `TouchedExpiryPolicy`)
  costs one write.

## TCK

`./gradlew :legio-jcache:tck` runs the official TCK of JSR-107 (`javax.cache:cache-tests` 1.1.1,
JUnit 4 tests on the vintage engine). It is part of `check` and takes about 15 s.

- **Nodes.** Each manager of the TCK starts its node, alone on 127.0.0.1, on ports
  reserved by `TckPorts`.
- **Excluded tests.** The annotation tests are excluded, as in the build of the TCK itself:
  they test a container interceptor. `CachingTest#dummyTest` is excluded by the
  `ExcludeList` file: it fails on purpose to check that this list is read.
- **Store by reference.** `StoreByReferenceTest` skips itself, because the option is not
  supported.
