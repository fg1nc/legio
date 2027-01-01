<!-- Keep in sync with README.fr.md. -->

# legio-nearcache

[Français](README.fr.md)

Engine of the [local cache of maps](../docs/reference/maps.md#near-cache). To the JVM that
turns on `NearCacheConfig`, add the JAR of the same version as `io.fginc.legio:legio`.

```kotlin
runtimeOnly("io.fginc.legio:legio-nearcache:$version")
```

The server, the console, the examples and the Spring Boot starter include this provider.
A member that only stores the entries does not need it. Configuring a cache
without a single provider prevents the startup.

The core checks the quorum and chooses the eligible reads. The `NearCacheProvider`
provider receives the stored bytes and the invalidations of the map.
Encrypted values stay sealed in the cache. If `encryptKeys` is on,
the cache uses the HMAC of each key. An invalidation during a read
cancels its reservation. The provider invalidates the affected keys before and after
each local write, even if the write fails. `QUORUM` and `ALL` reads, as well
as comparisons on the primary, bypass the cache.

Custom providers must replace `Cache.invalidate` with
`Cache.writing` and `Cache.writingAll`. The invalidations received from the primary
still go through `Invalidations.invalidate`.

```sh
./gradlew :legio-nearcache:test :legio-core:test --tests '*NearCache*Test' --tests '*EncryptedMapsTest' :legio-core:simTest --tests '*NearCache*Test'
```

The default settings come from `NearCacheProvider.defaults()`. The standard
provider chooses 10,000 entries, LRU eviction and a time to live of five
minutes, without caching absences. Invalidations are on.
A custom provider must provide this method. Install the module
before you read the settings of `NearCacheConfig.DEFAULT` or create a builder.
