<!-- Keep in sync with README.fr.md. -->

# legio-crypto

[Français](README.fr.md)

Engine of the [end-to-end encryption](../docs/reference/security.md#encryption) of maps and files.
Add the JAR of the same version as `io.fginc.legio:legio` to each JVM configured with
a `KeyProvider`, including when `LEGIO_KEY_CURRENT` creates it.

```kotlin
runtimeOnly("io.fginc.legio:legio-crypto:$version")
```

The server, the console and the examples include the `ValueCipherProvider` and
`KeyProvider.Sources` providers. The latter loads the keys from the environment, a PKCS12
keystore or the `KeyProvider.builder()` builder. In embedded mode, load the module
as soon as you create the configuration. The TLS keystores of the transport stay independent.
The nodes that replicate the sealed bytes need neither this JAR nor the keys.
When keys are configured, a missing or ambiguous provider blocks the startup.
The stored format stays compatible with the existing entries. TLS on the links
between members works independently of the application-level encryption.

The provider prepares the stored keys, seals each entry and restores the
keys and values of the events. The member keeps the reads from the primary and
the conditional replacements on the sealed bytes. A local cache receives
the same bytes as the storage, including the HMAC of the keys if `encryptKeys`
is on.

Custom providers must implement `Codec.entries` to open
and seal the entries in the format of the map.

```sh
./gradlew :legio-crypto:test :legio-core:test --tests '*Cipher*Test' --tests '*Encrypt*Test' :legio-core:simTest --tests '*Encrypt*Test'
```
