<!-- Keep in sync with README.fr.md. -->

# legio-trust

[Français](README.fr.md)

Authorization client of the [managed members](../docs/guides/trusted-nodes.md).
To the embedded applications that use `trustedNode` or `LEGIO_TRUST_DIR`, add
the JAR of the same version as `io.fginc.legio:legio`.

```kotlin
runtimeOnly("io.fginc.legio:legio-trust:$version")
```

The server and the console already include it. Ordinary TLS works without this module.
As soon as the configuration is built, the member requires a single
`PeerDirectoryProvider` provider. This module reads `node.properties`, refuses incomplete
profiles and gives the `node.p12` and `trust.p12` keystores to the member.
The startup requires the approval of the local certificate by the authority. Each link stays
subject to the check of the peer's fingerprint and to the expiration of the authorization.

```sh
./gradlew :legio-trust:test :legio-console:test --tests '*TrustedNodesTest'
```
