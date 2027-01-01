<!-- Keep in sync with README.fr.md. -->

# legio-pem

[Français](README.fr.md)

This module decodes certificates, private keys and authorities in PEM format.
The server and the console already include it. For an embedded application, add
the JAR of the same version as `io.fginc.legio:legio` at runtime.

```kotlin
runtimeOnly("io.fginc.legio:legio-pem:$version")
```

For mTLS between members, give the three paths to
`TlsConfig.builder().pem(certificate, key, authorities)` or set
`LEGIO_TLS_CERTIFICATE`, `LEGIO_TLS_PRIVATE_KEY` and `LEGIO_TLS_CA`.
A certificate used only for the HTTPS server can omit the authorities.
PKCS12 keystores alone work without this module.

The member requires a single `PemProvider` provider. It hands it the bytes
of a stable read of the files and checks that the key matches the certificate.
An initial failure blocks the startup. During a
[renewal](../docs/reference/security.md#renew-the-certificates), an invalid
replacement leaves the last accepted certificate in service.

```sh
./gradlew :legio-pem:check :legio-core:test --tests '*TlsPemTest' --tests '*TlsReloadTest' :legio-server:test --tests '*HttpsReloadTest'
```
