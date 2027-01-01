<!-- À garder synchronisé avec README.md. -->

# legio-pem

[English](README.md)

Ce module décode les certificats, les clés privées et les autorités au format PEM.
Le serveur et la console l’incluent déjà. Pour une application embarquée, ajoutez
le JAR de la même version que `io.fginc.legio:legio` au moment de l’exécution.

```kotlin
runtimeOnly("io.fginc.legio:legio-pem:$version")
```

Pour le mTLS entre membres, fournissez les trois chemins à
`TlsConfig.builder().pem(certificat, clé, autorités)` ou définissez
`LEGIO_TLS_CERTIFICATE`, `LEGIO_TLS_PRIVATE_KEY` et `LEGIO_TLS_CA`.
Un certificat réservé au serveur HTTPS peut omettre les autorités.
Les magasins PKCS12 seuls fonctionnent sans ce module.

Le membre exige un fournisseur `PemProvider` unique. Il lui remet les octets
d’une lecture stable des fichiers et vérifie que la clé correspond au certificat.
Un échec initial bloque le démarrage. Lors d’un
[renouvellement](../docs/reference/security.fr.md#renouveler-les-certificats), un remplacement
invalide laisse en service le dernier certificat accepté.

```sh
./gradlew :legio-pem:check :legio-core:test --tests '*TlsPemTest' --tests '*TlsReloadTest' :legio-server:test --tests '*HttpsReloadTest'
```
