<!-- À garder synchronisé avec README.md. -->

# legio-crypto

[English](README.md)

Moteur du [chiffrement de bout en bout](../docs/reference/security.fr.md#chiffrement) des maps et des fichiers.
Ajoutez le JAR de la même version que `io.fginc.legio:legio` dans chaque JVM configurée avec
un `KeyProvider`, y compris quand celui-ci est créé par `LEGIO_KEY_CURRENT`.

```kotlin
runtimeOnly("io.fginc.legio:legio-crypto:$version")
```

Le serveur, la console et les exemples incluent les fournisseurs `ValueCipherProvider` et
`KeyProvider.Sources`. Ce dernier charge les clés depuis l’environnement, un magasin
PKCS12 ou le constructeur `KeyProvider.builder()`. En embarqué, chargez le module
dès la création de la configuration. Les magasins TLS du transport restent indépendants.
Les nœuds qui répliquent les octets scellés n’ont besoin ni de ce JAR ni des clés.
Lorsque les clés sont configurées, un fournisseur manquant ou ambigu bloque le démarrage.
Le format stocké reste compatible avec les entrées existantes. Le TLS des liaisons
entre membres fonctionne indépendamment du chiffrement applicatif.

Le fournisseur prépare les clés stockées, scelle chaque entrée et restitue les
clés et valeurs des événements. Le membre conserve les lectures du primaire et
les remplacements conditionnels sur les octets scellés. Un cache local reçoit
les mêmes octets que le stockage, y compris le HMAC des clés si `encryptKeys`
est activé.

Les fournisseurs personnalisés doivent implémenter `Codec.entries` pour ouvrir
et sceller les entrées dans le format de la map.

```sh
./gradlew :legio-crypto:test :legio-core:test --tests '*Cipher*Test' --tests '*Encrypt*Test' :legio-core:simTest --tests '*Encrypt*Test'
```
