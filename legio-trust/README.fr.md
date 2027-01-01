<!-- À garder synchronisé avec README.md. -->

# legio-trust

[English](README.md)

Client d’autorisation des [membres administrés](../docs/guides/trusted-nodes.fr.md).
Ajoutez aux applications embarquées utilisant `trustedNode` ou `LEGIO_TRUST_DIR`
le JAR de la même version que `io.fginc.legio:legio`.

```kotlin
runtimeOnly("io.fginc.legio:legio-trust:$version")
```

Le serveur et la console l’incluent déjà. Le TLS ordinaire fonctionne sans ce module.
Dès la construction de la configuration, le membre exige un fournisseur
`PeerDirectoryProvider` unique. Ce module lit `node.properties`, refuse les profils
incomplets et indique les magasins `node.p12` et `trust.p12` au membre.
Le démarrage exige l’approbation du certificat local par l’autorité. Chaque liaison reste
soumise au contrôle de l’empreinte du pair et à l’expiration de l’autorisation.

```sh
./gradlew :legio-trust:test :legio-console:test --tests '*TrustedNodesTest'
```
