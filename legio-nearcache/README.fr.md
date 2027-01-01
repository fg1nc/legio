<!-- À garder synchronisé avec README.md. -->

# legio-nearcache

[English](README.md)

Moteur du [cache local des maps](../docs/reference/maps.fr.md#near-cache). Ajoutez à la JVM qui
active `NearCacheConfig` le JAR de la même version que `io.fginc.legio:legio`.

```kotlin
runtimeOnly("io.fginc.legio:legio-nearcache:$version")
```

Le serveur, la console, les exemples et le starter Spring Boot incluent ce fournisseur.
Un membre qui stocke uniquement les entrées n’en a pas besoin. Configurer un cache
sans fournisseur unique empêche le démarrage.

Le cœur vérifie le quorum et choisit les lectures admissibles. Le fournisseur
`NearCacheProvider` reçoit les octets stockés et les invalidations de la map.
Les valeurs chiffrées restent scellées dans le cache. Si `encryptKeys` est actif,
le cache utilise le HMAC de chaque clé. Une invalidation pendant une lecture
annule sa réservation. Le fournisseur invalide les clés touchées avant et après
chaque écriture locale, même si elle échoue. Les lectures `QUORUM` et `ALL` ainsi
que les comparaisons sur le primaire contournent le cache.

Les fournisseurs personnalisés doivent remplacer `Cache.invalidate` par
`Cache.writing` et `Cache.writingAll`. Les invalidations reçues du primaire
passent toujours par `Invalidations.invalidate`.

```sh
./gradlew :legio-nearcache:test :legio-core:test --tests '*NearCache*Test' --tests '*EncryptedMapsTest' :legio-core:simTest --tests '*NearCache*Test'
```

Les réglages par défaut viennent de `NearCacheProvider.defaults()`. Le fournisseur
standard choisit 10 000 entrées, une éviction LRU et une durée de vie de cinq
minutes, sans mise en cache des absences. Les invalidations sont actives.
Un fournisseur personnalisé doit fournir cette méthode. Installez le module
avant de lire les réglages de `NearCacheConfig.DEFAULT` ou de créer un constructeur.
