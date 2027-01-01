<!-- À garder synchronisé avec README.md. -->

# legio-query-cache

[English](README.md)

Vue locale, en lecture seule, des entrées d’une map qui vérifient un prédicat. Le cluster la tient à jour. Une
lecture ne fait aucune requête. Java 17, avec `legio-api` pour seule dépendance : la vue marche sur un membre et avec le
client Nuntius.

```kotlin
implementation("io.fginc.legio:legio-query-cache:$version")
```

```java
LegioMap<String, String> orders = legio.map("orders");           // un membre, ou Nuntius.connect(uri, token)
try (QueryCache<String, String> late = QueryCache.open("late", orders, new MapPredicate("this = 'late'"))) {
    if (!late.awaitReady(Duration.ofSeconds(10))) return;
    String order = late.get("order-7");                          // null : pas en retard
}
```

- Une vue est `LOADING`, puis `READY`. Elle devient `STALE` quand des changements peuvent manquer, répond avec les dernières
  entrées connues et se recharge seule. Elle finit `CLOSED`.
- Elle garde au plus 10 000 entrées, ou le `maxEntries` donné à `open`. Une entrée de trop la ferme, avec la raison dans
  `status().cause()`.
- Fermez chaque vue : `close()` arrête les mises à jour sur les membres et libère les entrées.
- Le nom sert aux messages et au journal. Deux vues de même nom sont indépendantes.

La cohérence des lectures, les coûts et les limites sont dans
[Vue locale par requête](../docs/reference/maps.fr.md#vue-locale-par-requête).

Le [test de bascule sur trois membres](../legio-collections/src/test/java/io/fginc/legio/collections/DurableQueueTest.java)
arrête brutalement la JVM propriétaire d’une commande. Il vérifie que la vue retrouve
les seules commandes en retard après changements de statut et suppression.
La vue permet de relire l’état courant. Elle peut manquer les états intermédiaires.

```sh
./gradlew :legio-collections:test --tests '*DurableQueueTest'
./gradlew :legio-query-cache:test :legio-server:test --tests '*FollowTest' --tests '*CommonMapContractTest' :legio-core:simTest --tests '*FollowSimulationTest'
```
