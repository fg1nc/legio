<!-- À garder synchronisé avec README.md. -->

# legio-jcache

[English](README.md)

Fournisseur JCache (JSR-107, `javax.cache`) de Legio (module JPMS `io.fginc.legio.jcache`) : l'API de
cache standard de Java, comme chez Caffeine, Ehcache ou Hazelcast, avec des maps Legio derrière.
Un cache est partagé par tous les membres du cluster. Dépendances à l'exécution : `legio-core`,
slf4j et `javax.cache:cache-api` 1.1.1. Le cœur reste sans dépendance.

```java
CachingProvider provider = Caching.getCachingProvider();      // trouvé par le ServiceLoader
CacheManager manager = provider.getCacheManager();             // démarre un nœud (variables LEGIO_*)
Cache<String, Price> prices = manager.createCache("prices", new MutableConfiguration<String, Price>()
        .setTypes(String.class, Price.class)
        .setExpiryPolicyFactory(CreatedExpiryPolicy.factoryOf(Duration.FIVE_MINUTES))
        .setReadThrough(true)
        .setCacheLoaderFactory(FactoryBuilder.factoryOf(new PriceLoader())));

prices.get("EUR");                                             // chargé une fois, lu par tous les membres
prices.invoke("EUR", new AddSpread(), 0.002);                  // atomique, sur le primaire de la clé
```

Démo : `./gradlew demo -Pdemo=jcache` (cache partagé par deux nœuds, expiration, écouteur,
compteur atomique par `EntryProcessor`, nœud tué sans perte).

## Configuration

- **Sur un nœud de l'application.** La propriété `legio.instance`
  (`LegioCachingProvider.LEGIO_INSTANCE`) donne au gestionnaire le `Legio` à utiliser ; il ne
  l'arrête jamais.

    ```java
    Properties properties = new Properties();
    properties.put(LegioCachingProvider.LEGIO_INSTANCE, legio);
    CacheManager manager = provider.getCacheManager(URI.create("legio:orders"), null, properties);
    ```

- **Sur un nœud du gestionnaire.** Sans cette propriété, le gestionnaire démarre son nœud à la
  création du premier cache et l'arrête à `close()`. Réglages : les variables d'environnement
  `LEGIO_*`, puis les propriétés système `LEGIO_*`, puis les propriétés `LEGIO_*` données au
  gestionnaire. Ce nœud accepte aussi les exceptions `javax.cache.**` en désérialisation.
- **Un gestionnaire par URI et chargeur de classes** (URI par défaut : `legio:default`).
- **Nom du cache.** Le cache `prices` est la map Legio `jcache:prices`. Deux membres qui créent un
  cache du même nom partagent ses entrées. Chaque membre crée le cache qu'il utilise, avec sa
  configuration (chargeur, écrivain, expiration, écouteurs). `getCache` ne voit que les caches créés
  par ce gestionnaire.
- **Valeurs.** Stockage par valeur seulement : `setStoreByValue(false)` est refusé
  (`UnsupportedOperationException`). Les valeurs passent par le sérialiseur du nœud. Comme pour
  toute map Legio, les membres ont besoin de leurs classes. Les classes sérialisées par Java doivent
  être autorisées (`LEGIO_JAVA_SERIALIZATION_ALLOW`).
- **Module.** `cache-api` n'a pas de nom de module : sur le chemin de modules, c'est le module
  automatique `cache.api`, que `io.fginc.legio.jcache` requiert. Gradle le laisse sur le chemin de
  classes ; `legio-examples` montre une transformation d'artefact qui lui donne ce nom.

## Où le travail se fait

Dans la JVM qui appelle. La politique d'expiration, le chargeur, l'écrivain, les filtres et les
écouteurs y tournent et n'ont pas besoin d'être sérialisables. Chaque entrée de la map est un
`CachedValue` : la valeur, son expiration et une version tirée au hasard à chaque écriture.

| Opération JCache | Opération Legio |
|---|---|
| `get`, `getAll`, `containsKey`, itération | `get`, parcours paginé de la map |
| `put` avec une politique éternelle, `Modified` ou `Touched`, sans écouteur synchrone | `set` |
| `putAll` avec une politique éternelle, sans écouteur synchrone | `putAll` |
| `getAndPut` avec une de ces politiques | `put` |
| création, mise à jour (autres cas) | `putIfAbsent` ou `replace(clé, ancienne, nouvelle, ttl)` |
| `remove(k)`, `getAndRemove`, `removeAll` | `remove(clé)` |
| `remove(k, v)`, prolongation à la lecture | `remove(clé, ancienne)`, `replace(clé, ancienne, nouvelle, ttl)` |
| `invoke`, `invokeAll` | `executeOnKey` (voir ci-dessous) |
| `clear` | `clear` (sans écrivain ni écouteur, comme le veut la spécification) |

- **Atomicité.** Deux membres qui changent la même clé ne perdent aucune écriture : chaque
  opération conditionnelle compare la version lue et recommence si l'entrée a changé (100 fois au
  plus, puis `CacheException`).
- **`EntryProcessor`.** Il tourne sur le primaire de la clé, en une seule étape atomique, sous le
  verrou de la partition, si trois conditions sont réunies : pas d'écrivain, une politique
  d'expiration standard (`Created`, `Accessed`, `Modified`, `Touched`, `Eternal`), et un processeur
  et des arguments sérialisables. Si le primaire ne peut pas lire sa classe, il tourne dans la JVM
  appelante (un avertissement dans le log). Sinon aussi, il tourne dans la JVM appelante et s'engage par comparaison et échange ; il peut alors
  tourner plusieurs fois si une autre écriture passe entre-temps.
- **Expiration.** Chaque entrée porte son instant d'expiration, et la map Legio reçoit la même durée
  de vie : les membres suppriment l'entrée et ses écouteurs l'apprennent. `Duration.ZERO` à la
  création n'écrit rien. Les horloges des membres doivent être d'accord.

## Garanties en cas de panne

- **Pas de perte.** Les entrées ont les copies de sauvegarde de leur map (une par défaut). Un membre
  qui tombe ne perd aucune entrée confirmée.
- **Échecs.** Un échec de Legio sort en `CacheException`, avec l'exception Legio en cause.
- **Issue inconnue.** Si la réponse d'une écriture se perd (un membre tombe à ce moment-là), la
  cause est une `UnknownOutcomeException` : l'écriture a pu être appliquée. Relire avant de
  recommencer. C'est le cas de `getAndPut`, `putIfAbsent`, `replace`, `remove`, `invoke` et des
  écritures conditionnelles.
- **Écritures répétables.** Un `put` simple ou un `putAll` sous une politique éternelle,
  `Modified` ou `Touched`, sans écouteur synchrone, deviennent un `set` ou un `putAll` de Legio. Legio les renvoie lui-même
  après une réponse perdue, sans jamais les appliquer deux fois (reçus par partition).
- **Processeur sur le primaire.** Il tourne au plus une fois. Une exception qu'il lève n'écrit rien
  et revient à l'appelant en `EntryProcessorException` (ou telle quelle si c'est une
  `CacheException`). Elle voyage par noms de classe et messages, puis elle est reconstruite avec les
  classes de l'appelant.

## Écouteurs et statistiques

- **Écouteurs.** Ils entendent chaque changement de la map, quel que soit le membre qui l'a fait :
  création, mise à jour (avec l'ancienne valeur), suppression, expiration. Une écriture sur une
  entrée déjà expirée donne une expiration puis une création. Une lecture qui prolonge une entrée
  ne donne aucun événement.
- **Écouteurs synchrones.** Un écouteur synchrone tourne avant le retour de l'opération de *ce*
  objet cache qui a causé l'événement. Les opérations des autres membres ne l'attendent pas. Ce
  qu'il lève revient à l'appelant (`CacheEntryListenerException` ; une `Error` telle quelle).
- **Écouteurs asynchrones.** Un écouteur asynchrone reçoit ses événements un par un, sur son propre
  thread virtuel.
- **Statistiques.** `CacheStatisticsMXBean` et `CacheMXBean` sont enregistrés dans le serveur JMX de
  la plateforme, sous `javax.cache:type=CacheStatistics|CacheConfiguration,CacheManager=<uri>,Cache=<nom>`.
  Les statistiques comptent les opérations de cet objet cache seulement, dans cette JVM. Les
  moyennes sont en microsecondes. Les évictions sont toujours à 0.
- **`unwrap`.** Le cache donne `LegioCache`, sa `LegioMap<K, CachedValue<V>>` ou le nœud `Legio`.
  Le gestionnaire donne `LegioCacheManager` ou le nœud `Legio`.

## Limites

- **Pas de registre des caches.** Le cluster n'a pas de registre des caches : `getCacheNames` liste
  ceux de ce gestionnaire.
- **`destroyCache` et `close`.** `destroyCache` vide la map pour tout le cluster et ferme le cache
  local. Les objets cache des autres membres restent ouverts sur une map vide. `close` ne supprime
  aucune entrée. Les deux arrêtent les `loadAll` locaux et les attendent jusqu'à 10 s avant de
  fermer le chargeur. Quand un chargement déclenche la fermeture, celle-ci attend uniquement les
  autres chargements. Si le chargeur ou la politique d'expiration répond après la fermeture,
  le cache ignore la valeur chargée.
  Pendant la destruction, ce gestionnaire refuse de recréer le cache sous le même nom. Si une
  écriture de chargement déjà engagée dans la map dure au-delà de la fermeture, `destroyCache`
  lève une `CacheException` sans vider la map. Attendez la fin de cette écriture puis relancez
  `destroyCache` avant de réutiliser le nom.
- **Pas de `storeByReference`.**
- **Aucune option facultative de la spécification.** `isSupported` répond `false` partout.
- **Pas de transactions ni d'annotations.** `@CacheResult` & co. relèvent du conteneur (Spring,
  CDI), pas du fournisseur.
- **Évictions.** Les évictions de Legio (taille maximale d'une map) ne produisent pas
  d'événement JCache.
- **Coût en réseau.** Une prolongation à la lecture (`AccessedExpiryPolicy`, `TouchedExpiryPolicy`)
  coûte une écriture.

## TCK

`./gradlew :legio-jcache:tck` exécute le TCK officiel de JSR-107 (`javax.cache:cache-tests` 1.1.1,
tests JUnit 4 sur le moteur vintage). Il fait partie de `check` et dure environ 15 s.

- **Nœuds.** Chaque gestionnaire du TCK démarre son nœud, seul sur 127.0.0.1, sur des ports
  réservés par `TckPorts`.
- **Tests écartés.** Les tests d'annotations sont écartés, comme dans le build du TCK lui-même :
  ils testent un intercepteur de conteneur. `CachingTest#dummyTest` est écarté par le fichier
  `ExcludeList` : il échoue exprès pour vérifier que cette liste est lue.
- **Store by reference.** `StoreByReferenceTest` se saute lui-même, car l'option n'est pas prise
  en charge.
