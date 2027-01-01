<!-- À garder synchronisé avec README.md. -->

# legio-benchmark

[English](README.md)

Ce module fait passer les mêmes opérations à Legio et à un autre produit, fonction par fonction,
avec JMH : Hazelcast Community Edition pour un cluster, Caffeine pour un cache dans une seule JVM.
Pour mesurer Legio seul, voir [`legio-bench`](../legio-bench/README.fr.md).

## Lancer

Depuis la racine du dépôt, avec un JDK 25 :

```sh
./gradlew :legio-benchmark:benchmarkLocal        # cache Spring d’une seule JVM, face à Caffeine : 10 minutes
./gradlew :legio-benchmark:benchmarkCollection   # files, journaux, ensembles, compteurs, maps répliquées : 1 heure
./gradlew :legio-benchmark:benchmarkMap          # les maps : 2 heures et demie
./gradlew :legio-benchmark:benchmark             # tout, l’un après l’autre
```

Chaque tour attend que la machine soit calme, dix minutes au plus. Pour lancer le soir et laisser
le banc attendre son moment, donnez-lui plus de temps :

```sh
./gradlew :legio-benchmark:benchmark -Pbenchmark.wait=480
```

| Option | Effet | Défaut |
|---|---|---|
| `-Pbenchmark.rounds` | Tours complets | 5 |
| `-Pbenchmark.wait` | Attente du calme avant chaque tour, en minutes | 10 |
| `-Pbenchmark.quiet` | Processeurs que les autres programmes peuvent prendre | 1.5 |
| `-Pbenchmark.results` | Dossier de l’historique | `legio-benchmark/results` |
| `-Pbenchmark.quick` | Vérifie en vingt minutes que tout marche ; ses chiffres ne valent rien et vont dans `build/quick` | |
| `--args="MapOperations.get -p bytes=100"` | Arguments de JMH, pour une famille : une seule mesure, un seul paramètre | tout |

## Lire les résultats

Chaque lancement crée un dossier daté dans `legio-benchmark/results`, que Git ignore :

- `summary.md` compare les deux produits, puis Legio à sa mesure précédente sur cette machine.
  La colonne « Better » nomme un produit seulement si tous ses tours battent tous ceux de l’autre ;
- `scores.csv` garde les chiffres pour les lancements suivants, `round-*.json` le détail de JMH,
  `logs` les journaux des membres.

Ne comparez deux lancements que sur la même machine. L’en-tête donne les processeurs pris par les
autres programmes : au-delà de deux, refaites la mesure.

## Ce qui est comparé

| Fonction | Legio | Hazelcast | Remarque |
|---|---|---|---|
| Map | `memberMap` | `IMap` | Mêmes garanties |
| File | `memberQueue` | `IQueue` | Mêmes garanties |
| Journal borné | `memberTopic` | `Ringbuffer` | Mêmes garanties |
| Map répliquée | `memberReplicatedMap` | `ReplicatedMap` | Copie sur chaque membre, convergence différée |
| Compteur | `counter` | `PNCounter` | Convergence différée des deux côtés |
| Ensemble | `memberSet` | `ISet` | **Garanties différentes** : copie sur chaque membre et convergence différée pour Legio, un propriétaire et une copie de secours pour Hazelcast |
| Liste | — | `IList` | Pas encore comparée : Legio a `list(nom)` |
| Calcul | — | — | À venir |

Dans une seule JVM, `benchmarkLocal` passe par l’interface `Cache` de Spring, celle de `@Cacheable`,
avec `LegioCacheManager` d’un côté et `CaffeineCacheManager` de l’autre. **Les deux ne rendent pas la
même chose** : Legio garde la valeur sérialisée et rend un nouvel objet à chaque lecture, Caffeine
rend l’objet reçu.

| Mesure | Contenu |
|---|---|
| `MapOperations.get`, `set`, `put`, `increment` | Un appelant à la fois : temps de réponse |
| `MapOperations.mixed`, `concurrentIncrement` | 64 appelants : débit, et temps de réponse sous cette charge |
| `MapLifecycle.million` | Un million d’entrées de 100 octets : mémoire par entrée, copie comprise |
| `MapLifecycle.expiry` | 200 000 entrées qui vivent dix secondes : écriture, puis délai jusqu’à la libération de la mémoire, trois minutes au plus. Aucun des deux ne rend une entrée expirée |
| `MapLifecycle.eviction` | 400 000 écritures dans une map limitée à 60 000 entrées |
| `MapLifecycle.failure` | Un membre perdu sous charge, tué (`KILLED`) ou figé avec ses connexions ouvertes (`FROZEN`) : arrêt, reprise, écritures confirmées puis perdues |
| `LocalCache.get`, `put`, `getOrLoad`, `concurrentMixed` | Un objet courant (record de cinq champs) parmi 100 000 |
| `LocalCache.content` | Part de lectures servies par un cache dix fois plus petit que les données, et mémoire par entrée |
| `CollectionOperations` | Files (vide, ou 1 000 éléments en attente) et journaux : un appelant, puis 64. `queueAddAll` et `queueDrainTo` : des lots de 10, 100 et 1 000 éléments |
| `CollectionCopies` | Maps répliquées, ensembles et compteurs : un appelant |

## Règles communes

- Pour un cluster, trois membres de données et un processus de charge, chacun dans sa JVM, sur la boucle locale ;
  2 Gio de tas, G1, trois processeurs visibles par membre et quatre pour la charge. Le processus
  de charge ne garde aucune donnée, sauf pour `CollectionCopies` : Hazelcast refuse une map
  répliquée à un membre sans données.
- L’API native de chaque produit, une copie de secours synchrone, lecture sur le membre
  propriétaire, pas de cache local. Réglages par défaut pour le reste, détection de panne comprise.
- Pour Hazelcast, les options de JVM de sa documentation et les deux réglages que son guide de
  performance conseille pour les tableaux d’octets. Son rapport d’usage est coupé.
- Un cluster neuf par mesure. Le premier produit change à chaque tour.

`-p backups=0` retire la copie de secours des maps : comparé à la mesure normale, il donne le prix de
cette copie.

## Limites

Une seule machine porte tous les processus : le banc compare les produits, il ne dit pas ce qu’ils
donnent sur un vrai réseau. Chaque appelant attend sa réponse avant l’appel suivant : une pause
retarde donc peu d’opérations, et les plus longues attentes sont sous-estimées.

## Ajouter une fonction

Ajoutez l’opération à `Grid` et à ses deux implémentations, puis une classe JMH dont le nom commence
par celui de la famille (`Map…`, `Collection…`, `Local…`). `check` compile le banc sans le lancer : un
changement d’API qui le casse se voit au build.
