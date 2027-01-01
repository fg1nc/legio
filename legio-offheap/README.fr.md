<!-- À garder synchronisé avec README.md. -->

# legio-offheap

[English](README.md)

Les entrées des maps hors du tas Java, en mémoire native, par l’API Foreign Function & Memory
(`java.lang.foreign`) : le ramasse-miettes ne les parcourt ni ne les copie, si bien qu’un membre
garde des gigaoctets d’entrées avec un petit tas et des pauses courtes.

- **Dépend de** : [`legio-core`](../legio-core/README.fr.md) (exposé en `api`). Aucune bibliothèque
  externe. Module JPMS `io.fginc.legio.offheap`.
- **Java 25**, comme tout Legio. **Facultatif** : seule une application qui garde des maps hors tas
  l’ajoute ; le cœur reste sans dépendance. Aucun drapeau de JVM n’est nécessaire (pas de `--enable-native-access` :
  le module n’appelle aucune méthode restreinte), et `-XX:MaxDirectMemorySize` ne s’applique pas.

## Utilisation

Utilisez la [version du cluster](../docs/REFERENCE.fr.md#dépendance-gradle-et-publication).

```kotlin
dependencies { implementation("io.fginc.legio:legio-offheap:$legioVersion") }
```

Le module sur le classpath (ou le chemin des modules) suffit : le cœur trouve son fournisseur
(`OffHeapStores`) par `ServiceLoader`. Nommez ensuite les maps à garder hors tas, et bornez la
mémoire native de chaque membre :

```java
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .map("sessions", MapConfig.builder().storage(MapConfig.Storage.OFF_HEAP).maxSize(5_000_000).build())
        .offHeapMaps("cache-*")          // LEGIO_OFFHEAP_MAPS
        .offHeapMaxBytes(8L << 30)       // LEGIO_OFFHEAP_MAX_BYTES : 8 Gio au plus (défaut : sans limite)
        .build());
```

Les autres maps restent dans le tas ; une map hors tas peut aussi être persistante (le journal reste
sur disque, la copie en mémoire est native). **Sans `offHeapMaxBytes`, rien ne borne cette mémoire**
hors de la machine ou du conteneur : réglez-la. Passé 7/8 de la limite, une map qui a un `maxSize`
évince ; à la limite, une map sans `maxSize` refuse l’écriture, un retrait passe toujours. Le nœud
ferme le store à son arrêt et rend toute sa mémoire. Voir la section
[Stockage hors tas](../docs/reference/maps.fr.md#stockage-hors-tas) de la référence.

Pour les maps persistantes, utilisez des versions assorties de `legio-core` et de `legio-offheap`.
Le store réserve la mémoire avant l’ajout au journal. Un store personnalisé susceptible de lever
`StoreFullException` doit implémenter `PartitionStore.putAfter` et refuser avant d’appeler
`beforePublish`. Voir aussi la [reprise d’un ancien journal](../docs/reference/maps.fr.md#stockage-hors-tas).

Pour mettre toutes les maps d’un nœud hors tas, `OffHeapPartitionStore` sert aussi de
`partitionStore` :

```java
long max = 8L << 30;
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .partitionStore(n -> new OffHeapPartitionStore(n, max))
        .build());
```

`reservedBytes()`, `usedBytes()` et `maxBytes()` disent ce qu’il tient.

## Ce qui est gardé et comment

| | Tas (défaut) | Hors tas |
|---|---|---|
| Clé, valeur, version (HLC, auteur), expiration, dernier accès et lectures | objets Java | un enregistrement natif de 56 octets d’en-tête + clé + valeur, arrondi à 8 |
| Index | `HashMap` par partition et map | table de hachage native, adressage ouvert, 16 octets par case, remplie de 1/8 à 3/4 |
| Coût par entrée au-delà des octets de clé et valeur (mesuré) | ≈ 175 octets | ≈ 90 octets |
| Objets Java par entrée | 6 à 7 | aucun (un objet par partition et map) |

- **Mémoire.** Par partition et par map, un journal d’enregistrements en blocs (« chunks ») de
  4 Kio à 1 Mio selon la taille de la map, un bloc à part pour une entrée de plus de 256 Kio.
  Remplacer ou retirer une entrée laisse un enregistrement mort ; un bloc entièrement mort est rendu
  au système aussitôt, et les blocs d’une map dans une partition sont compactés quand la moitié de
  leurs octets est morte. Retirer une map, vider une partition (elle a migré ailleurs) ou fermer le
  store rend sa mémoire aussitôt.
- **Limite.** `maxBytes` borne la mémoire native tenue (blocs et index). Une écriture qui en
  demande plus compacte d’abord la map dans la partition, puis lève `io.fginc.legio.spi.StoreFullException`
  sans rien changer : l’entrée garde sa version précédente. La compaction peut dépasser la limite
  d’un bloc le temps de vider ceux qu’elle libère.
- **Fils.** Un verrou lecture-écriture par partition : les lectures d’une partition vont en
  parallèle, les écritures sont exclusives. La mémoire n’est libérée que sous le verrou d’écriture
  de sa partition, et chaque bloc a sa propre arène partagée : un accès à un bloc libéré lève une
  exception au lieu de lire de la mémoire rendue.
- **Copies.** Une lecture copie la clé et la valeur dans le tas ; comparaisons de clés, comptes,
  statistiques, accès et compaction travaillent sur la mémoire native. `forEach` copie les entrées
  par tranches de 1 Mio sous le verrou, puis appelle l’action hors verrou : la partition entière n’est dans
  le tas que si l’action la garde.

## Mesures

`./gradlew :legio-offheap:bench -Pstore=heap|offheap -Pentries=10000000 -PvalueBytes=128 -Pheap=8g`
charge le store puis lit (80 %) et remplace (20 %) des entrées pendant 30 s sur 4 fils, chacun sur
ses partitions. Pauses mesurées par les notifications du ramasse-miettes (G1, JDK 25) ; journal
`-Xlog:gc` dans `build/bench-<store>-gc.log`. Machine de 14 cœurs partagée (charge 30 à 50 pendant
les mesures) : les débits varient de ±25 % d’un passage à l’autre.

| Clés de 16 o, valeurs de 128 o | Tas, `-Xmx8g` | Hors tas, `-Xmx1g` |
|---|---|---|
| 10 millions d’entrées : tas après chargement | 3 046 Mio | 4 Mio (+ 2 236 Mio natifs) |
| Octets par entrée (tas + natif) | 319 | 235 |
| Débit mixte, 3 passages | 9,2 / 9,1 / 7,8 M op/s | 8,2 / 9,5 / 5,8 M op/s |
| Pauses en 30 s de débit mixte | 25 à 27, 2,9 à 3,7 s au total, max 276 à 300 ms | 56 à 93, 0,10 à 0,16 s au total, max 11 à 12 ms |
| Chargement : pauses | 7, ≈ 1 s au total, max ≈ 200 ms | 4, < 20 ms au total |

| 20 millions d’entrées | Tas, `-Xmx14g` | Hors tas, `-Xmx1g` |
|---|---|---|
| Tas après chargement | 6 101 Mio | 4 Mio (+ 4 404 Mio natifs) |
| Débit mixte | 5,2 M op/s | 7,4 M op/s |
| Pauses en 30 s de débit mixte | 22, 3,7 s au total, max 366 ms | 73, 0,11 s au total, max 29 ms |
| Chargement : pauses | 10, 4,0 s au total, max 664 ms | 7, 63 ms au total, max 48 ms |

Les pauses restantes hors tas sont celles des objets temporaires (copies des valeurs lues) dans un
tas d’un gigaoctet. Le débit reste du même ordre que sur le tas : une lecture copie la valeur, une
écriture la recopie hors tas, mais il n’y a ni objets à allouer pour l’index ni copie par le
ramasse-miettes.

## Tests

- `OffHeapPartitionStoreContractTest`, `OffHeapLimitedContractTest` : le contrat commun des stores
  (`io.fginc.legio.testing.PartitionStoreContract`, dans les « test fixtures » du cœur, aussi passé par le
  store sur le tas et le journal des maps persistantes), dont 20 graines de 3 000 opérations
  aléatoires comparées à une `Map` ordinaire, sans limite et avec une limite qui force la compaction.
- `OffHeapMemoryTest` : mémoire rendue (map retirée, partition vidée, store fermé), fragmentation
  bornée sous 200 000 écritures et retraits, refus au-delà de la limite sans rien changer, accès à
  un bloc libéré refusé.
- `OffHeapConcurrencyTest` : 4 écrivains et 4 lecteurs sur les mêmes partitions pendant 3 s
  (écritures, retraits, `removeMap`, `clear`) ; aucune valeur lue n’est déchirée ni libérée.
- `OffHeapSimulationTest` (tâche `:legio-offheap:simTest`, hors de `test`) : cluster simulé
  (5 graines par défaut, `-Dlegio.sim.seeds=N`, `-Dlegio.sim.firstSeed=F`) avec
  panne, expiration, éviction, arrivée et départ de membres ; toutes les données sont relues
  exactement et la mémoire de chaque store est rendue à l’arrêt de son membre. Contre-épreuve : le
  même scénario avec un store qui perd les marques de suppression échoue.
