<!-- À garder synchronisé avec README.md. -->

# Mesures Legio

[English](README.md)

Le [banc JDBC et CDC](../docs/guides/jdbc-cdc-bench.fr.md) mesure les écritures et vérifie la reprise sur trois JVM.

## Classement distribué sur un million de villes

Avec un JDK 25 incluant JFR, depuis la racine du dépôt, lancez le
[banc autonome](src/ranking/java/io/fginc/legio/bench/Ranking.java).

```sh
./gradlew :legio-bench:ranking
```

Trois JVM communiquent sur la boucle locale. Le coordinateur léger soumet les actions
aux deux membres de données. Le banc affiche les plans, vérifie le top 10 sans cache
avec `countBy(...).entries().takeOrdered(10, ...)`, puis recommence le comptage pour
mettre les totaux en cache sur les membres. Il compare alors `takeOrdered`,
`takeOrderedAsync` et `collect` sur les mêmes totaux. Les deux tris Java de contrôle
s’exécutent ensuite, hors mesure, sur les résultats collectés et sur les totaux
attendus calculés indépendamment.

La source répartit 1 510 000 commandes sur 32 partitions. Chaque ville reçoit une
commande, la première moitié en reçoit une seconde et `city-0` en reçoit 10 000 de plus.
Le tri départage les égalités par nom croissant, dans l’ordre de `String.compareTo`.
Les quatre résultats concordent. Après `city-0` (10 002), les neuf villes à deux
commandes ont les suffixes `1`, `10`, `100`, `1000`, `10000`, `100000`, `100001`,
`100002` et `100003`.

### Relevé du 23 décembre 2026

Apple M4 Pro, macOS arm64, Temurin 25.0.5.1, quatre processeurs
visibles et 2 Gio de tas maximal par JVM. Toutes les valeurs sont en **octets**.

| Action | Reçus par le coordinateur | Tas initial | Pic de tas observé | Shuffle écrit | Shuffle lu à distance |
|---|---:|---:|---:|---:|---:|
| Comptage et top 10 sans cache | 14 463 | 12 078 832 | 23 613 168 | 34 280 173 | 17 024 093 |
| Comptage et mise en cache | 15 040 | 12 271 536 | 14 368 688 | 34 277 800 | 17 024 093 |
| `takeOrdered` sur cache | 7 457 | 12 337 496 | 13 386 072 | 7 631 | 3 814 |
| `takeOrderedAsync` sur cache | 5 223 | 12 371 512 | 13 420 088 | 7 631 | 3 814 |
| `collect` sur cache | 22 899 137 | 12 299 792 | 240 037 848 | 0 | 0 |

- Le coordinateur additionne les octets lus sur socket pendant chaque action
  (événements JFR `jdk.SocketRead` terminés dans cet intervalle). Cela inclut les
  messages de contrôle et exclut les en-têtes TCP. Le banc échoue si un classement
  reçoit au moins un octet par ville, seuil très inférieur à la taille des noms sérialisés.
- Les deux dernières colonnes cumulent les écarts de `DatasetStats` des membres de
  données, hors réplication et retour des résultats. Sur cache, les 32 tâches
  proposent chacune au plus dix candidats à la fusion. Le plan sans cache autorise
  le regroupement adaptatif des partitions et peut exécuter moins de tâches.
- Le tas utilisé du coordinateur est relevé après une demande de GC, puis toutes les
  5 ms et en fin d’action. Des pointes plus courtes peuvent échapper au relevé.
  Les chiffres d’un passage varient avec le GC et le trafic de fond. La mémoire des
  deux membres de données, celle du cache et la mémoire native restent hors mesure.
- À la fermeture du cluster temporaire, le coordinateur peut signaler le départ du
  dernier membre de données. Ce message intervient après les vérifications.

## Mesures JMH

`./gradlew :legio-bench:jmh` lance un fork par cas, deux secondes de chauffe et
trois mesures d’une seconde. Pour reproduire le relevé court ci-dessous, utilisez

```sh
./gradlew :legio-bench:jmh --args="-f 1 -wi 1 -i 2 -w 300ms -r 300ms -jvmArgs -Xmx3g"
```

Apple M4 Pro, macOS arm64, Temurin 25.0.5.1. Un thread, 16 clés
en rotation, sockets sur la boucle locale. Les temps incluent le coût de la map
pour le cycle set/get des trois sérialiseurs. Lecture et écriture de 100 Mo et
somme d’un million d’entrées sur un membre. Préparation exclue des mesures.

Ces moyennes courtes ont été prises pendant d’autres tests. Pour comparer une PR,
relancez les deux révisions sur la même machine au repos avec le profil complet.

| Opération | Octets | Format | Membres | µs/op |
|---|---:|---|---:|---:|
| aggregate | — | — | 1 | 30682.517 |
| get | 100 | — | 1 | 0.116 |
| get | 100 | — | 3 | 57.998 |
| get | 10000 | — | 1 | 0.574 |
| get | 10000 | — | 3 | 87.508 |
| get | 1000000 | — | 1 | 23.201 |
| get | 1000000 | — | 3 | 363.431 |
| merge | 100 | — | 1 | 0.300 |
| merge | 100 | — | 3 | 280.960 |
| merge | 10000 | — | 1 | 2.598 |
| merge | 10000 | — | 3 | 316.702 |
| merge | 1000000 | — | 1 | 186.664 |
| merge | 1000000 | — | 3 | 1494.306 |
| put | 100 | — | 1 | 0.150 |
| put | 100 | — | 3 | 196.103 |
| put | 10000 | — | 1 | 1.462 |
| put | 10000 | — | 3 | 245.859 |
| put | 1000000 | — | 1 | 102.953 |
| put | 1000000 | — | 3 | 1536.706 |
| read | — | — | 1 | 2165.880 |
| roundTrip | — | compact | 1 | 0.306 |
| roundTrip | — | custom | 1 | 0.239 |
| roundTrip | — | java | 1 | 0.694 |
| set | 100 | — | 1 | 0.148 |
| set | 100 | — | 3 | 165.976 |
| set | 10000 | — | 1 | 1.160 |
| set | 10000 | — | 3 | 193.976 |
| set | 1000000 | — | 1 | 52.184 |
| set | 1000000 | — | 3 | 718.478 |
| write | — | — | 1 | 6160.913 |
