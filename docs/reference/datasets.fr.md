[Guide de Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](datasets.md)

<!-- À garder synchronisé avec datasets.md. -->

# Datasets

Pour soumettre un plan depuis un membre du cluster, ajoutez
[`legio-dataset-client`](../../legio-dataset-client/README.fr.md) et utilisez
`DatasetClient.connect(node)`. Le client prépare le plan et contacte
un coordinateur Dataset. Il peut aussi servir de point d’entrée pour SQL.

Sur chaque exécuteur, ajoutez [`legio-dataset`](../../legio-dataset/README.fr.md) et activez-le avec
`LegioConfig.builder().service(Datasets.SERVICE).build()`. Les membres de stockage
peuvent conserver les maps sans moteur. Le [premier comptage à trois JVM](../../legio-dataset/README.fr.md#compter-une-map-sans-stocker-de-partition)
fonctionne avec un seul exécuteur sans partition. Pour la reprise des jobs suivis,
activez encore Dataset sur tous les membres de données.

Chaque étape utilise les exécuteurs qui réunissent ses [capacités requises](member-capabilities.fr.md#capacités-fournies-par-les-connecteurs).
Par exemple, une lecture Parquet sur `legio:` nécessite Parquet et Fichiers sur
le même exécuteur. Les autres membres Dataset restent disponibles pour le calcul
sur les maps. Voir [l’essai à cinq JVM](../../scripts/qualification/first-cluster/README.fr.md#placement-à-cinq-jvm).

`Datasets.on(legio)` décrit un traitement de données à la manière de Spark, sans driver : des
transformations **paresseuses** sur une map ou une collection, calculées par les membres quand une
action demande un résultat.

```java
record Order(String customer, double amount) {}

KeyedDataset<String, Double> totals = Datasets.on(legio)
        .<String, Order>fromMap("orders")             // une partition par partition du cluster
        .values()
        .toKeyed(Order::customer, Order::amount)
        .reduceByKey(Double::sum);                    // shuffle : somme de chaque côté
totals.explain();                                     // les étages, rien ne tourne encore
totals.saveToMap("totals");                           // action : lance le job et attend

Map<String, Integer> words = Datasets.on(legio)
        .fromCollection(lines, 4)
        .flatMap(line -> Arrays.asList(line.split(" ")))
        .toKeyed(word -> word, word -> 1)
        .reduceByKey(Integer::sum)
        .collectAsMap();

long evens = Datasets.on(legio).range(0, 1_000_000, 8).filter(n -> n % 2 == 0).count();
```

- **Sources.** `fromMap(name)` lit une map là où elle vit (chaque partition sur son primaire),
  `fromMap(name, clés)` n'en lit que ces clés, quelle que soit sa taille,
  `fromCollection(elements, slices)` découpe une collection, `range(start, end, slices)` des nombres.
- **Transformations.** `map`, `filter`, `flatMap`, `mapPartitions`, `keyBy`, `toKeyed`, `distinct`,
  `repartition` ; sur un `KeyedDataset` : `mapValues`, `filter`, `keys`, `values`, `entries`,
  `reduceByKey`, `groupByKey`, `partitionBy`, `join`. Le partitionnement d'un shuffle se choisit avec
  `Partitioning.likeMaps()` (celui des maps, le défaut pour une map) ou `Partitioning.hash(n)`.
- **Actions.** `collect`, `count`, `reduce`, `foreach`, `collectAsMap`, `saveToMap`, chacune avec sa
  variante `…Async` qui rend un `CompletableFuture`.
- **Agrégations.** `commandes.statistics(Commande::centimes)` calcule en une passe
  `count()`, `sum()`, `min()`, `max()` et `avg()`. La moyenne divise la somme globale par
  l’effectif total. Les actions synchrones `sum`, `min`, `max` et `avg` acceptent aussi
  une projection vers un `long`. À vide, seule la somme vaut zéro, les autres actions
  et `statistics` rendent un optionnel vide. Un dépassement de capacité d’une somme ou
  d’un effectif intermédiaire fait échouer le calcul. Les extrema seuls ne somment rien.
  `countBy(Commande::client)`, puis, sur des données déjà indexées, `countByKey()`,
  `statisticsByKey(Commande::centimes)` et `aggregateByKey(Etat::depuis, Etat::fusionner)`
  restent distribués et paresseux. Chaque ligne produit un état sérialisable et la fusion
  associative s’effectue avant et après redistribution. Une clé absente ne produit aucune ligne.
- **Étages.** Le plan est coupé à chaque shuffle ; les transformations entre deux shuffles tournent
  en une passe sur chaque partition. `explain()` montre ce découpage.
- **Ensembles.** `a.union(b)` conserve toutes les occurrences. Deux collections brutes
  partagent un étage sans redistribution. Pour les autres plans, chaque côté est redistribué
  en tourniquet, sans garantie d’ordre. `a.intersection(b)` garde une occurrence de chaque
  valeur commune selon sa forme sérialisée, comme `distinct()`. Chaque côté élimine les
  doublons par clé avec le même partitionnement, puis la jointure se fait sur place.
  Les deux opérations restent paresseuses et exigent deux sources du même nœud.
- **Localité.** Chaque tâche tourne là où est son entrée : une partition lue dans une map sur son
  primaire, une partition de shuffle sur le membre qui garde le plus d'octets de ses blocs (au plus
  deux fois sa part des tâches d'un étage, pour ne pas surcharger un membre). Un shuffle
  `likeMaps()` dont les clés restent dans leur partition est donc lu sans passer par le réseau.
  `Datasets.on(node).localStats()` compte, par membre, les octets de shuffle écrits, lus en local et lus à
  distance.
- **Co-partitionnement.** Deux maps de même clé ont chaque clé dans la même partition :
  `fromMap("clients").join(fromMap("soldes"))` ne fait aucun shuffle, chaque tâche joint sa partition
  des deux maps sur son primaire. Un côté déjà réparti comme la jointure (une map, le résultat d'un
  `reduceByKey`, `groupByKey`, `partitionBy` ou `join` au même partitionnement, puis `mapValues` ou
  `filter`) est lu sur place ; seul l'autre côté est mélangé. `toKeyed` ou `keyBy` peuvent changer les
  clés et imposent un shuffle. `explain()` montre ce qui bouge.
- **Joindre une petite table sans déplacer la grande.** `grande.broadcastJoin(petite)` copie `petite` une fois
  sur chaque membre qui calcule la jointure, et lit `grande` là où elle est. Le résultat est celui de `join`.
  `broadcastLeftJoin` garde aussi les entrées de `grande` sans correspondance, comme `leftJoin`. Aucune variante ne garde
  celles de `petite` : utilisez `leftJoin` ou `fullJoin`.

    ```java
    commandes.keyBy(Commande::pays).broadcastJoin(pays);                                   // 16 Mio au plus
    commandes.keyBy(Commande::produit).broadcastJoin(produits, BroadcastLimit.bytes(100L << 20)); // 100 Mio
    ```

    La limite porte sur les clés et les valeurs sérialisées, plus 8 octets par entrée. Elle est vérifiée avant toute
    copie : au-delà, l’action échoue avec la taille trouvée, ou recommence en jointure ordinaire avec
    `BroadcastLimit.withFallback(true)`. Prévoyez sur le tas de chaque membre cette taille, plus 20 octets par entrée au
    plus, pour chaque jointure de chaque job en cours. La copie est libérée à la fin du job, même en cas d’échec ou
    d’annulation.

- **Pannes.** Le membre qui lance l'action coordonne le job, dont l'état vit dans le cluster : si ce
  membre tombe, un autre reprend le job là où il en était. Les sorties de shuffle perdues avec un
  membre, ou dont le fichier ne se relit plus, sont recalculées depuis le plan (lignage). Chaque partition du résultat compte une fois,
  mais une fonction peut tourner plusieurs fois : rendez `foreach` et les écritures idempotentes.
  `repartition` et `union` envoient chaque élément au seau de son rang dans sa partition : une
  partition recalculée doit rendre ses éléments dans le même ordre. C'est le cas des maps (lues par
  clé), des collections, des fichiers et des caches ; pour une requête JDBC, ajoutez un `ORDER BY`,
  et gardez des fonctions déterministes avant ces opérations.
- **Shuffle trié, débordement sur disque.** Chaque tâche de map trie sa sortie par clé. Elle la garde
  en mémoire tant que le budget du nœud le permet (`DatasetOptions.SHUFFLE_MEMORY`, 64 Mio par défaut,
  `LEGIO_SHUFFLE_MEMORY`) ; au-delà, elle écrit des lots triés dans des fichiers (`DatasetOptions.SHUFFLE_DIR`, par défaut
  le répertoire temporaire, `LEGIO_SHUFFLE_DIR`) puis les fusionne en un fichier par sortie. Les tâches
  de réduction fusionnent les blocs triés et combinent une clé à la fois : `reduceByKey`,
  `groupByKey` et `join` ne gardent en mémoire que les valeurs d'une clé, plus une plage de chaque
  bloc lu : les blocs sont lus par morceaux, à mesure de la fusion, dans la part de la tâche du même
  budget (`shuffleMemory / taskConcurrency`, de 4 Kio à 1 Mio par bloc). Une partition de réduction
  peut donc dépasser le tas. Les blocs sont fusionnés dans l'ordre des partitions de map, quel que soit le
  membre qui les garde : `reduceByKey` plie les valeurs d'une clé dans l'ordre du dataset, comme
  `reduce`, et une fonction associative suffit (une concaténation donne le même résultat partout). Les fichiers d'un job sont effacés à sa fin, le répertoire à l'arrêt du nœud.
- **Limites.** Les fonctions sont copiées par sérialisation Java (mêmes règles que pour le calcul
  distribué). Le résultat d'un `collect` est rendu en entier au soumetteur et doit tenir dans son tas.
  Les tâches regroupent jusqu'à 256 Kio d'enregistrements par entrée dans une map réservée, hors
  de l'état du job. Un enregistrement plus gros est écrit seul et doit tenir dans une entrée de map.
  `groupByKey` garde toutes les valeurs d'une clé. Une map chiffrée ne peut pas être lue par les tâches.
- **Suivi des jobs.** `datasets.jobs()` liste les jobs de tout le cluster, depuis n'importe quel
  membre, les plus récents d'abord : ceux en cours et ceux finis depuis 10 min environ. Chaque
  `DatasetJob` donne son soumetteur, son coordinateur (un autre membre s'il a repris le job), son
  statut (`RUNNING`, `SUCCEEDED`, `FAILED`), ses dates, son erreur, et pour chaque étage ce qu'il lit
  et écrit, ses tâches faites sur le total (une par partition, ou par groupe de petites partitions et
  morceau de partition déséquilibrée quand l'exécution adaptative a corrigé l'étage) et combien
  chaque membre en a exécuté. La progression
  avance par vague de tâches (l'état du job est écrit à la fin de chaque vague) ; un job échoué
  n'indique plus de tâches faites. Chaque appel relit les états de tous les membres : interrogez-le
  toutes les quelques secondes au plus. La console web affiche la même liste (**Calculs**, onglet **Exécutions**).
- **Variables partagées.** `datasets.broadcast(valeur)` écrit une valeur une fois dans le cluster ;
  les fonctions qui la capturent n'emportent que son identifiant et chaque membre la lit une fois,
  puis la garde en mémoire (`Broadcast.value()`, `destroy()` ou `try` pour la retirer). Un
  `Accumulator` (`datasets.counter()`, `datasets.accumulator(zéro, fusion)`) reçoit des `add` dans les
  fonctions ; chaque tâche ajoute à sa copie, et le membre qui l'a créé fusionne les copies à la fin
  de chaque action. Seule l'exécution retenue de chaque partition compte : une partition recalculée
  après une panne n'est pas comptée deux fois, un job échoué n'ajoute rien.

```java
try (Broadcast<Map<String, String>> pays = Datasets.on(legio).broadcast(paysParClient)) {
    Accumulator<Long> rejetées = Datasets.on(legio).counter();
    Map<String, Double> parPays = Datasets.on(legio)
            .<String, Order>fromMap("orders")
            .values()
            .filter(o -> {
                if (o.amount() < 0) rejetées.add(1L);
                return o.amount() >= 0;
            })
            .toKeyed(o -> pays.value().get(o.customer()), Order::amount)
            .reduceByKey(Double::sum)
            .collectAsMap();
    long ignorées = rejetées.value();                // lu ici, une fois l'action finie
}
```

- **Cache.** `cache()` (ou `persist()`) sur un `Dataset` ou un `KeyedDataset` rend le même
  dataset, gardé dans le cluster une fois calculé : la première action le calcule et chaque tâche
  range sa partition dans une map réservée (`__legio.service:dataset/cache.<id>`), placée dans la
  partition `p` du cluster ; les actions suivantes la relisent sur le primaire de cette partition,
  en mémoire, au lieu de refaire le lignage. Le rangement est fait par les tâches : il continue si le
  membre qui a lancé l'action tombe. Une partition perdue (toutes ses copies parties) ou incomplète
  est recalculée par lignage puis rangée à nouveau : jamais de résultat faux. `unpersist()` efface
  les partitions rangées. **Coût** : la taille sérialisée du dataset, fois `1 + backupCount` (les
  copies des maps), dans le tas des membres jusqu'à `unpersist()` ; une écriture par 256 Kio rangés
  à la première action. Un dataset en cache a au plus autant de partitions que le cluster.

```java
Dataset<Order> grosses = Datasets.on(legio).<String, Order>fromMap("orders").values()
        .filter(o -> o.amount() > 900)
        .cache();
long n = grosses.count();                                  // calcule et range
Map<String, Double> parClient = grosses                    // relit les partitions rangées
        .toKeyed(Order::customer, Order::amount).reduceByKey(Double::sum).collectAsMap();
grosses.unpersist();
```

- **Exécution spéculative.** Par défaut, un job ne lance aucune copie spéculative.
  Utiliser `Datasets.on(legio).forPureFunctions()` uniquement si toutes les fonctions du job,
  sources et branches de jointure comprises, sont déterministes et sans effet externe.
  Cette déclaration vaut pour les jobs construits depuis cette vue. Les lectures de maps,
  les actions d’écriture, `foreach` et le remplissage du cache restent exclus de la spéculation.
  Un ancien plan reste sans déclaration. Mettre à niveau les coordinateurs avant d’envoyer
  des plans déclarés purs. Les reprises après panne restent possibles dans les deux cas.
  Quand 75 % des partitions d'un étage sont faites, une tâche qui tourne
  depuis plus de 1,5 fois la durée médiane des autres (et au moins 1 s) est relancée sur un autre
  membre. La première réponse d'une partition compte, l'autre copie est annulée et sa sortie n'est
  jamais lue ; les accumulateurs comptent la partition une fois. Une tâche qui lit une map en mémoire
  ne tourne que sur son primaire et n'est pas copiée.
- **Exécution adaptative.** Avant de lancer un étage qui ne lit que des shuffles, le coordinateur
  regarde la taille réelle de leurs blocs : les petites partitions gardées par le même membre sont
  lues par une seule tâche (64 Mio au plus, en gardant au moins une tâche par membre et par cœur), et
  une partition cinq fois plus grosse que la médiane (et d'au moins 64 Mio) est coupée par clé en
  morceaux calculés sur plusieurs membres. Toutes les valeurs d'une clé restent dans le même morceau :
  `reduceByKey`, `groupByKey` et `join` restent exacts ; chaque morceau relit toute la partition et
  garde ses clés (plus de réseau, moins de calcul par tâche), et une seule clé très chaude ne se coupe
  pas. La décision est écrite dans l'état du job : le membre qui reprend le job la suit. Après un
  shuffle, `mapPartitions` peut donc voir des partitions regroupées ou coupées.
  `Datasets.on(node).adaptiveStats()` compte, sur le membre coordinateur, les copies lancées et gagnantes,
  les étages adaptés, les partitions regroupées et coupées.

```java
LegioConfig config = LegioConfig.builder()
        .option(DatasetOptions.MAX_SPECULATIVE_COPIES, 4)            // quatre copies simultanées par tour
        .option(DatasetOptions.ADAPTIVE, AdaptiveExecution.DEFAULT
                .withSpeculation(1.5, 0.75, Duration.ofSeconds(1))   // multiple, part faite, délai minimal
                .withTargetPartitionBytes(64L << 20)                 // taille visée d'une tâche regroupée
                .withSkew(5, 64L << 20))                            // partition déséquilibrée : 5 × la médiane, 64 Mio
        .build();                                                    // AdaptiveExecution.OFF : ni l'un ni l'autre
```

Variables : `LEGIO_DATASET_SPECULATION`, `LEGIO_DATASET_SPECULATION_MULTIPLIER`,
`LEGIO_DATASET_SPECULATION_QUANTILE`, `LEGIO_DATASET_SPECULATION_MIN_DELAY_MS`,
`LEGIO_DATASET_MAX_SPECULATIVE_COPIES`,
`LEGIO_DATASET_ADAPTIVE`, `LEGIO_DATASET_TARGET_PARTITION_BYTES`, `LEGIO_DATASET_SKEW_FACTOR`,
`LEGIO_DATASET_SKEW_MIN_BYTES`. Seul le membre qui coordonne un job lit ces réglages.

- **Sources et destinations externes.** `datasets.read(source)` lit un `DataSource` (une partition
  par *split* : un fichier, une plage d'id, un row group) et `dataset.write(sink)` écrit dans un
  `DataSink`, une fois par partition même si une partition tourne deux fois, puis rend le nombre
  d'éléments écrits. Les éléments sont des `Row` (colonnes nommées). `where(Filter)` décrit un filtre
  déclaratif (colonne comparée à une constante, `isNull`, `isNotNull`, `and`, `or`, `not`) : la source applique ce qu'elle
  sait faire, le reste devient un filtre ordinaire, et `explain()` montre ce qui est poussé.
  Les fichiers doivent être visibles de tous les membres : disque partagé ou URI `legio:`.
  Trois modules optionnels fournissent les connecteurs, chacun décrit dans son README :
  [`legio-dataset-csv`](../../legio-dataset-csv/README.fr.md) (`CsvSource`, `CsvSink`),
  [`legio-dataset-jdbc`](../../legio-dataset-jdbc/README.fr.md) (`JdbcSource` découpé par plages, `JdbcSink`
  transactionnel par partition) et [`legio-dataset-parquet`](../../legio-dataset-parquet/README.fr.md)
  (`ParquetSource`, `ParquetSink`, types acceptés, row groups écartés par leurs statistiques, plafonds de lecture).

```java
ParquetSchema schema = ParquetSchema.of(
        ParquetSchema.required("id", ParquetType.INT64),
        ParquetSchema.optional("city", ParquetType.STRING),
        ParquetSchema.required("amount", ParquetType.DOUBLE));
sales.write(ParquetSink.to("/data/sales", schema));                    // part-00000.parquet…

long lyon = Datasets.on(legio)
        .read(ParquetSource.of("/data/sales"))
        .where(Filter.and(Filter.ge("id", 18_000L), Filter.eq("city", "Lyon")))  // row groups sautés
        .count();
List<Row> amounts = Datasets.on(legio)
        .read(ParquetSource.of("/data/sales").columns("id", "amount"))     // city n'est pas lue
        .collect();

JdbcConnector db = JdbcConnector.url("jdbc:postgresql://db/ventes", "legio", "DB_PASSWORD");
Datasets.on(legio)
        .read(JdbcSource.table(db, "orders").partitionedBy("id", 0, 1_000_000, 16))
        .where(Filter.gt("amount", 500.0))                                // WHERE amount > ? en base
        .write(CsvSink.to("legio:/exports/grosses-commandes"));
```

## Relancer un export après un arrêt

`dataset.write(sink)` est un nouvel export à chaque appel. Si l’appelant s’arrête avant la fin, ou ne reçoit pas la réponse,
un nouvel appel peut écrire les lignes deux fois. Donnez un identifiant à l’export pour le relancer sans risque :

```java
Dataset<Row> totals = Datasets.on(legio)
        .read(ParquetSource.of("legio:/sales/2026-03-31"))
        .where(Filter.gt("amount", 0.0));

long written = totals.write("sales-2026-03-31", CsvSink.to("legio:/exports/2026-03-31"));
```

Relancez la même ligne, depuis n’importe quel membre, jusqu’à ce qu’elle rende la main. La destination contient alors chaque partition
une fois, que l’exécution précédente se soit arrêtée pendant le job, entre deux renommages de fichiers, ou après un commit dont la réponse
s’est perdue. Une fois l’export terminé, le relancer ne change rien et rend le même nombre. `writeAsync` et `writeTracked` prennent aussi l’identifiant.

- **L’identifiant** compte 1 à 128 lettres, chiffres, `-` ou `_`. Il nomme un seul export vers une destination : le même
  répertoire, ou la même table de suivi en JDBC. Dérivez-le de ce qui est exporté, pas de l’heure de l’appel.
- **Les lignes doivent être les mêmes.** Les éléments sont recalculés à chaque exécution, et les partitions déjà écrites sont gardées.
  Lisez des entrées qui ne changent plus, avec des fonctions qui donnent le même résultat pour la même entrée. Si les lignes
  ont changé entre-temps, la destination mélange les deux exécutions, et rien ne le signale. Pour placer les lignes de la même
  façon à chaque fois, le job ne lit pas les caches, et ne regroupe ni ne coupe les partitions selon leur taille.
- **Ce qui est refusé.** Le même identifiant avec un autre nombre de partitions, un autre format de fichier dans le même répertoire ou,
  en JDBC, une autre table. Un identifiant invalide, ou une destination qui n’est pas répétable, est refusé avant toute écriture.

La garantie est **un seul effet visible pour une destination qui respecte le contrat**, pas pour n’importe laquelle. Les trois connecteurs de Legio le respectent :

| Destination | Ce que voient les lecteurs | Ce qui se souvient de l’export |
| --- | --- | --- |
| `CsvSink`, `ParquetSink` | Les fichiers apparaissent un par un à la fin. L’export est complet quand `_SUCCESS` est là. | `_SUCCESS`, un fichier texte qui nomme l’export et les 1 000 précédents dans le répertoire. Gardez-le tant que l’un d’eux peut être relancé. |
| `JdbcSink` | Les lignes apparaissent partition par partition, chacune dans une transaction. L’export est complet quand `write` rend la main. | Les lignes de la table de suivi pour cet identifiant. Gardez-les tant que l’export peut être relancé. |

Un répertoire montre un export à la fois. Sans `overwriting()`, un second export est refusé. Avec, le
second remplace le premier, et relancer le premier ne le fait pas revenir. Les fichiers du premier restent, avec
`_SUCCESS`, jusqu’à ce que le second ait écrit tous les siens : un job qui échoue avant ne change rien. Le second les
retire ensuite, puis montre ses fichiers. Pendant ce court moment, il manque des fichiers et `_SUCCESS` est absent, mais ceux
des deux exports ne sont jamais là ensemble. Si l’appelant s’arrête à ce moment, relancez l’export avec son identifiant pour
le terminer. Pendant l’écriture du second, le disque contient les deux. Les exports préparés dans un répertoire avant
qu’un autre s’y termine sont refusés, même relancés : donnez-leur un nouvel identifiant. N’exécutez pas deux exports en
même temps dans un répertoire avec `overwriting()` : l’un des deux, ou les deux, peuvent échouer.

Votre propre destination participe quand elle rend `true` dans `DataSink.repeatable()`. Ses méthodes `prepare`, `write` et `commit` doivent
alors accepter d’être rappelées avec le même identifiant, après un arrêt à n’importe quel moment. La Javadoc de `DataSink`
donne le contrat, et `DataSinkContract`, dans les fixtures de test de `legio-dataset-client`, le vérifie :

```kotlin
dependencies {
    testImplementation(testFixtures("io.fginc.legio:legio-dataset-client:$legioVersion"))
}
```

## Streams distribués sur Dataset

Pour additionner les paiements positifs, partez de la source Legio. Ici, la map
`payments` contient des montants en centimes écrits en texte.

```java
Dataset<String> payments = Datasets.on(legio).<Integer, String>fromMap("payments").values();
long total = payments.stream()
        .map(Long::parseLong)
        .filter(amount -> amount > 0)
        .mapToLong(Long::longValue)
        .sum();

long equivalent = payments.map(Long::parseLong).filter(amount -> amount > 0).sum(Long::longValue);
```

`Dataset<T>.stream()` rend un [`DistributedStream<T>`](../../legio-dataset-client/src/main/java/io/fginc/legio/dataset/api/DistributedStream.java)
paresseux et réutilisable. Chaque opération terminale lance un calcul synchrone.
Sur cette map, chaque primaire lit ses partitions au moment du calcul, convertit,
filtre et additionne sur place. L’appelant combine un sous-total par partition
ayant gardé au moins une valeur. Une nouvelle exécution peut voir des écritures récentes.

| Vue | Appel | Retour |
|---|---|---|
| `DistributedStream<T>` | `filter(Dataset.Predicate<? super T>)` | `DistributedStream<T>` |
| `DistributedStream<T>` | `map(Dataset.Function<? super T, ? extends R>)` | `DistributedStream<R>` |
| `DistributedStream<T>` | `mapToLong(Dataset.ToLongFunction<? super T>)` | `DistributedStream.OfLong<T>` |
| Les deux vues | `count()` | `long`, zéro sur une entrée vide |
| `OfLong<T>` | `sum()` | `long`, zéro sur une entrée vide |
| `OfLong<T>` | `average()` | `OptionalDouble`, vide sans valeur |
| `OfLong<T>` | `min()`, `max()` | `OptionalLong`, vide sans valeur |

La moyenne divise la somme globale par l’effectif global. Un dépassement de capacité
d’une somme intermédiaire ou finale fait échouer `sum()` et `average()`, comme sur
Dataset. Les fonctions doivent tolérer une réexécution. Une capture non sérialisable
échoue à la préparation du calcul. Les classes doivent être disponibles et autorisées
sur les membres exécutants, y compris les classes englobantes des lambdas.

- `parallelStream()` répartit le travail dans la JVM appelante. Sur les entrées
  d’une map, les valeurs y transitent pour être traitées.
- `Dataset.stream()` traite un ensemble fini. La vue ne reprend pas un Stream Java
  déjà construit. Elle ne propose ni tri, ni `distinct`, ni `collect`. Aucun ordre
  global n’est garanti, donc `limit` et `findFirst` restent absents.
- [`Streams.on(legio)`](streaming.fr.md#streaming) traite des événements en continu avec des fenêtres.

La [démo](../../legio-examples/src/main/java/io/fginc/legio/examples/dataset/DistributedStreamDemo.java)
compare les trois sommes avec `./gradlew demo -Pdemo=distributed-stream`.
