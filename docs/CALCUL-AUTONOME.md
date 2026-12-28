# Calcul distribué après la v1 · Feuille de route

**Proposition d’architecture.** Les sections sur l’existant ont été écrites au début de la 1.2.
Pour les fonctions disponibles aujourd’hui, consultez la
[référence Dataset](../README.md#datasets) et les [démos](../legio-examples/README.md#démos).
Les exemples d’API cible illustrent des propositions.

> **[Périmètre 1.2](../ROADMAP.md#12--calcul-et-api-java)** — Le client Java soumet
> un calcul avec un identifiant stable et quitte dès confirmation. Un autre client
> autorisé retrouve le résultat sur un autre membre pendant la durée de conservation.

La démonstration de **valeur à risque (VaR) par simulation Monte Carlo** utilise
des entrées stables fournies par l’application. Si le coordinateur tombe, un survivant
[recalcule l’étape en cours](#ce-qui-survit-déjà-à-une-panne) et termine le job (point 4).
Le versionnement des entrées (point 3) reste un objectif ultérieur.

[Topologie](#topologie) · [Existant](#existant) · [Comparaison avec Spark](#comparaison-avec-spark) ·
[API Dataset en v1.1](#api-dataset-en-v11) ·
[Contrat proposé](#contrat-proposé) · [Streams Java et ExecutorService](#streams-java-et-executorservice) ·
[SQL avec DuckDB 2.0, Quack et Duckherder](#sql-avec-duckdb-20-quack-et-duckherder) ·
[Apache Calcite et le moteur Dataset](#apache-calcite-et-le-moteur-dataset) ·
[Jalons](#jalons) · [Décisions ouvertes](#décisions-ouvertes)

Idée associée, à l’étude : [lots de tâches inspirés de JPPF](LOTS-DE-TACHES.md).

## Topologie

### Qui pilote le calcul si le client se déconnecte ?

Dans [Spark](https://spark.apache.org/docs/latest/cluster-overview.html), le *driver* d’une
application planifie les tâches. Le gestionnaire de cluster alloue les ressources et les
*executors* exécutent les tâches. Le driver peut lui-même tourner dans le cluster. Fermer
le terminal de soumission et perdre le driver sont donc deux événements différents.

Pour Legio, la simplicité recherchée rejoint celle des [modes embarqué et client-serveur
de Hazelcast](https://docs.hazelcast.com/hazelcast/5.7/deploy/choosing-a-deployment-option).
L’exploitant déploie des membres Legio. **La coordination est un rôle temporaire attribué
par calcul.** Aucun processus de pilotage supplémentaire à installer, dimensionner ou élire
pour tout le cluster. Ce principe prolonge les [choix d’architecture de Legio](../ARCHITECTURE.md).

```text
   Client du soir                              Client du matin
   soumet J puis quitte                       consulte J et lit le résultat
          │                                              │
          ▼                                              ▼
     Membre A  ◄────────────►  Membre B  ◄────────────►  Membre C
     reçoit J                  coordonne J              coordonne K
     exécute des tâches        exécute des tâches       exécute des tâches
          └─────────────────────────────────────────────┘
                   Les trois membres communiquent.
```

B continue de coordonner J après le départ du client. Ce dernier conserve
l’identifiant de J et ses informations de connexion. Si B tombe, A ou C reprend J
à partir de son inscription répliquée.

| Mode d’accès | Ce que lance l’utilisateur | Participation au calcul |
|---|---|---|
| Embarqué | Une application Java qui appelle `LegioNode.start()` | Membre de données par défaut. Peut stocker, soumettre, coordonner et exécuter. |
| Membre *lite* | Une application Java avec `liteMember(true)` | Rejoint le cluster et peut soumettre. Ne stocke aucune partition et n’exécute pas les tâches de `ClusterExecutor`. Peut aujourd’hui coordonner une action Dataset. |
| Client HTTP | La CLI, Nuntius ou une application distante | Reste hors du cluster. Le serveur contacté reçoit les demandes exposées par l’API. |

Il faut au moins un membre de données. Pour tolérer sa perte, l’état nécessaire
à la reprise doit exister sur un autre membre. Un client HTTP et un membre *lite*
ne constituent pas des copies de secours.

## Existant

### Ce qui survit déjà à une panne

Trois questions permettent de choisir l’API. Qui suit les tâches ? Qui termine le calcul ?
Où le résultat reste-t-il accessible après la disparition du processus appelant ?

| API actuelle | Si un membre de calcul tombe | Si le soumetteur disparaît |
|---|---|---|
| `executor().submit()`, `submitToKeyOwner()` | Relance sur un autre membre ou sur le nouveau primaire de la clé. Une tâche peut s’exécuter plusieurs fois. | Le suivi et le `CompletableFuture` restent locaux. Il n’existe pas de résultat à reprendre par identifiant. |
| `submitToMember()`, `broadcast()` | Le futur associé au membre perdu échoue. La tâche visait précisément ce membre. | Les autres exécutions peuvent continuer, mais le client perd ses futurs. |
| `jobs().submitDetached(id, JobDefinition.of(Mandatum.aggregate(…)))` | Le coordinateur relance les partitions manquantes si un primaire disparaît. S’il tombe lui-même, un survivant recalcule l’étape en cours. Les étapes validées sont conservées. | Après le reçu, le cluster additionne les contributions et publie le résultat pour les lecteurs autorisés. |
| `executor().aggregate()` | Les partitions manquantes sont recalculées. Une contribution par partition est retenue. | La réduction finale se déroule chez l’appelant. Sa disparition interrompt ce chemin de restitution. |
| `Datasets.on(node)` | Le moteur reconstruit les sorties de redistribution perdues à partir du plan. | Après enregistrement du job, un autre membre peut reprendre la coordination. Une sortie `saveToMap` reste consultable. Le futur d’un `collect()` ne se rattache pas depuis une nouvelle JVM. |
| `jobs().submit(id, task)`, `submitPlan(id, …)` | Reprise sur le nouveau primaire du nom. Une étape inachevée peut être rejouée. | Un autre membre peut lire `status(id)` et `result(id)` en Java tant qu’une copie survit et que le job n’a pas été retiré. |

Un job nommé est répliqué **en mémoire**. L’arrêt de tous les membres perd la file.
Les jobs Dataset terminés restent visibles environ dix minutes dans le suivi. Cette
visibilité ne garantit pas la récupération de la valeur de retour d’une action.

Les implémentations à consulter sont [ClusterExecutor](../legio-core/src/main/java/io/fginc/legio/ClusterExecutor.java),
[ClusterJobs](../legio-core/src/main/java/io/fginc/legio/ClusterJobs.java),
[DatasetService](../legio-dataset/src/main/java/io/fginc/legio/dataset/DatasetService.java)
et [JobCoordinator](../legio-dataset/src/main/java/io/fginc/legio/dataset/JobCoordinator.java).
Le test [SimulatedDatasetTest](../legio-core/src/test/java/io/fginc/legio/sim/SimulatedDatasetTest.java)
fait tomber le coordinateur après le début du travail et vérifie la map produite depuis un survivant.
Pour un calcul détaché, [SimulatedCoordinatorLossTest](../legio-core/src/test/java/io/fginc/legio/sim/SimulatedCoordinatorLossTest.java)
le fait tomber après le reçu, pendant une étape, pendant la réduction, entre la dernière contribution
et la publication, et pendant la publication.

**Quand le coordinateur d’un calcul détaché tombe**, les autres membres le constatent en quelques
secondes (`suspicionTimeout`, 5 s par défaut). Le membre qui détient alors l’inscription du job relance
l’étape en cours. Il repart du résultat de l’étape précédente. Les contributions déjà reçues pour
l’étape interrompue sont recalculées, elles ne sont gardées que dans la mémoire du coordinateur. Le
résultat et `SUCCEEDED` sont écrits ensemble : le job est soit terminé, soit repris.

Voici ce qu’on peut déjà faire avec deux membres Java du même cluster. Le nom est
réservé jusqu’au retrait du job. Après une réponse perdue, il faut vérifier le statut
avant de décider si une nouvelle soumission est nécessaire.

```java
// Sur le membre A, avec un identifiant libre
boolean created = a.jobs().submitPlan("facture-42", ctx -> 40, (ctx, total) -> (int) total + 2);
```

```java
// Plus tard, sur le membre B, même si A a quitté le cluster
var jobs = b.jobs();
var status = jobs.status("facture-42");
if (status != null && status.state() == ClusterJobs.State.SUCCEEDED) {
    Object total = jobs.result("facture-42");  // 42
}
```

Ici, le cluster reçoit deux étapes dès la soumission. Les deux démos de VaR
montrent comment choisir entre une réduction chez l’appelant et une réduction dans le cluster.

### Ce que montrent les démos

Depuis la racine du dépôt, ces commandes illustrent cinq garanties différentes.

| Commande disponible | Ce qu’il faut observer |
|---|---|
| `./gradlew demo -Pdemo=compute` | Un membre *lite* délègue une tâche, cible le propriétaire d’une clé, diffuse du travail et agrège des résultats. |
| `./gradlew demo -Pdemo=durable` | Un survivant retrouve le résultat d’un job nommé après le départ de son soumetteur. |
| `./gradlew demo -Pdemo=plan` | La seconde étape consomme le résultat validé de la première. Le plan est séquentiel. |
| `./gradlew demo -Pdemo=var` | Le calcul retrouve la même VaR après la perte d’un membre de données. L’application qui additionne les vecteurs reste présente. |
| `./gradlew demo -Pdemo=var-detached` | Le calcul termine sa réduction après le départ du client. Une nouvelle JVM vérifie les 25 contributions et les deux indicateurs au centime. |

Les deux démos répartissent 10 000 positions en 25 portefeuilles et régénèrent
4 000 scénarios sur chaque membre à partir de la même graine. Les positions restent
sur leur primaire. Dans [`var`](../legio-examples/src/main/java/io/fginc/legio/examples/compute/VarDemo.java),
l’application additionne les vecteurs de profits et pertes. Dans [`var-detached`](../legio-examples/README.md#var-détachée),
le cluster attend la fin de la JVM cliente, additionne les vecteurs puis publie le rapport.

### Au-delà de MapReduce

- **Tâches indépendantes et collecte des réponses.** `submit` répartit les tâches à tour de rôle.
  `broadcast` renvoie un futur par membre de données. L’appelant peut les combiner.
- **Calcul au plus près des données.** Une [clé d’affinité](../README.md#clés-daffinité)
  rapproche les entrées utiles. Pour une lecture suivie d’une modification atomique,
  `executeOnKey` exécute un processeur d’entrée sur le primaire sous le verrou de partition.
- **Calcul récurrent.** `schedule` réserve une échéance avant l’exécution. Une panne peut faire
  manquer cette échéance. `service` maintient une tâche longue sur le primaire du nom.
  Deux côtés isolés du réseau peuvent chacun lancer une instance.
- **Flux continus.** [Streaming](../README.md#streaming) fournit fenêtres, temps d’événement
  et gestion des retards. La garantie de livraison exactement une fois dépend notamment
  de l’activation des checkpoints et d’une destination transactionnelle.

## Comparaison avec Spark

Le tableau compare les mécanismes décrits dans les guides [RDD](https://spark.apache.org/docs/latest/rdd-programming-guide.html)
et [Spark SQL](https://spark.apache.org/docs/latest/sql-performance-tuning.html).
Il ne mesure ni les performances ni la capacité maximale des deux systèmes.

| Mécanisme | Ce que Legio sait faire | Limite ou conséquence |
|---|---|---|
| Graphe de dépendances (DAG) | [StagePlanner](../legio-dataset-client/src/main/java/io/fginc/legio/dataset/api/StagePlanner.java) découpe le plan Dataset en étapes. `explain()` montre le plan. | Les dépendances entre tâches métier arbitraires restent à définir. `submitPlan` enchaîne les étapes dans l’ordre. |
| Évaluation paresseuse | Les transformations sont décrites avant une action comme `count`, `collect` ou `write`. | Une source externe peut énumérer ses partitions dès `read`. Un filtre Java opaque limite les réécritures automatiques. |
| RDD et lignage | `Dataset<T>` et `KeyedDataset<K,V>` décrivent un plan immuable et partitionné. Les sorties perdues peuvent être recalculées. | Une map source peut évoluer pendant un job. Pour un résultat reproductible, figer ou versionner les entrées. |
| Cache en mémoire | `cache()`, `persist()` et `unpersist()` réutilisent des partitions répliquées. | Le coût inclut les copies. Le débordement des données de shuffle sur disque est distinct du cache Dataset. |
| Driver et exécutants | Pour un Dataset, le membre qui lance l’action coordonne initialement le job. Un autre peut prendre le relais. | La récupération du résultat dépend encore de l’API choisie. |
| Dépendances locales et redistribution (*shuffle*) | Les opérations locales s’enchaînent en une passe. Deux maps co-partitionnées peuvent être jointes sur place. | Changer la clé peut imposer une redistribution. Mesurer les octets locaux et distants avec `localStats()`. |
| Variables diffusées et accumulateurs | `Datasets.on(node).broadcast(x)` met une valeur en cache par membre. `counter()` et `accumulator()` fusionnent les contributions retenues. | `executor().broadcast(task)` diffuse du travail. Les accumulateurs Dataset sont consolidés chez leur créateur. |
| DataFrames et Catalyst | `Row`, `where(Filter)` et les connecteurs permettent de pousser certains filtres vers JDBC ou d’écarter des groupes de lignes Parquet. | Un optimiseur SQL complet avec génération de code reste [hors périmètre](../ROADMAP.md#hors-périmètre). |

Le [moteur Dataset](../README.md#datasets) exploite aussi la localité, le regroupement des petites
partitions et la découpe des partitions déséquilibrées par clé. L’exécution spéculative
peut lancer une seconde tentative pour une tâche lente. Une clé très dominante reste une
limite de cette découpe. Ces mécanismes sont à réutiliser avant d’ajouter un nouvel ordonnanceur.

## API Dataset en v1.1

La [feuille de route 1.1](../ROADMAP.md#legio-11) donne la priorité aux calculs Java
courants, au suivi des jobs Dataset et au diagnostic réseau. Le [banc de classement](../legio-bench/README.md)
compare sur trois JVM le coût du top 10 à celui d’une collecte d’un million de totaux.

### Compter les commandes par ville et classer les résultats

Prenons le [guide de calcul](guides/calcul.md) avec quatre commandes pour Paris, Lyon,
Paris et Nice. On veut les deux premières villes par nombre de commandes décroissant.
À égalité, le nom de ville le plus petit selon `String.compareTo` passe en premier.
Le résultat attendu est `[Paris=2, Lyon=1]`.

En v1, on peut écrire ce calcul ainsi pour un petit résultat. Le tri local reçoit une
entrée par ville, même si deux suffisent au client.

```java
Dataset<String> villes = Datasets.on(legio)
        .<String, String>fromMap("commandes").values();
var parVille = villes.toKeyed(ville -> ville, ville -> 1L).reduceByKey(Long::sum);
var deux = parVille.entries().collect().stream()
        .sorted(Commandes::comparer).limit(2).toList();
```

En v1.1, la même source alimente directement un classement distribué.

```java
KeyedDataset<String, Long> parVille = villes.countBy(ville -> ville);
List<Map.Entry<String, Long>> deux =
        parVille.entries().takeOrdered(2, Commandes::comparer);
```

Les deux exemples utilisent la même méthode dans la classe `Commandes`.

```java
static int comparer(Map.Entry<String, Long> a, Map.Entry<String, Long> b) {
    int n = Long.compare(b.getValue(), a.getValue());
    return n != 0 ? n : a.getKey().compareTo(b.getKey());
}
```

### Contrat des opérations

- `Dataset<T>.countBy(clé)` renvoie un `KeyedDataset<K, Long>`. Sur des données
  déjà indexées, `KeyedDataset<K, V>.countByKey()` compte les occurrences de chaque clé.
  Les deux transformations restent paresseuses. On peut enchaîner une jointure ou
  appeler `saveToMap` pour conserver tous les totaux dans le cluster.
- `takeOrdered(k, comparateur)` est une action. Chaque tâche garde au plus `k` candidats.
  La fusion conserve au plus `k` éléments à la fois et le client reçoit au plus `k`
  résultats au total. Le calcul peut parcourir toute la source. Il conserve les doublons.
  Un comparateur sérialisable avec un critère de départage permet un résultat reproductible.
- Pour une entrée vide ou `k == 0`, la liste est vide. Un `k` négatif est rejeté avant
  tout envoi. Si `k` dépasse la taille de l’entrée, tous les éléments sont rendus dans l’ordre.
  `takeOrderedAsync` respecte les mêmes règles et renvoie un `CompletableFuture`.
- `explainTakeOrdered(k, comparateur)` décrit aussi la sélection locale et la fusion globale
  sans déclencher le calcul.

### Agréger et joindre sans perdre de données

- **Agrégations.** `statistics(Commande::centimes)` calcule le nombre de lignes, la somme,
  les extrema et la moyenne en une passe. La moyenne divise la somme globale par l’effectif
  total. Avec une projection vers un `long`, `sum` vaut zéro à vide. `avg`, `min`, `max`
  et `statistics` rendent alors un optionnel vide. Un dépassement d’une somme ou d’un effectif
  intermédiaire fait échouer le calcul. `min` et `max` seuls ne calculent aucune somme.
  Sur des données indexées, `statisticsByKey` et `aggregateByKey(Etat::depuis, Etat::fusionner)`
  combinent les états localement puis après redistribution. La fusion doit être associative.
- **Jointures.** `leftJoin` conserve les lignes de gauche sans correspondance. `fullJoin`
  conserve aussi les lignes isolées à droite. `Side.absent()` distingue une ligne manquante
  de `Side.of(null)`. Deux lignes à gauche et trois à droite pour la même clé produisent
  six paires, même après rejeu. Les côtés déjà partitionnés de manière compatible sont lus sur place.
- **Ensembles.** `union` conserve toutes les occurrences. Les collections brutes peuvent
  partager un étage. Les autres sources sont redistribuées en tourniquet. `intersection`
  réduit chaque côté par clé sérialisée comme `distinct()`, puis joint les clés sur place.
  Chaque valeur commune apparaît une fois.

### Suivre un job et récupérer son résultat

Les actions suivies comme `takeOrderedTracked` rendent un identifiant et un futur local.
Le [guide de publication](guides/calcul.md#retrouver-un-résultat-depuis-une-autre-jvm)
montre comment autoriser la lecture ou l’annulation par un autre membre. La publication
est explicite et couvre aussi les nouvelles tentatives après perte du cache. La console
`dataset outcome <id>` donne l’état de cette action complète. Une annulation peut
laisser des effets externes. Le statut `EXPIRED` reste consultable environ une minute
après la fin du délai de conservation.

La 1.1 exige la présence du soumetteur jusqu’à la publication et une copie du résultat
pour les lectures ultérieures. La 1.2 vise le [calcul détaché](#contrat-proposé)
dès l’acceptation.
La reprise après arrêt complet du cluster demande un contrat de persistance distinct.

### Comment valider la v1.1

1. Recompiler les exemples v1 sans modification et exécuter un client compilé avec la v1
   sur les bibliothèques v1.1. Préserver notamment les signatures de `reduceByKey`,
   `groupByKey`, `join`, `collect` et `collectAsMap`.
2. Comparer les résultats avec le tri Java de référence sur un et trois membres, avec
   des partitions vides, une clé très fréquente, des égalités à la limite du classement
   et une tâche rejouée après panne. Utiliser une source figée pour ces comparaisons.
3. Sur un million de clés distinctes et pour `k = 10`, vérifier les dix résultats,
   mesurer les octets reçus et la mémoire maximale du coordinateur, puis comparer avec
   `collect()`. Distinguer les échanges nécessaires au comptage de ceux du classement.
   Vérifier que le classement ne rapatrie pas la liste complète des clés.
4. Agréger les valeurs `[10]` et `[20, 30, 40]` réparties sur deux partitions.
   La moyenne globale doit être 25. Vérifier également les clés sans correspondance
   et les doublons des deux côtés d’une jointure.
5. Lire le résultat publié depuis un autre membre, puis tester l’expiration, une
   annulation concurrente avec la fin du calcul et la restitution en console.
   Vérifier que les résultats des tentatives abandonnées restent invisibles.
   Tester à part la collecte plafonnée et le lecteur progressif.

## Contrat proposé

**Disponible.** La soumission, le reçu, le suivi et l’annulation sont livrés par
[`jobs().submitDetached`](guides/calcul.md#détacher-un-calcul-de-son-client). Le [réducteur](#ce-qui-fonctionne-déjà)
produit la valeur finale ou une entrée pour l’étape suivante. La [publication](guides/calcul.md#publier-une-sortie-volumineuse)
définit la durée de conservation et le traitement des résultats volumineux.

### Choisir entre appel direct et calcul détaché

Conserver les appels actuels pour les calculs courts dont le client attend la réponse.
Pour un calcul détaché, rendre le choix explicite. L’appelant fournit un identifiant
stable avant l’envoi. Il peut ainsi retrouver le job même s’il perd la réponse.

**Exemple.** `definitionVaR` est une `JobDefinition` qui nomme les étapes et les lecteurs. Le
[README](../README.md#calcul-détaché) décrit les réponses et les refus.

```java
// Processus du soir. L’application maintient les entrées stables.
var id = "var-portefeuille-42-2026-12-21";
var recu = legio.jobs().submitDetached(id, definitionVaR);
// Le reçu confirme que le cluster peut poursuivre sans ce processus.
```

```java
// Processus du matin, connecté à un autre membre.
var id = "var-portefeuille-42-2026-12-21";
if (legio.jobs().status(id).state() == ClusterJobs.State.SUCCEEDED) {
    var rapport = legio.jobs().result(id);
}
```

La [CLI](../legio-cli/README.md#jobs-et-applications) expose `legio job result <id>`.
Depuis [Java 21](../legio-api/README.md#calcul-détaché) ou [Python](../clients/python/README.md#nuntius),
le client soumet une référence à une tâche déployée. Le serveur vérifie les droits du demandeur
et ceux du membre qui relit le résultat ou demande l’annulation.

### Ce que doit garantir le cluster

| Événement | Comportement attendu en mode détaché |
|---|---|
| Réponse à la soumission perdue | Réessayer avec le même identifiant et la même définition retrouve le job. Réutiliser cet identifiant avec une autre définition signale un conflit. |
| Client déconnecté après acceptation | Le calcul continue. L’annulation exige une demande explicite du client. |
| Coordinateur perdu | Un survivant garde les étapes validées et recalcule l’étape en cours. Le membre qui détient l’inscription refuse la réponse d’une tentative remplacée. [Pendant une coupure réseau](guides/calcul.md#pendant-une-coupure-réseau), un seul côté poursuit le job. Garder aussi les contributions déjà reçues reste à étudier. |
| Deux tentatives terminent la même partition | Une seule contribution entre dans la réduction. Les effets externes des tâches doivent tolérer les reprises. |
| Résultat volumineux | Au-delà de 256 Kio, la tâche peut rendre une [référence à une map dédiée](guides/calcul.md#publier-une-sortie-volumineuse). Legio vérifie le nombre de lignes sans les rassembler. L’application maintient la sortie stable. |
| Résultat expiré | Après le délai choisi avec `retainResultFor` (24 h par défaut), `status` distingue un résultat expiré (`EXPIRED`), un identifiant inconnu (`null`) et un calcul échoué (`FAILED`). Les métadonnées restent présentes jusqu’à `remove`. |
| Arrêt complet du cluster | En mode mémoire, aucune garantie de reprise. Un futur mode persistant devra définir ce qu’il restaure, y compris les versions du code et des données. |

### Jusqu’où mutualiser les moteurs ?

Partager d’abord le contrat public, l’identité du job, son état, les droits et
la restitution des résultats. Laisser au moteur Dataset la gestion des partitions,
du lignage et des échanges. Garder les tâches courtes sur le chemin direct de
`ClusterExecutor`. Le premier prototype doit montrer ce qui manque réellement à
`ClusterJobs` pour porter une agrégation détachée.

L’inscription du job porte le numéro de la tentative et le processus qui l’exécute. Au moment
de publier une sortie, le cluster vérifie que cette tentative a encore le droit
de le faire. Un bail expiré ne suffit pas à garantir l’unicité pendant une partition
réseau. Pour un effet irréversible, définir avant livraison si la publication doit
attendre un quorum et comment la destination rejette une ancienne tentative.

## Streams Java et ExecutorService

### Peut-on passer Legio à un Stream Java ?

**Non, ni en Java 21 ni en Java 25.** [`parallel()`](https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/util/stream/BaseStream.html#parallel%28%29)
et `parallelStream()` ne prennent aucun `Executor`. Avec OpenJDK, lancer l’opération terminale
dans un `ForkJoinPool` dédié permet de piloter le parallélisme local. Cette technique reste
dans une seule JVM et l’API Stream ne garantit aucun mécanisme de sélection du pool.
En particulier, `payments.entrySet().parallelStream()` lit les entrées par pages
chez l’appelant, comme le montre [`LegioMap.entrySet()`](../legio-core/src/main/java/io/fginc/legio/LegioMap.java).

### Ce qui fonctionne déjà

Pour additionner les paiements positifs en centimes, envoyer la fonction aux membres
qui possèdent les données. Chaque [`PartitionMapper`](../legio-core/src/main/java/io/fginc/legio/PartitionMapper.java)
reçoit un `Stream<Map.Entry<K, V>>` Java sur le primaire de la partition.

```java
PartitionMapper<String, Long, Long> subtotal = entries -> entries
        .mapToLong(entry -> entry.getValue())
        .filter(cents -> cents > 0)
        .sum();
long total = legio.executor().aggregate("payments", subtotal, Long::sum).join();
```

Seuls les sous-totaux reviennent à l’appelant. Une partition vide contribue zéro.
Si le primaire change, Legio peut rejouer la fonction et conserve une seule contribution
par partition. Avec cet appel direct, `Long::sum` s’exécute chez l’appelant.

Pour quitter dès le reçu, confier aussi la réduction au cluster. Réutiliser le
même `subtotal` et autoriser un autre membre à relire le résultat.

```java
var aggregation = Mandatum.aggregate("payments", subtotal, Math::addExact);
var definition = JobDefinition.of(aggregation).readableBy("matin");
var recu = legio.jobs().submitDetached("paiements-2026-12-24", definition);
```

Le membre de données chargé du job laisse sa place aux tâches de partition
pendant l’attente, y compris avec `taskConcurrency(1)`. Il combine les sous-totaux
dans l’ordre croissant des numéros de partition. Les contributions `null` sont
ignorées. Si toutes sont `null`, le résultat vaut `null`. Une erreur du réducteur,
par exemple un dépassement de capacité avec `Math::addExact`, fait échouer le
calcul avant toute publication du résultat.

- Écrire un réducteur associatif et sérialisable (`Dataset.BinaryOperator`).
  Une capture non sérialisable provoque un refus avant le reçu. Les classes doivent
  être disponibles sur les membres. Pour une application déployée, envelopper
  `subtotal` avec `applications().mapper` et `aggregation` avec `applications().task`.
- Garder les données stables pendant tout le calcul et éviter les effets de bord.
  Une partition rejouée peut déclencher plusieurs fois une écriture externe même
  si son montant ne compte qu’une fois. La reprise après la perte du coordinateur recalcule toute l’étape.

La [démo des paiements](../legio-examples/src/main/java/io/fginc/legio/examples/compute/DetachedPayments.java)
(`./gradlew demo -Pdemo=payments`) attend que la JVM cliente soit arrêtée avant de
lancer l’agrégation. Les deux membres de données retrouvent les 2 042 centimes du
calcul séquentiel.

### Jusqu’où reprendre la syntaxe des Streams ?

Le [point 7](../ROADMAP.md#12--calcul-et-api-java) s’appuie sur
[`Dataset.stream()`](../README.md#streams-distribués-sur-dataset). La vue construit
un plan Dataset depuis la source et exécute les filtres et projections dans chaque
partition. La [démo des paiements](../legio-examples/src/main/java/io/fginc/legio/examples/dataset/DistributedStreamDemo.java)
compare le total des paiements positifs à celui de Dataset et du Stream Java local.

Un `Stream` Java déjà construit ne fournit aucune API publique pour en extraire les étapes.
Garder les Streams natifs à l’intérieur des partitions et réserver `Streams.on(legio)`
aux flux continus avec fenêtres et temps d’événement. La première version couvre
`filter`, `map`, `mapToLong`, `count`, `sum`, `average`, `min` et `max`. Le tableau
décrit aussi les contraintes des opérations à envisager plus tard.

| Opération | Travail par partition | Travail à l’échelle du cluster |
|---|---|---|
| `filter`, `map`, `flatMap` | Enchaîner les fonctions sur le Stream local. | Rendre le code et les objets capturés disponibles sur les membres. |
| `count`, `sum`, `average` | Calculer la somme, l’effectif ou les deux. | Pour la moyenne, diviser la somme totale par l’effectif total et traiter le cas vide. |
| `distinct`, `sorted` | Dédupliquer ou trier localement. | Éliminer les doublons entre partitions ou fusionner les séquences triées. |
| `limit`, `findFirst` | Sélectionner des candidats. | Appliquer une limite globale et définir l’ordre de parcours avant de promettre un premier élément. |

### Quel rôle pour ExecutorService ?

[`CompletableFuture.supplyAsync`](https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/util/concurrent/CompletableFuture.html)
et `thenApplyAsync` acceptent un `Executor`. C’est aussi le cas de `SubmissionPublisher`
et de `HttpClient.Builder.executor(...)`. Ces API peuvent
soumettre leurs propres `Runnable`, sans garantie de sérialisation ni d’accès à l’état
de la JVM d’origine depuis un autre membre. Garder ces tâches de coordination locales
et soumettre explicitement les calculs distants via `legio.executor().submit(tâche)`,
où la tâche implémente `Mandatum`.

Le [point 8](../ROADMAP.md#12--calcul-et-api-java) fournit
[`legio.executorService()`](../README.md#exécuter-des-tâches-java-avec-executorservice).
La démo `./gradlew demo -Pdemo=executor-service` utilise les mêmes `Callable` en local
puis sur deux membres de données. Les tâches et leurs captures sont sérialisées avant
envoi. Chaque adaptateur gère ses propres attentes et sa fermeture laisse le membre actif.
Le `Future` reste lié à la JVM cliente. Le suivi après déconnexion relève du
[calcul détaché](#contrat-proposé).

## SQL avec DuckDB 2.0, Quack et Duckherder

**Point de départ proposé.** Tester DuckDB embarqué sur chaque membre de données dans
un module optionnel `legio-sql-duckdb`. Le [pilote JDBC](https://duckdb.org/docs/2.0/clients/java/overview)
et les bibliothèques natives resteraient hors de `legio-core`. L’application pourrait
soumettre une requête à n’importe quel membre via une future API `legio.sql()`.
Un membre assurerait la coordination le temps du calcul, sans driver dédié à déployer.

### Qui exécute la requête ?

| Option | Ce qu’elle apporte | Ce que Legio doit vérifier ou fournir |
|---|---|---|
| DuckDB embarqué | SQL local, lecture [Parquet](https://duckdb.org/docs/2.0/data/parquet/overview) avec filtres et projections, échanges Arrow via le pilote Java. | Découper le plan, affecter les partitions, redistribuer les lignes entre membres et reprendre les étapes perdues. |
| DuckDB avec [Quack](https://duckdb.org/quack/faq) | Plusieurs clients accèdent à une instance distante. [`CONNECT` et `DISCONNECT`](https://duckdb.org/docs/2.0/sql/statements/connect) permettent d’y envoyer du SQL puis de fermer la connexion. | Quack reste en bêta dans la version 2.0. Il ne répartit pas une requête entre plusieurs serveurs. Mesurer l’intérêt d’un accès distant en plus du transport Legio. |
| [Duckherder](https://duckdb.org/community_extensions/extensions/duckherder) | Cette extension communautaire propose une exécution distribuée avec un driver, des workers, gRPC et Arrow Flight. Elle permet de fournir ses propres implémentations de ces rôles. | Vérifier la compatibilité avec DuckDB 2.0 sur les plateformes visées, les opérations réellement distribuées et la reprise si le driver tombe. Tester si les membres Legio peuvent assumer ces rôles sans processus dédié. |
| [Apache Calcite](https://calcite.apache.org/docs/) | Analyse et validation du SQL, règles d’optimisation personnalisables. | Comparer la traduction vers Dataset en Java avec la délégation de fragments locaux à DuckDB. |

Commencer par des fichiers Parquet immuables répartis entre les membres. Pour exposer
ensuite un Dataset ou une map comme table, définir le schéma, les droits et la version
des données lues. Lire une seule copie de chaque partition. Comparer les conversions
ligne par ligne aux transferts par lots Arrow, mémoire native comprise.

### Exemple de moyenne par pays

Pour répondre à `SELECT country, AVG(amount) FROM payments GROUP BY country`, le
prototype peut utiliser deux requêtes écrites à l’avance. Chaque membre traiterait ses
partitions. Legio rassemblerait les résultats intermédiaires dans `partials` pour la
réduction finale. Ce premier essai permet de mesurer les transferts avant d’investir
dans un planificateur SQL général.

```sql
-- Sur chaque membre, avec une vue payments limitée aux partitions qui lui sont affectées
SELECT country, SUM(amount) AS subtotal, COUNT(amount) AS n
FROM payments
GROUP BY country;

-- Sur le membre chargé de la réduction
SELECT country, SUM(subtotal) / NULLIF(SUM(n), 0) AS mean_amount
FROM partials
GROUP BY country;
```

Un pays avec un paiement de 100 sur un membre et trois paiements de 20 sur un autre
doit donner **40**. La moyenne des deux moyennes locales donnerait 60. `COUNT(amount)`
ignore les valeurs nulles et `NULLIF` préserve le résultat `NULL` d’un groupe sans
montant renseigné.

Si les résultats intermédiaires deviennent trop volumineux, répartir les sous-totaux
par pays avant la réduction. Pour une jointure, comparer les tables déjà partitionnées
sur la même clé, la diffusion d’une petite table et la redistribution des deux côtés.
Une reprise doit remplacer la contribution perdue sans compter deux fois une partition.

## Apache Calcite et le moteur Dataset

**Voie retenue pour la 1.3.** Le module [`legio-sql`](../legio-sql/README.md) traduit déjà le filtrage, la
projection, l’agrégation et les jointures par égalité. La suite de cette section garde l’étude d’origine, agrégats et jointures compris.

**Peut-on proposer du SQL sans DuckDB ?** Oui, en développant un adaptateur qui
traduit un plan Calcite en opérations Dataset. Cette voie permettrait de garder
l’exécution entièrement en Java. DuckDB resterait une option pour accélérer des étapes
locales. Les deux voies conserveraient le même coordinateur Legio.

Le [planificateur de Calcite](https://calcite.apache.org/javadocAggregate/org/apache/calcite/tools/Planner.html)
analyse la requête et vérifie les noms et les types à partir du catalogue fourni par
l’application. Il produit un plan logique qui décrit les opérations relationnelles.
Des [règles et un modèle de coût](https://calcite.apache.org/docs/algebra.html)
permettent ensuite de choisir un plan physique parmi les stratégies disponibles.
Pour comparer ces stratégies, Legio devrait fournir le partitionnement des tables,
des estimations de taille après filtrage et le coût des transferts entre membres.

### Exemple de choix de jointure

```sql
SELECT p.portfolio, SUM(p.exposure) AS total_exposure
FROM positions p
JOIN clients c ON p.client_id = c.id
WHERE c.country = 'FR'
GROUP BY p.portfolio;
```

Appliquer le filtre aux clients avant la jointure et ne conserver que les colonnes
utiles. Le choix suivant dépend de la répartition des données.

- Si les deux tables sont déjà réparties de manière compatible par identifiant client,
  les joindre sur place. [`StagePlanner`](../legio-dataset-client/src/main/java/io/fginc/legio/dataset/api/StagePlanner.java)
  sait déjà éviter ces échanges pour une jointure Dataset.
- Si les clients retenus tiennent dans la mémoire de chaque membre, les copier partout
  avec `broadcastJoin`. `legio-sql` le fait de lui-même pour une petite table Parquet.
- Sinon, redistribuer par identifiant client les côtés qui en ont besoin.

Même avec une jointure locale, un portefeuille peut couvrir plusieurs membres.
Calculer des sommes partielles puis les regrouper par portefeuille. Vérifier dans
`explain()` que les échanges de la jointure et ceux de l’agrégation sont distingués.

### Traduction proposée pour le module optionnel `legio-sql`

| Opérateur Calcite | Cible Legio envisagée | Point à vérifier |
|---|---|---|
| `TableScan` | `Datasets.on(node).fromMap(...)` ou `Datasets.on(node).read(...)` | Associer les colonnes au schéma et à la version des données autorisée. |
| `Filter`, `Project` | `where(Filter)`, `filter(...)`, `map(...)` | Pousser uniquement les expressions prises en charge par la source. Respecter les types et la logique SQL à trois valeurs. |
| `Join` | [`KeyedDataset.join(...)`](../legio-dataset-client/src/main/java/io/fginc/legio/dataset/api/KeyedDataset.java) pour une équijointure interne | Conserver les correspondances multiples. Avec `=`, deux clés nulles ne se correspondent pas. |
| `Aggregate` | `reduceByKey(...)` avec un état intermédiaire | Distinguer `COUNT(*)` de `COUNT(colonne)` et préserver `NULL` pour une somme sans valeur. |
| `Exchange` | `partitionBy(...)` ou réutilisation du partitionnement | Éviter une redistribution redondante. |

Commencer par ce sous-ensemble et signaler avant exécution toute opération non prise
en charge. Le tri global et l’union avec suppression des doublons demanderaient
des règles supplémentaires. Calcite peut aussi [générer du Java via `Enumerable`](https://calcite.apache.org/docs/adapter.html).
Une exécution locale de ce code sur le coordinateur risquerait de rapatrier les données.

À terme, SQL et les expressions déclaratives de Dataset pourraient partager les mêmes
règles d’optimisation. Une lambda Java opaque doit conserver sa place dans le plan.
Garder les dépendances Calcite, DuckDB et Arrow hors de `legio-core`.

## Jalons

Les numéros des jalons techniques ci-dessous sont distincts des numéros des
[fonctionnalités de la 1.2](../ROADMAP.md#12--calcul-et-api-java). Seul le premier
jalon de cette séquence est retenu pour la 1.2. Les points 7 et 8 sur les
[API Java](#streams-java-et-executorservice) avancent indépendamment.
Chaque jalon se termine par un test de panne ou une mesure reproductible et une
démo dans [legio-examples](../legio-examples/README.md).

### 1. Détacher une agrégation de bout en bout

- [x] **1 · Soumission.** Enregistrer
  l’identifiant et la définition avant le reçu. Tester la perte du reçu, le rejeu
  de la demande et le conflit si la définition change.
- [x] **2 · Réduction.** Déployer le
  réducteur avec le calcul et l’exécuter dans le cluster. Comparer les
  [paiements](#ce-qui-fonctionne-déjà) au total séquentiel avec des partitions
  vides et une partition réattribuée.
- [x] **5 · Publication.** Publier un
  rapport consultable par identifiant depuis un autre membre Java. Contrôler
  les droits et tester une durée de conservation couvrant la nuit.
- [x] **6 · Démo VaR.** Exécuter
  [le scénario des deux JVM clientes](../legio-examples/README.md#var-détachée)
  avec les mêmes positions et les mêmes scénarios que la démo directe.

**Critère de sortie.** Avec trois membres de données, fermer la JVM cliente après
le reçu et avant la réduction, puis relire le résultat depuis une nouvelle JVM.
Vérifier la VaR et l’Expected Shortfall au centime contre la référence séquentielle,
avec une contribution par portefeuille et aucune intervention d’exploitation.

**Essai du point 4.** Perdre le coordinateur entre la dernière contribution et la
publication, vérifier la reprise et rejeter une réponse tardive de l’ancien coordinateur :
voir [SimulatedCoordinatorLossTest](../legio-core/src/test/java/io/fginc/legio/sim/SimulatedCoordinatorLossTest.java).

**Essai reporté.** Pour le point 3, modifier les sources en cours de calcul et
vérifier que les versions initiales restent utilisées.

### 2. Donner le même accès aux clients Java, HTTP et CLI

Le [contrat F15](../legio-api/README.md#calcul-détaché) est intégré pour les tâches déployées.

- [x] Soumettre un traitement déployé depuis un client HTTP, puis suivre son état et
  récupérer le résultat via un autre serveur. Contrôler les droits à chaque lecture.
- [x] Distinguer annulation, retrait du résultat et expiration. Une nouvelle soumission
  identique retrouve le reçu tant que l’identifiant est réservé.
- [ ] Étendre le contrat aux actions Dataset. Proposer une sortie nommée pour les gros
  résultats et une limite explicite pour les petits résultats renvoyés directement.

**Critère de sortie.** Un script soumet, quitte puis lit le rapport depuis un autre
processus sans rejoindre le cluster. Une nouvelle soumission identique ne crée pas
un second job. Un utilisateur non autorisé ne peut ni lire ni annuler le job.

### 3. Définir la reprise après un arrêt complet

**Dépend du contrat de conservation des jalons 1 et 2.** Proposer un mode persistant
optionnel. Recenser ce qui doit survivre sur disque et ce qui peut être recalculé.

- [ ] Conserver le plan, les versions du code et des sources, les étapes validées,
  les références de résultats et les informations nécessaires à la déduplication.
- [ ] Définir quand le reçu peut être rendu et quand les anciennes versions d’une
  application peuvent être supprimées.
- [ ] Rendre explicite l’impossibilité de reprendre si une dépendance indispensable
  manque. Ne jamais substituer silencieusement les données du jour à celles de la veille.

**Critère de sortie.** Arrêter toutes les JVM à trois moments distincts, après
acceptation, pendant une étape et après publication. Après redémarrage, vérifier
l’identité du job, la cohérence du résultat et la cause d’échec si une source manque.

### 4. Composer et répartir les tâches métier

**Peut commencer après le jalon 2.** Un DAG de tâches exprime les dépendances
entre calculs hétérogènes. Pour un rapport de risque, deux branches indépendantes
calculent la VaR et les stress tests, puis une dernière tâche assemble leurs résultats.

- [ ] Généraliser les plans séquentiels aux branches parallèles, aux dépendances
  multiples et aux résultats intermédiaires référencés. Refuser les cycles.
- [ ] Comparer la répartition actuelle à un placement qui tient compte de la charge,
  de la mémoire, des capacités CPU et, si nécessaire, GPU. Distribuer aussi la coordination.
- [ ] Évaluer le vol de travail pour les tâches mobiles. Préserver la localité des
  lectures de map et la cible des tâches explicitement adressées à un membre.

**Critère de sortie.** Faire tomber un membre après la validation d’une branche.
Vérifier que sa contribution reste acquise et que le rapport attend les deux branches.
Sur un lot hétérogène, comparer le débit, le temps au 95e centile, les octets transférés
et le pic mémoire à la répartition actuelle.

### 5. Optimiser les traitements structurés

**Chantier indépendant à prioriser par la mesure.** Commencer par les opérations
déclaratives que Legio sait analyser. Utiliser un jeu de données publié avec les tests,
les mêmes partitions et les mêmes entrées pour chaque comparaison.

| Piste | Première validation |
|---|---|
| Projection des colonnes et propagation des filtres | Sur JDBC et Parquet, lire moins de colonnes ou de lignes et conserver exactement les mêmes résultats, valeurs nulles comprises. |
| Schéma typé et optimisation logique | Rendre les choix visibles dans `explain()`. Préserver l’ordre des fonctions Java dont le moteur ignore les effets. |
| Traitement vectorisé via Arrow | Mesurer le coût de conversion, le temps CPU et la mémoire sur un portefeuille réaliste avant d’élargir l’API. |

**Essai SQL sur trois membres.** Comparer les [options SQL](#sql-avec-duckdb-20-quack-et-duckherder)
avant de décider si le module Calcite envisagé dans la [feuille de route générale](../ROADMAP.md#plus-tard)
se justifie.

- [ ] Comparer Dataset et DuckDB embarqué sur les mêmes fichiers Parquet. Vérifier la
  moyenne par pays et une jointure en prenant DuckDB sur une seule machine comme
  référence. Inclure des partitions déséquilibrées, des doublons et des valeurs nulles.
- [ ] Pour la [jointure avec Calcite](#exemple-de-choix-de-jointure), comparer deux
  prototypes sur les mêmes entrées. Le premier traduit tout le plan en Dataset Java.
  Le second délègue les fragments locaux à DuckDB. Vérifier les résultats et le plan
  quand la sélectivité du filtre change. Mesurer séparément la planification, les
  conversions Arrow éventuelles et l’exécution. Retenir la délégation à DuckDB
  uniquement si le gain de bout en bout justifie le coût en mémoire native.
- [ ] Tester séparément l’accès distant avec Quack et la répartition avec Duckherder.
  Relever les processus nécessaires, la durée, les octets échangés, le temps CPU et
  le pic mémoire par membre. Fixer le budget de threads et de mémoire de DuckDB.
- [ ] Couper le client puis le coordinateur après une contribution partielle. Vérifier
  depuis un autre membre que le résultat du job détaché reste identique à la référence.
  Documenter les limites de chaque option avant de retenir une architecture.

### Pistes à réexaminer selon les usages

- **Lots de tâches.** Soumettre des milliers de tâches indépendantes, avec des paquets adaptés
  à la vitesse des membres et une erreur par tâche. L’[idée inspirée de JPPF](LOTS-DE-TACHES.md)
  compare cette API à l’existant et liste les questions à trancher.
- **Cache.** Le stockage par niveaux reste hors périmètre. Une étude de cache Dataset
  sur plusieurs supports demanderait d’abord une décision explicite sur ce périmètre.
- **Autres modèles de calcul.** Évaluer le *fork/join* distribué pour les calculs
  récursifs et les acteurs pour des traitements avec état par entité. Réserver les
  barrières de synchronisation (*Bulk Synchronous Parallel*), la réservation simultanée
  de plusieurs exécutants (*gang scheduling*) et le serveur de paramètres à des cas
  d’usage démontrés. Aucun de ces modèles ne conditionne le calcul détaché.

## Décisions ouvertes

Avant d’implémenter le premier jalon, trancher ces questions dans une revue de conception.

1. **Acceptation.** *Tranché pour la définition :* deux copies confirmées depuis un membre de
   données, toutes les copies possibles depuis un membre *lite*, sinon refus ou issue inconnue
   à rejouer. L’application garde ses entrées stables.
2. **Publication.** *Tranché :* pendant une coupure réseau, le côté qui voit plus de la moitié des
   membres de données poursuit. L’autre [suspend ses calculs détachés](guides/calcul.md#pendant-une-coupure-réseau).
3. **Rétention.** Combien de temps conserver l’identifiant et le résultat ? Quels plafonds imposer par application ?
4. **API.** *Tranché :* étendre `jobs()`, qui porte déjà l’identifiant, les étapes et la
   reprise. Les signatures des appels directs sont inchangées.

Le premier livrable de conception devrait être un test d’acceptation exécutable qui
décrit le parcours du client du soir au client du matin. Il servira de référence
pour chaque évolution du moteur.
