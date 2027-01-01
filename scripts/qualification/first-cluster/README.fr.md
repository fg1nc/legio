<!-- À garder synchronisé avec README.md. -->

# Premier cluster Legio en trois JVM

[English](README.md)

Ce parcours exécute la [qualification du premier déploiement](../../../docs/reference/member-capabilities.fr.md#tester-le-placement-des-calculs).
Il nécessite un JDK 25, le wrapper du dépôt, un accès à Maven Central et des
ports disponibles sur la boucle locale. Depuis la racine du dépôt, lancer

```sh
./gradlew --max-workers=3 --console=plain -I scripts/qualification/first-cluster/publish.gradle firstCluster
```

[Le script de publication](publish.gradle) construit les artefacts de cette
révision et les publie dans un dépôt Maven temporaire. [Le consommateur](build.gradle)
est un projet Gradle indépendant. Il réutilise la distribution Gradle du wrapper
et démarre avec un cache de dépendances vide, sans cache partagé en lecture.
Il résout le groupe `io.fginc.legio` exclusivement depuis ce dépôt temporaire et les
autres bibliothèques depuis Maven Central. Les caches habituels restent en place.

## Déroulement

1. [A et B](Storage.java) déclarent seulement `io.fginc.legio:legio`. Le module
   `legio-api` arrive par transitivité. A écrit `prix[pomme] = 3`. B rejoint A,
   attend deux copies complètes (`SAFE`) puis lit la valeur avec `Consistency.ALL`.
   A écrit aussi un bloc avant l’arrivée de B. B vérifie sa reconstruction dans
   son propre stockage, sans le JAR Files sur aucune des deux JVM.
2. [C](Worker.java) rejoint le cluster sans stocker de partitions. Il déclare
   `legio-dataset`, `legio-files` et `legio-sql`, qui apporte le lecteur Parquet.
   Il active Dataset et Files, modifie une clé sur un primaire sans moteur de calcul
   et vérifie le résultat par une requête filtrée. Il compte une entrée dans `prix` puis écrit trois
   ventes dans `legio:/data/ventes.parquet`. La requête SQL filtre Lyon sur
   deux groupes de lignes. Elle doit rendre deux ventes pour un total de 10.
   Le suivi du job doit attribuer les tâches uniquement à C.
3. B observe C comme unique exécuteur Dataset, le fait quitter et attend la
   disparition de son annonce. B écrit alors `prix[poire] = 4`, que A relit.
   Enfin A s’arrête. B doit relire le bloc et les deux valeurs, puis signaler `AT_RISK`.
   Les données sont en mémoire et disparaissent à la fermeture de B.

## Preuves

Chaque lancement affiche son répertoire `build/qualification/first-cluster-…`.
Le processus se termine en erreur si une vérification échoue. Le répertoire
contient notamment les fichiers suivants.

- `runtimeClasspath.txt` liste les deux artefacts de stockage. Le script vérifie
  aussi le contenu des JAR, les modules JPMS d’A et B et l’absence de fournisseur
  NIO `legio:` sur ces deux membres.
- `workerRuntimeClasspath.txt` liste les dépendances résolues pour C.
  Aucune des trois JVM ne requiert `legio-stream`.
- `A.classes.log`, `B.classes.log` et `C.classes.log` enregistrent les chargements
  de classes de chaque JVM. Le script refuse les moteurs de calcul, de
  coordination, de fichiers, de streaming ou de SQL sur A et B, y compris les
  anciens paquets internes. Il exige sur C les classes de calcul, Dataset,
  Files, SQL et Parquet et y refuse le moteur de streaming.

Le dépôt et les caches temporaires restent dans ce même répertoire pour
inspection. On peut le supprimer après vérification.

## Placement à cinq JVM

Ajoutez `-Pmixed` pour tester les mêmes opérations avec trois exécuteurs légers
qui résolvent des dépendances différentes.

```sh
./gradlew --max-workers=3 --console=plain -I scripts/qualification/first-cluster/publish.gradle -Pmixed firstCluster
```

| JVM | Modules et rôle |
|---|---|
| A et B | Stockage, avec le cœur et l’API |
| C | Dataset, SQL, Parquet et Fichiers |
| D | Dataset et Fichiers |
| E | Dataset, SQL et Parquet |

[Les membres D et E](Peer.java) rejoignent le cluster avant C. B vérifie que
leurs annonces séparées ne fournissent aucun exécuteur capable de lire le fichier
Parquet sur `legio:`. C rejoint ensuite le cluster. Une lecture Dataset
vérifie que C traite les deux groupes de lignes. La requête SQL vérifie ensuite
le résultat agrégé et les exécutants de toutes les étapes. Seul C peut lire le
fichier. Les étapes SQL sans lecture peuvent aussi utiliser E.

Après le départ de C, B vérifie à nouveau l’absence d’un lecteur compatible.
D et E vérifient chacun qu’un comptage exigeant ces deux capacités est refusé.
Ils exécutent ensuite un comptage ordinaire avant de s’arrêter à leur tour. Le
consommateur garde les listes de dépendances et les traces de chargement des
cinq JVM dans le répertoire de l’essai.

## Soumission SQL à six JVM

```sh
./gradlew --max-workers=3 --console=plain -I scripts/qualification/first-cluster/publish.gradle -Premote firstCluster
```

Cette variante reprend l’essai à cinq JVM. [F](Planner.java) rejoint le cluster
comme membre léger avec le client Dataset, SQL et Fichiers. Le consommateur
vérifie dans `plannerRuntimeClasspath.txt` la présence du client et l’absence
des moteurs Dataset, Compute, Coordination et Streaming.

F prépare la requête sur les ventes du fichier écrit par C. Il doit recevoir un
total de 10 pour Lyon et retrouver le suivi du job. F ne participe à aucune
étape. Seul C peut lire le fichier. E peut exécuter des étapes SQL sans lecture.
D peut coordonner le plan opaque même sans SQL. Le contrôle observe aussi que
F n’annonce aucun service Dataset.
