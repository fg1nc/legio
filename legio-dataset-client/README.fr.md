<!-- À garder synchronisé avec README.md. -->

# Soumettre un Dataset depuis un membre sans moteur

[English](README.md)

Ajoutez `io.fginc.legio:legio-dataset-client` à la version du cluster. En JPMS, déclarez
`requires io.fginc.legio.dataset.client;`. Ce client apporte le cœur et son API.
Il s’utilise depuis un membre du cluster, y compris un membre léger.

Sur au moins un autre membre, installez [`legio-dataset`](../legio-dataset/README.fr.md)
et activez `service(Datasets.SERVICE)`. Attendez son annonce avec
`node.serviceDirectory().targets(Datasets.SERVICE)`. Le client peut être créé
avant cette annonce. Il recherche une cible à chaque appel.

```java
import io.fginc.legio.dataset.client.DatasetClient;

var datasets = DatasetClient.connect(node);
long entries = datasets.fromMap("prix").count();
var job = datasets.range(0, 100, 4).countTracked();
long count = job.result().join();  // 100
var progress = datasets.job(job.id()).orElseThrow();
```

Le premier comptage lit une map sans conserver de plan. La forme
`new DatasetClient(node.serviceDirectory()).count("prix")` renvoie toujours une
future. Le second comptage crée un job dont on peut consulter les étapes et
les [diagnostics](../legio-dataset/README.fr.md). Le membre qui reçoit la soumission
est enregistré comme soumissionnaire du moteur. L’appelant conserve le handle.
L’appel `Datasets.on(node)` reste réservé au moteur local.

## Répartition du travail

- L’application construit le plan, énumère les sources, prépare les destinations
  et termine les écritures. Les fonctions de visite du résultat restent locales.
  Le plan capture la configuration de la destination avant `prepare`.
- Le coordinateur distant vérifie les [contrats de chaque étape](../docs/reference/member-capabilities.fr.md#capacités-fournies-par-les-connecteurs)
  et attribue le travail. Installez les connecteurs et classes applicatives
  nécessaires sur les exécuteurs concernés.
- Pour SQL, utilisez `LegioSql.on(datasets)` avec `legio-sql`. Pour Parquet sur
  `legio:`, activez aussi `legio-files` sur le demandeur qui consulte les
  métadonnées et sur les lecteurs. Voir [l’essai à six JVM](../scripts/qualification/first-cluster/README.fr.md#soumission-sql-à-six-jvm).

## Délais et reprise

Le plan et la réponse doivent chacun tenir dans un message du service. Même
pour une visite locale avec arrêt anticipé, le résultat transite en une réponse.
Préférez une agrégation ou une écriture distribuée pour un grand volume.
Le délai `callTimeout` s’applique à chaque appel, y compris l’attente du résultat.
La perte de la réponse peut laisser des effets déjà produits. Le client ne
resoumet pas automatiquement une action ordinaire. Annuler la future locale ne
garantit pas l’arrêt du travail à distance.

Avec des [votants fixes](../legio-dataset/README.fr.md#reprendre-un-job-après-la-perte-de-c),
`countRecoverable("inventaire")` et `collectRecoverable("inventaire")` attendent
l’acceptation par la majorité avant de rendre un handle. L’observation du résultat
est un deuxième appel. Après une coupure, réutilisez la même clé et le même plan
pour retrouver la décision. Une clé déjà liée à un autre plan est refusée.

## Vérifier votre propre destination

Une destination qui rend `true` dans `DataSink.repeatable()` accepte `dataset.write(identifiant, sink)`, donc d’être
[relancée après un arrêt](../docs/reference/datasets.fr.md#relancer-un-export-après-un-arrêt). Les fixtures de test de ce module
vérifient ce contrat sans cluster :

```kotlin
dependencies {
    testImplementation(testFixtures("io.fginc.legio:legio-dataset-client:$legioVersion"))
}
```

Étendez `io.fginc.legio.dataset.testing.DataSinkContract`. Il arrête l’export après chacun de ses effets, puis une seconde fois
pendant la reprise, perd chaque réponse, envoie des tentatives en retard, change le nombre de partitions et lance deux
exécutions à la fois. `InterruptedFiles` coupe les opérations d’une destination qui écrit des fichiers.
Pour une autre technologie, appelez `Interruptions` autour de ses opérations, comme `JdbcSinkContractTest` le fait
avec une connexion JDBC.
