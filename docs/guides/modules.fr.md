[Guide de Legio](../README.fr.md) / Modules · [English](modules.md)

<!-- À garder synchronisé avec modules.md. -->

# Choisir ses modules

| Vous utilisez… | Ce que vous avez à faire |
| --- | --- |
| [`legio-server`](../../legio-server/README.fr.md) ou [`legio-console`](../../legio-console/README.fr.md) | Rien. Les modules courants sont inclus et activés. Voir [ce que contient chaque binaire](#serveur-et-console) |
| Un client HTTP ([Nuntius](../../legio-nuntius/README.fr.md), [`legio`](../../legio-cli/README.fr.md), Python) | Rien. Les modules se trouvent sur le serveur |
| Un membre Legio dans votre application Java | Ajouter le cœur, puis [un module par fonction utilisée](#application-java) |

Vous n’avez jamais à recompiler Legio pour ajouter une fonction.
Pour brancher votre propre connexion ou votre audit sur `legio-server`, écrivez une [extension](../../legio-server/README.fr.md#extensions).

## Serveur et console

| Fonction | `legio-server` | `legio-console` |
| --- | --- | --- |
| Maps, requêtes, collections, structures CP, sauvegardes | Oui | Oui |
| Maps persistantes et blocs sur disque | Oui, selon la configuration | Oui, selon la configuration |
| Tâches, jobs, Dataset et fichiers `legio:` | Oui, activés | Oui, activés |
| Chiffrement, cache local, certificats PEM, membres administrés | Oui, selon la configuration | Oui, selon la configuration |
| Lecture Parquet et JDBC | Oui, [pilote JDBC à fournir](../../legio-console/README.fr.md#tables-dune-base-de-données) | Oui, pilote JDBC à fournir |
| SQL | Exécute les requêtes | Prépare et exécute les requêtes |
| Streaming | Oui, activé | Non |
| Stockage hors tas | Oui, selon la configuration | Non |
| Workflows en Java ou en [YAML](workflow-files.fr.md), avec CSV et Parquet | Oui, avec `LEGIO_CP_VOTERS` | Non |
| CSV hors workflow, Kafka, JCache | Non | Non |
| Envoi OpenTelemetry (OTLP) | Dans l’image Docker, inactif tant qu’aucune destination n’est donnée. Absent de l’archive : copiez ses JAR dans son dossier `drivers` | Non |

**Écrire du SQL.** Lancez vos `legio-server`, puis `legio-console --ui`, et ouvrez
[**Calculs → SQL Studio**](../../legio-console/README.fr.md#sql-studio). Aucun paramètre n’est nécessaire sur le serveur.
Pour essayer sur un seul poste, `legio-console --ui --data` suffit.

Le serveur inclut Calcite. Activez [JDBC](../../legio-server/README.fr.md#jdbc) pour préparer et exécuter des requêtes sur le membre.

## Application Java

Partez du cœur. Il suffit pour les maps partitionnées, leur réplication et les opérations atomiques sur une clé.
Configurez le [dépôt Maven et la version de Legio](../REFERENCE.fr.md#dépendance-gradle-et-publication) dans votre projet Gradle : le dépôt public `https://maven.getlegio.dev`, sans jeton, ou GitHub Packages.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    runtimeOnly("io.fginc.legio:legio-collections:$legioVersion")   // files, topics, compteurs, ensembles
}
```

Trois règles évitent la plupart des erreurs.

1. **Une seule version** pour le cœur et tous les modules, sur tous les membres.
2. **Le bon membre.** Certains modules sont nécessaires partout, d’autres seulement là où la fonction s’exécute.
3. **L’activation.** Le calcul, Dataset, le streaming et les fichiers demandent aussi un appel à `service(...)`.
   Sans lui, le JAR est présent mais le moteur reste arrêté.

### Données

| Pour utiliser… | Ajoutez | Sur quels membres |
| --- | --- | --- |
| Maps partitionnées, `nextId()` | Rien de plus | |
| Identifiants numériques 64 bits | [`legio-ids`](../../legio-ids/README.fr.md) | Application embarquée ou client Nuntius. Le cluster doit fournir les références CP |
| Maps persistantes ou blocs de fichiers sur disque | [`legio-persistence`](../../legio-persistence/README.fr.md) | Membres de données concernés |
| Files, topics, journaux circulaires, compteurs, ensembles, multimaps, listes, maps répliquées | [`legio-collections`](../../legio-collections/README.fr.md) | Tous |
| Requêtes Java, agrégations et index sur les maps | [`legio-query`](../../legio-query/README.fr.md) | Appelants et membres de données |
| Verrous, sémaphores, compteurs, références, comptes à rebours et transactions CP | [`legio-cp`](../../legio-cp/README.fr.md) | Appelants et votants, actuels ou futurs |
| Sauvegarde et restauration des maps persistantes | [`legio-backup`](../../legio-backup/README.fr.md) | Celui qui lance l’opération |
| Fichiers `legio:` | [`legio-files`](../../legio-files/README.fr.md) et `service(LegioFiles.SERVICE)` | Ceux qui ouvrent des fichiers |
| Maps hors du tas Java | [`legio-offheap`](../../legio-offheap/README.fr.md) | Membres de données |
| Caches JSR-107 | [`legio-jcache`](../../legio-jcache/README.fr.md) | Ceux qui utilisent l’API `javax.cache` |

### Calcul

| Pour utiliser… | Ajoutez | Sur quels membres |
| --- | --- | --- |
| Tâches et jobs nommés | [`legio-compute`](../../legio-compute/README.fr.md) et `service(ClusterExecutor.SERVICE)` | Exécuteurs. Pour les jobs nommés, tous les membres de données |
| Lots indexés, liés à la session ou détachés | [`legio-batch`](../../legio-batch/README.fr.md) et `service(ClusterExecutor.SERVICE)` | Appelant et exécuteurs |
| Lots repris par un autre membre | [`legio-batch`](../../legio-batch/README.fr.md#reprendre-un-lot-sur-un-autre-coordinateur), `service(Batch.COORDINATION)` et `cpVoters(…)` | Tous les coordinateurs possibles |
| Lots dont le code et les entrées sont figés sur disque | [`legio-batch`](../../legio-batch/README.fr.md#figer-le-code-et-les-entrées), `legio-persistence`, `service(Batch.COORDINATION)` et `cpVoters(…)` | Tous les membres de données et tous les votants |
| Étapes Batch, Dataset et d’export enchaînées dans un workflow durable | [`legio-workflow`](../../legio-workflow/README.fr.md) | Tous ceux qui calculent |
| Workflows décrits dans un [fichier YAML](workflow-files.fr.md) | [`legio-workflow-yaml`](../../legio-workflow-yaml/README.fr.md) | Celui qui soumet et tous ceux qui calculent |
| Dataset | [`legio-dataset`](../../legio-dataset/README.fr.md) et `service(Datasets.SERVICE)` | Exécuteurs |
| Streaming | [`legio-stream`](../../legio-stream/README.fr.md) et `service(Streams.SERVICE)` | Participants aux flux |
| Dataset ou streaming, sans rien exécuter sur place | [`legio-dataset-client`](../../legio-dataset-client/README.fr.md) ou [`legio-stream-client`](../../legio-stream-client/README.fr.md) | Celui qui soumet |
| SQL | [`legio-sql`](../../legio-sql/README.fr.md), avec le moteur ou le client Dataset | Celui qui prépare la requête et les exécuteurs |
| Fichiers CSV, Parquet ou bases JDBC | [`legio-dataset-csv`](../../legio-dataset-csv/README.fr.md), [`-parquet`](../../legio-dataset-parquet/README.fr.md) ou [`-jdbc`](../../legio-dataset-jdbc/README.fr.md) | Celui qui prépare la lecture et les exécuteurs concernés |
| Kafka | [`legio-stream-kafka`](../../legio-stream-kafka/README.fr.md) | Celui qui soumet et les participants |

### Sécurité, performances et suivi

| Pour utiliser… | Ajoutez | Sur quels membres |
| --- | --- | --- |
| Chiffrement des maps et des fichiers | [`legio-crypto`](../../legio-crypto/README.fr.md) | Ceux qui possèdent les clés |
| Certificats PEM (le transport TLS lit directement les magasins PKCS12) | [`legio-pem`](../../legio-pem/README.fr.md) | Ceux qui lisent ces fichiers |
| Membres administrés | [`legio-trust`](../../legio-trust/README.fr.md) | Ceux qui ont un profil administré |
| Cache local de lecture | [`legio-nearcache`](../../legio-nearcache/README.fr.md) | Ceux qui activent le cache |
| Vues locales d'un prédicat | [`legio-query-cache`](../../legio-query-cache/README.fr.md) | Aucun : l'application, membre ou client, qui les ouvre |
| Mesures JVM et Prometheus | [`legio-metrics`](../../legio-metrics/README.fr.md) | Ceux à mesurer |
| Traces OpenTelemetry | [`legio-otel`](../../legio-otel/README.fr.md) | Ceux à tracer |
| Bannière et tableau du cluster | [`legio-reports`](../../legio-reports/README.fr.md) | Ceux qui les affichent |

Le [starter Spring Boot](../../legio-spring-boot-starter/README.fr.md) apporte le cœur et `legio-nearcache`. Ajoutez-lui les
autres modules de la même façon.

### Ce que chaque module apporte déjà

Gradle et Maven récupèrent ces dépendances sans que vous les déclariez.

| Module ajouté | Principaux modules obtenus en plus du cœur |
| --- | --- |
| `legio-compute` | `legio-query` |
| `legio-batch` | `legio-compute`, `legio-query`, `legio-operations-api`, `legio-coordination`, `legio-raft` |
| `legio-workflow` | `legio-batch` et ses modules, `legio-dataset-client` |
| `legio-workflow-yaml` | `legio-workflow` et ses modules, `legio-dataset-csv`, `legio-dataset-parquet`, `legio-dataset-jdbc`, SnakeYAML Engine |
| `legio-cp` | `legio-raft` |
| `legio-dataset` | `legio-dataset-client`, `legio-compute`, `legio-query`, `legio-coordination`, `legio-raft` |
| `legio-stream` | `legio-stream-client`, `legio-compute`, `legio-query`, `legio-coordination`, `legio-raft` |
| `legio-sql` | `legio-dataset-client`, `legio-dataset-parquet`, `legio-dataset-jdbc` et Apache Calcite |

`legio-sql` et les connecteurs n’apportent pas le moteur. Sur un exécuteur, ajoutez `legio-dataset` ou `legio-stream`.

## Exemple : du SQL dans une application

Cette application stocke des ventes, prépare la requête et l’exécute, sans `legio-server`.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    implementation("io.fginc.legio:legio-dataset:$legioVersion")
    implementation("io.fginc.legio:legio-sql:$legioVersion")
}
```

```java
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.LegioSql;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.util.List;

public class Ventes {
    public static void main(String[] args) {
        var config = LegioConfig.builder().service(Datasets.SERVICE).build();
        try (var node = LegioNode.start(config)) {
            var colonnes = List.of("ville", "montant");
            var ventes = node.<String, Row>memberMap("ventes");
            ventes.put("v1", Row.of(colonnes, "Lyon", 120L));
            ventes.put("v2", Row.of(colonnes, "Paris", 80L));
            ventes.put("v3", Row.of(colonnes, "Lyon", 30L));

            var schema = SqlSchema.of(
                    new SqlColumn("ville", SqlType.VARCHAR),
                    new SqlColumn("montant", SqlType.BIGINT));
            var sql = LegioSql.on(Datasets.on(node)).withMap("ventes", schema, "ventes");
            System.out.println(sql.query("""
                    SELECT ville, SUM(montant) AS total
                    FROM ventes
                    WHERE ville = 'Lyon'
                    GROUP BY ville
                    """).rows().collect());   // [{ville=Lyon, total=150}]
        }
    }
}
```

- **Exécuter sur des `legio-server`.** Remplacez `legio-dataset` par `legio-dataset-client`, retirez
  `service(Datasets.SERVICE)` et utilisez `LegioSql.on(DatasetClient.connect(node))`. L’application rejoint le cluster,
  par exemple comme [membre léger](../reference/cluster.fr.md#membre--lite-).
- **Lire du Parquet dans `legio:/`.** Ajoutez `legio-files` et `service(LegioFiles.SERVICE)` sur le membre qui prépare la
  requête et sur les exécuteurs.

## Si un module manque

| Message | Correction |
| --- | --- |
| `Distributed structures require legio-collections on all members` | Ajouter `legio-collections` à tous les membres |
| `Expected one provider of Capability[name=compute, version=1], found 0` | Le service est activé sans son JAR. Ajouter `legio-compute` |
| `Service compute is disabled on this member` | Ajouter `legio-compute` si besoin, puis `service(ClusterExecutor.SERVICE)` |
| `Service dataset is disabled on this member` | Le JAR est présent mais le service est inactif. Appeler `service(Datasets.SERVICE)` |
| `Files unavailable on this member` | Ajouter `legio-files` si besoin, puis `service(LegioFiles.SERVICE)` |
| `CP membership requires legio-raft on this member` | Ajouter `legio-cp` pour les structures CP, ou `legio-raft` pour un simple votant |
| `Map indexes require legio-query on all data members` | Ajouter `legio-query` aux membres de données |
| `class … is not allowed` | Le module est bien là. Autoriser vos classes sur chaque membre, par exemple `javaSerializationAllow("com.acme.**")`. Voir [Sécurité](../reference/security.fr.md#sécurité) |

Les modules de chiffrement, de cache local, de certificats PEM, de membres administrés et de stockage hors tas bloquent
le démarrage s’ils sont configurés mais absents. Legio ne continue pas silencieusement sans eux.

[Référence des modules](../REFERENCE.fr.md#modules) · [Rôles des membres](../reference/member-capabilities.fr.md#façades-et-contrats) · [Modules Java (JPMS)](../REFERENCE.fr.md#modules-java)
