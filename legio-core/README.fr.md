<!-- À garder synchronisé avec README.md. -->

# legio-core

[English](README.md)

Le cœur démarre un membre et réplique les maps entre JVM. Avec la configuration
par défaut, la dépendance `io.fginc.legio:legio` suffit. Pour utiliser Dataset, Streaming
ou les fichiers partagés, [choisissez les modules du membre](../docs/reference/member-capabilities.fr.md#façades-et-contrats)
et activez les services correspondants.

- **Artefact** : `io.fginc.legio:legio` (le dossier s'appelle `legio-core`, le jar `legio`).
- Le cœur dépend uniquement de [`legio-api`](../legio-api/README.fr.md) et du JDK.
  Il journalise par `System.Logger`.
- **Module JPMS** `io.fginc.legio`. Le cœur exporte `io.fginc.legio` (API), `io.fginc.legio.spi` (extensions)
  et `io.fginc.legio.engine` (contrats des moteurs). `io.fginc.legio.internal.*` peut changer à chaque version.
- **Java 25 ou plus récent** (code compilé pour 25).

## Utilisation

```kotlin
// build.gradle.kts : dépôt GitHub Packages et version, voir « Dépendance Gradle et publication » de docs/REFERENCE.fr.md
dependencies { implementation("io.fginc.legio:legio:$legioVersion") }
```

```java
try (LegioNode legio = LegioNode.start()) {                 // rejoint ou crée le cluster
    Map<String, String> prix = legio.memberMap("prix");   // java.util.Map, partagée par tous les nœuds
    prix.put("pomme", "3");
}
```

Chaque nœud qui démarre avec le même nom de cluster le rejoint (multicast sur le réseau local, ou
`LEGIO_SEEDS`). Le point d’entrée est `LegioNode`.

| Méthode | Donne | Voir |
|---|---|---|
| `map(nom)`, `map(nom, clés, valeurs)` | Map de chaînes ou map typée avec codecs, commune avec Nuntius | [Contrat Java 17](../legio-api/README.fr.md) |
| `memberMap(name)` | `io.fginc.legio.LegioMap`, un `ConcurrentMap` partitionné et répliqué | [Fonctionnalités](../docs/REFERENCE.fr.md#fonctionnalités) |
| `nextId` | identifiant produit localement par le cœur | [Structures distribuées](../docs/REFERENCE.fr.md#structures-distribuées) |
| `replicatedMap` (portable), `memberReplicatedMap` (native), `queue`, `topic`, `counter`, `crdtSet` | structures distribuées avec `legio-collections` | [Structures distribuées](../docs/REFERENCE.fr.md#structures-distribuées) |
| `memberMap()` avec prédicat distribué, `project`, `aggregate`, index | [`legio-query`](../legio-query/README.fr.md) sur appelants et membres de données | [Requêtes](../docs/reference/maps.fr.md#requêtes) |
| `compute()`, `applications()`, `executor()`, `jobs()` | requêtes et applications avec `legio-compute`, tâches et jobs avec le service actif | [Calcul distribué](../docs/reference/compute.fr.md#calcul-distribué) |
| `keyActivity(nom, clé)` | Placement et compteurs temporaires des copies, sans lecture de la valeur | [Flux](../docs/guides/observatory-flux.fr.md) |
| `info()`, `clusterInfo()` | état du cluster | [État du cluster](../docs/reference/cluster.fr.md#état-du-cluster) |

Les extensions se branchent par `LegioConfig.Builder` : `Serializer` et `TypeSerializer`, `Transport`,
`Discovery`, `PartitionStore`, `BlockStore`, `KeyProvider` (chiffrement), `MapTracer`, `Clock`
(interfaces de `io.fginc.legio.spi`). Les modules [`legio-metrics`](../legio-metrics/README.fr.md) et
[`legio-otel`](../legio-otel/README.fr.md) en sont des exemples.

Pour un membre embarqué, ajoutez les modules de même version correspondant
aux options activées. Les façades se compilent avec leur module ou leur client. Le serveur inclut les quatre moteurs. La console embarque
le calcul, Dataset et Fichiers.

| Option du membre | Module requis |
|---|---|
| `cpMemberCount` positif ou `cpVoters` | [`legio-raft`](../legio-raft/README.fr.md) sur tous les membres configurés, fourni aussi par `legio-cp` et `legio-coordination` |
| Sessions, verrous, sémaphores, compteurs et maps CP | [`legio-cp`](../legio-cp/README.fr.md) sur les votants, leurs remplaçants possibles et les membres appelants |
| `backupMaps` et `restoreMaps` | [`legio-backup`](../legio-backup/README.fr.md) sur le membre qui lance l’opération |
| Maps répliquées intégralement, compteurs, ensembles, files et topics | [`legio-collections`](../legio-collections/README.fr.md) sur tous les membres |
| `service(ClusterExecutor.SERVICE)` | [`legio-compute`](../legio-compute/README.fr.md) |
| `service(Datasets.SERVICE)` | [`legio-dataset`](../legio-dataset/README.fr.md), qui apporte et active aussi le calcul |
| `service(Streams.SERVICE)` | [`legio-stream`](../legio-stream/README.fr.md) |
| `service(LegioFiles.SERVICE)` | [`legio-files`](../legio-files/README.fr.md), qui fournit aussi le système de fichiers NIO `legio:` |
| Bannière, tableau de `ClusterInfo` et inspection textuelle du sérialiseur par défaut | [`legio-reports`](../legio-reports/README.fr.md) sur le membre qui affiche ou inspecte |
| [Mesures JVM](../docs/guides/observatory-jvm.fr.md) de `jvmInfo` | [`legio-metrics`](../legio-metrics/README.fr.md) sur le membre interrogé |
| `KeyProvider` ou `LEGIO_KEY_CURRENT` | [`legio-crypto`](../legio-crypto/README.fr.md) |
| `NearCacheConfig` | [`legio-nearcache`](../legio-nearcache/README.fr.md) |
| `TlsConfig.builder().pem(...)` ou `LEGIO_TLS_CERTIFICATE` | [`legio-pem`](../legio-pem/README.fr.md) |
| `trustedNode` ou `LEGIO_TRUST_DIR` | [`legio-trust`](../legio-trust/README.fr.md) |

Un membre qui se contente de répliquer les valeurs chiffrées peut fonctionner sans clés
et sans `legio-crypto`. Le mTLS avec magasins PKCS12 directement configurés fonctionne
sans `legio-pem` ni `legio-trust`.

Sur le chemin des modules : `requires io.fginc.legio;` (voir [Modules Java](../docs/REFERENCE.fr.md#modules-java)).

## Services entre membres

Un fournisseur [`MemberService`](src/main/java/io/fginc/legio/spi/MemberService.java) s’active
sur un membre par `LegioConfig.Builder.service(capability)`. Les autres membres peuvent
le découvrir et lui envoyer des octets avec `LegioNode.serviceDirectory()`, sans charger
son implémentation. Voir [l’essai à deux JVM](../legio-service-test/README.fr.md).
Cette SPI expérimentale s’adresse aux extensions de confiance du cluster. Aucun service
de ce type n’est activé par défaut.

Un [`Connector`](src/main/java/io/fginc/legio/spi/Connector.java) décrit une capacité
complémentaire d’un service actif. Pour interroger l’annuaire depuis un membre de
stockage sans charger les connecteurs, utilisez les noms et versions des contrats.

```java
var readers = node.serviceDirectory().targets(
        new ServiceDirectory.Capability("dataset", 1),
        Set.of(new ServiceDirectory.Capability("dataset.parquet", 1),
               new ServiceDirectory.Capability("files", 1)));
```

Chaque cible réunit les exigences sur le même processus. Le redémarrage du membre
invalide sa cible et l’exécuteur vérifie les exigences avant de lancer sa tâche.
Un connecteur ne reçoit pas d’appels directs. Voir les [contrats fournis](../docs/reference/member-capabilities.fr.md#capacités-fournies-par-les-connecteurs).

## Configuration

`LegioNode.start()` lit les variables d'environnement `LEGIO_*` ; `LegioNode.start(LegioConfig.builder()…build())`
règle la même chose par code (le cœur ne lit aucune propriété système). Les plus utiles :

| Variable | Défaut | Effet |
|---|---|---|
| `LEGIO_CLUSTER_NAME` | `legio` | Seuls les nœuds de même nom forment un cluster |
| `LEGIO_PORT` | `5701` | Premier port essayé (+1 si pris) |
| `LEGIO_SEEDS` | aucune | `hôte[:port]` séparés par des virgules ; désactive le multicast |
| `LEGIO_BACKUP_COUNT` | `1` | Copies de secours de chaque entrée |
| `LEGIO_LITE_MEMBER` | `false` | `true` : membre qui ne stocke rien |
| `LEGIO_DATA_DIR` | `~/.legio/<cluster>/node-<n>` | Dossier de l'identité du nœud |
| `LEGIO_BIND_ADDRESS` | `127.0.0.1` sans secret ni TLS, sinon `0.0.0.0` | Adresse d'écoute du transport TCP ; sans secret ni TLS, hors boucle locale, le nœud refuse de démarrer sauf `LEGIO_INSECURE=true` |
| `LEGIO_MULTICAST_GROUP`, `LEGIO_MULTICAST_PORT` | `239.255.76.73`, `54327` | Groupe et port de la découverte multicast |

Le [tableau complet](../docs/reference/configuration.fr.md#configuration) couvre aussi la détection de pannes, les fichiers, le chiffrement, TLS,
le secret de cluster et les versions du protocole. Les réglages par map
(`MapConfig`, expiration, taille maximale) et par arborescence (`FileTreeConfig`) se font par code.

## Développer le module

```bash
./gradlew :legio-core:test                        # tests unitaires et de cluster sur vraies sockets
./gradlew :legio-core:simTest -Dlegio.sim.seeds=50   # 50 graines pour Seeds.check
./gradlew :legio-core:simTest -Dlegio.sim.firstSeed=20261223001 -Dlegio.sim.seeds=3   # graines 20261223001 à 003
./gradlew :legio-core:simTest -Dlegio.sim.seed=7     # rejoue la graine 7 avec Seeds.check
./gradlew :legio-core:moduleSmoke                 # le jar modulaire, utilisé depuis l'extérieur du module
```

`check` lance aussi ces trois tâches ; l'architecture (couches, aucun accès à `io.fginc.legio.internal`
depuis l'API) est vérifiée par `ArchitectureTest`. Voir [ARCHITECTURE.md](../docs/ARCHITECTURE.fr.md) (§2 couches,
§10 tests et simulation).

### Lire les résultats de simulation

En local, `check` exécute `simTest`. Avec `Seeds.check`, il parcourt les graines 1 à 5. Sur GitHub,
le build des PR et de main n'exécute pas `simTest` : les simulations tournent [à part](../docs/REFERENCE.fr.md#rejouer-une-simulation).
La campagne complète demande 1 à 1 000 et 1 000 graines nouvelles tirées de la date. Les boucles propres à un
test (`Seeds.seeds(n)`, `Seeds.seeds(n, plafond)`) suivent les mêmes réglages. Le nombre de tests JUnit n'est pas le
nombre de graines, car les essais d'un scénario s'exécutent dans la même méthode.

Ces quatre régressions ont chacune leur propre test dans le rapport de `simTest`. Elles restent
présentes même si la plage demandée est plus petite. Depuis la racine du dépôt, cette commande les rejoue seules.

```bash
./gradlew :legio-core:simTest --rerun \
  --tests '*MigrationSimulationTest.acknowledgedWritesSurviveChurnAtSeed110' \
  --tests '*PartitionEpochSimulationTest.aWriteRefusedByTheBackupSurvivesTheNextPrimaryRestart' \
  --tests '*FullStoreSimulationTest.theFullMemberReallyBecomesPrimaryAtSeed153' \
  --tests '*SimulatedForgedMessagesTest.aFollowerCatchesUpBeforeTermRejectionAtSeed66'
```

Le deuxième filtre cible la graine 628 et vérifie aussi les valeurs sur chaque membre.
La graine 110 rejoue les écritures pendant les arrivées et les départs, en complément des tests
ciblés de transfert de primaire. La graine 153 utilise le placement stable du membre saturé.

Un scénario garde aussi des graines qui ont échoué un jour : `Seeds.plus(496, 687).check(…)`. Elles passent après la plage
demandée, à chaque `build`, sauf avec `-Dlegio.sim.seed=S`, qui ne rejoue que S. Ajoutez la graine en corrigeant sa cause.

Certaines méthodes choisissent leurs graines directement. Voici les limites à considérer lors de la
qualification d'une version.

| Famille | Essais particuliers |
| --- | --- |
| `MigrationSimulationTest` | Arrivée avec de grandes partitions limitée à cinq graines (à partir de la première demandée). Transferts de 1 000 Mio et de 200 Mio sur la graine 1. |
| `ConflictResolverSimulationTest` | Convergence sur 200 graines par défaut, nombre configurable. Contre-exemples et comparaisons sur 10, 3 ou 5 graines fixes. |
| `PersistenceSimulationTest`, `WriteBehindSimulationTest` | Boucles fixes de 1 à 10. Également 82 à 84 pour le write-behind. |
| `MapBatchSimulationTest`, `MessageLimitSimulationTest`, `MapEventLossSimulationTest` | Boucles fixes de 1 à 3 ou de 1 à 5. |
| `AntiEntropySimulationTest`, `ExpirySweepSimulationTest`, `StorageCountersSimulationTest` | Séries de trois graines fixes. |

Les appels à graine fixe de `Seeds.runOne` et de `Simulation.builder` gardent leur graine,
même avec `-Dlegio.sim.seed=S`. Utilisez `--tests` pour isoler la méthode voulue.

### Contrat des stores

Les « test fixtures » du module (`testFixtures(project(":legio-core"))`)
contiennent `io.fginc.legio.testing.PartitionStoreContract` : étendez-le et créez votre store dans
`create(int)` pour vérifier un `PartitionStore` (lectures, marques de suppression, parcours,
comptes, échantillons, accès, 20 graines d'opérations aléatoires comparées à une `Map`). Le store
du tas, le journal des maps persistantes et `legio-offheap` le passent.

## Voir aussi

[README racine](../README.fr.md) · [ARCHITECTURE.md](../docs/ARCHITECTURE.fr.md) · démos de
[`legio-examples`](../legio-examples/README.fr.md) : `map`, `entry-processor`, `files`, `compute`, `queue`,
`redundancy`, `split-heal`… (une par fonction).
