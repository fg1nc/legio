<!-- À garder synchronisé avec ARCHITECTURE.md. -->

# Architecture de Legio

[English](ARCHITECTURE.md)

Ce document décrit l'architecture cible : un cluster **sans maître**, où tous les nœuds sont égaux.
Le prototype interne 0.1 avait un maître (le plus ancien membre). SWIM l’a remplacé avant la bêta publique 0.9.0. La section
[Passage depuis la 0.1](#passage-depuis-la-01) donne l'ordre des changements et ce qui est fait.

## 1. Principes

1. **Aucun nœud spécial.** Pas de maître, pas de driver, pas de coordinateur fixe. Chaque nœud
   décide localement à partir de ce qu'il sait, et les nœuds convergent par échanges de proche en proche.
2. **Disponible d'abord, cohérence réglable.** Sans niveau explicite, le primaire attend les tentatives
   de réplication et tolère les échecs. `ONE` répond dès le stockage primaire. `QUORUM` et `ALL`
   donnent plus de garanties, au prix de la disponibilité ; `AVAILABLE` exige toutes les copies que les
   membres présents permettent (envois de fichiers).
3. **Une brique = une interface.** Chaque responsabilité est derrière une interface étroite, avec une
   implémentation par défaut remplaçable. Aucun service ne connaît l'implémentation d'un autre.
4. **Aucune dépendance tierce** dans `legio-core` et `legio-nuntius`. Les intégrations lourdes (Python, Kubernetes, métriques)
   sont des modules séparés qui implémentent des interfaces du cœur.
5. **Testable de façon déterministe.** Le temps, le réseau et le hasard passent par des interfaces ;
   en test, une simulation les remplace et rejoue exactement un scénario à partir d'une graine.

## 2. Couches et paquets

```
io.fginc.legio.api                  Contrat Java 17 partagé par le membre et Nuntius, avec Legio, LegioEntries, LegioMap, Codec, Consistency, MapPage et les exceptions
io.fginc.legio.api.protocol         Encodage des lots et des pages, contrats de rendu des commandes
io.fginc.legio                      API du membre Java 25 avec LegioNode, LegioMap, ClusterExecutor, LegioConfig, MapConfig, Member et Topology
io.fginc.legio.operations           Vues Java 17 des traitements et des fichiers, rapports et formats des commandes de calcul
io.fginc.legio.dataset.api          Façade Dataset, planificateur et contrats du client et du moteur
io.fginc.legio.stream.api           Façade Streaming, plans et contrats du client et du moteur
io.fginc.legio.files.api            LegioFiles, FileTreeConfig et FileTreeStats
io.fginc.legio.spi                  Interfaces publiques remplaçables (SPI)
io.fginc.legio.internal.node        Assemblage : crée les services et les relie (`Node`, `Machine`). Aucune logique métier ;
                              rassemble aussi l'état du cluster (`ClusterInfoCollector`) à partir des couches.
io.fginc.legio.engine               Hôte des moteurs, stockage binaire et calcul
io.fginc.legio.collections          Réplication intégrale, compteurs, ensembles, files et topics
io.fginc.legio.compute              Module facultatif legio-compute, exécution et tentatives
io.fginc.legio.batch                Module facultatif legio-batch, lots durables
io.fginc.legio.coordination         Module legio-coordination, mandats et validation exclusive
io.fginc.legio.dataset              Module facultatif legio-dataset, placement, échanges et résultats
io.fginc.legio.workflow             Module facultatif legio-workflow, workflows durables d’étapes Batch, Dataset et d’export
io.fginc.legio.workflow.yaml        Module facultatif legio-workflow-yaml, workflows décrits en YAML : lecture, contrôle, étapes toutes faites
io.fginc.legio.stream               Module facultatif legio-stream, exécution des flux et checkpoints
io.fginc.legio.files                Module facultatif legio-files, arborescences, blocs et système de fichiers `legio:`
io.fginc.legio.query                Module facultatif legio-query, index et requêtes des maps par prédicat
io.fginc.legio.ids                  Module facultatif legio-ids, identifiants numériques réservés par blocs
io.fginc.legio.jdbc                 Module legio-jdbc, pilote JDBC Java 17, sans membre Legio
io.fginc.legio.jdbc.server          Module facultatif legio-jdbc-server, service JDBC d’un membre
io.fginc.legio.internal.crypto      Adaptateur Maps vers ValueCipherProvider, opérations conditionnelles sur octets scellés
io.fginc.legio.internal.nearcache   Adaptateur Maps vers NearCacheProvider, contrôle du quorum et transmission des invalidations
io.fginc.legio.internal.data        Opérations de map, réplication, read repair, hinted handoff, anti-entropie
io.fginc.legio.internal.partition   Placement des partitions, primaires, époques, états des partitions
io.fginc.legio.raft                 Module facultatif legio-raft, consensus et registre des moteurs
io.fginc.legio.cp                   Module facultatif legio-cp, sessions et structures CP
io.fginc.legio.internal.cluster     Appartenance par gossip (SWIM), détection de pannes
io.fginc.legio.internal.net         Transport TCP, codec des messages
io.fginc.legio.internal.time        Horloge logique hybride (HLC), ordonnanceur (`Scheduler`)
io.fginc.legio.internal.serial      Format compact des clés et valeurs (Serializer par défaut)
io.fginc.legio.internal.store       Stockage local des partitions (mémoire, partage tas / hors tas, journal des maps persistantes) et des blocs de fichiers (mémoire ou disque)
```

**Règles de dépendance**, vérifiées par un test d'architecture :

```
api → node → crypto → nearcache → data → partition → cluster → net
api, node, net → engine → types valeur, spi
legio-dataset → legio-dataset-client → legio-core
legio-stream → legio-stream-client → legio-core
legio-dataset → legio-compute → legio-core → legio-api
legio-dataset → legio-coordination → legio-core
legio-stream → legio-compute, legio-coordination
legio-workflow → legio-batch, legio-coordination, legio-dataset-client → legio-core
legio-workflow-yaml → legio-workflow, legio-dataset-csv, legio-dataset-parquet, legio-dataset-jdbc
legio-files → legio-core
legio-raft → legio-core
legio-cp → legio-core
legio-cp, legio-coordination → legio-raft (exécution)
legio-backup → legio-core
legio-collections → legio-core
legio-files, legio-dataset, legio-stream → legio-operations-api → legio-api
```

- Une couche ne dépend que des couches à sa droite, de `spi`, `time`, `store` et `serial`. Jamais l'inverse.
  Comme `spi`, `time` et `store`, `serial` n'utilise aucune couche : il ne dépend que de `spi` et des
  types valeur de l'API (`LegioException`). Seul `node` le crée ; les autres couches ne voient que l'interface `Serializer`.
- Les couches basses informent les couches hautes par **événements** (`MembershipListener`,
  `PartitionListener`), jamais par appel direct.
- Les messages internes des maps, du cluster et des partitions utilisent le transport du cœur.
  Chaque moteur enregistre ses propres opérations dans son espace de noms. Les messages de
  calcul et de shuffle passent par les enveloppes de `ServiceDirectory`. Les membres de stockage
  n’ont besoin d’aucun décodeur de tâche.
- `io.fginc.legio` (l'API) ne voit que `internal.node` et, dans `internal.data`,
  l'interface `Maps` et les opérations `MapOperation` dont `LegioMap` a besoin.
  Le membre assemble les moteurs via `EngineHost`. Chaque service publie ses vues locales
  avant l’adhésion. Les [contrats métier](reference/member-capabilities.fr.md#façades-et-contrats) résident dans les modules facultatifs.
  `net` partage les primitives d’encodage `Fields` avec ces contrats.
  Les paquets internes ne
  voient de l'API que les types valeur (`Member`, `MapStats`, `MapTraffic`, `KeyActivity`, `TcpStats`, et les records de l'état
  du cluster : `ClusterInfo`, `MemberInfo`, `PartitionInfo`, `MapInfo`, `MigrationInfo`, `QuorumInfo`, `Redundancy`, `Topology`, `PlacementInfo`, `PersistenceInfo`, `BackupInfo`, `JvmInfo`,
  et le choix `RestoreMode` de la restauration), la configuration (`LegioConfig`, `MapConfig`, `MapStoreConfig`, `TlsConfig` avec `TlsMaterial` et `TlsStatus`), `LegioException`
  et ses sous-classes `QuorumException` et `UnknownOutcomeException`.
  Ces classes forment une unité à part qui ne dépend que de `spi`, `time` et `store` : l'API et les
  couches n'ont donc pas de cycle, bien que `Legio` voie `internal.node` et que les couches voient `Member`.
- Le protocole `io.fginc.legio.api.protocol` est partagé par Nuntius et le serveur HTTP.
  Il dépend uniquement des types valeur du contrat et du JDK. Aucune couche du moteur
  ne peut le référencer. Les codecs applicatifs restent dans `io.fginc.legio.api`.
  Dans `io.fginc.legio.operations`, `ComputeLines`, `ServiceLines` et `MapLines` délèguent les sorties
  à trois fournisseurs de `legio-render` via `ServiceLoader`. La CLI et les rapports incluent
  ce module à l’exécution. Ni le moteur ni Nuntius n’en ont besoin.
- Le cœur valide les générations des membres et transporte la requête JVM. Seul
  `legio-metrics` interroge les MXBeans et conserve le relevé une seconde par membre.
  `ClusterInfo.Renderer` et `JvmInfo.Sampler` accompagnent les types valeur utilisés par
  leurs signatures. `legio-reports` fournit le tableau du cluster et la bannière.
  Ces fournisseurs sont découverts à la demande sur le chemin des classes ou des modules.
- `spi` ne dépend d'aucun autre paquet de Legio, ni de l'API (`Member.address()` donne l'`Address` d'un membre).
- `ServiceRegistry` découvre les descripteurs `Connector` avant l’ouverture du port.
  Le membre publie dans un même attribut SWIM borné les services actifs et leurs
  connecteurs (`+nom@version`). Le préfixe `+` distingue les connecteurs des services
  appelables. Une recherche exige la présence de tous les contrats dans une même
  annonce, sur un membre vivant hors maintenance. À la réception, le moteur vérifie
  les exigences locales avant d’exécuter la tâche. Le [parcours à cinq JVM](../scripts/qualification/first-cluster/README.fr.md#placement-à-cinq-jvm)
  vérifie le placement avec plusieurs combinaisons de modules.
- `legio-compute` fournit à la demande les applications et les requêtes portables via
  `MemberContext.Operations`. Le service facultatif `compute@1` ajoute l’exécution Java,
  la concurrence, les tentatives et les jobs nommés. Le cœur conserve l’admission des
  opérations, le filtrage des classes et les accès aux partitions.
- [Le client Dataset](../legio-dataset-client/README.fr.md) et [le client Streaming](../legio-stream-client/README.fr.md)
  portent leurs contrats dans `io.fginc.legio.dataset.api` et `io.fginc.legio.stream.api`. Ils choisissent une
  cible de `ServiceDirectory` à chaque appel et ne publient aucun service. Le
  coordinateur décode une requête bornée avant d’admettre le plan. Les échanges
  utilisent les opérations versionnées `dataset.client.1.*` et `stream.client.1.*`.
  Le plan et la réponse doivent chacun tenir dans un message. Une réponse perdue
  laisse l’issue indéterminée. La reprise Dataset sépare l’acceptation et
  l’observation du résultat, sans création d’un nouveau mandat par l’observateur.
- `legio-dataset` déclare sa dépendance à `compute@1`. La façade compile le plan en `JobPlan`
  et fournit le `DatasetRuntime` Java. Le moteur privilégie les primaires qui annoncent
  `dataset@1` et les connecteurs de l’étape, puis répartit les partitions restantes
  entre les exécuteurs compatibles.
  `EngineHost` expose la lecture paginée d’une partition, les opérations sur les maps
  réservées au service et l’ordonnanceur du membre. Les fournisseurs sont de confiance.
  La séparation des JAR ne constitue pas un bac à sable pour du code tiers.
- Un comptage direct sans publication lit les pages sans inscrire de job. La reprise
  des actions suivies ordinaires reste liée aux primaires équipés de Dataset.
  [Les actions avec reprise](../legio-dataset/README.fr.md#reprendre-un-job-après-la-perte-de-c)
  confient la validation de chaque changement d’état à `legio-coordination`.
  Le cœur expose les lectures et écritures conditionnelles d’octets via `EngineHost.Registry`.
  Le groupe Raft privé `legio.engines` isole ces opérations des maps CP publiques.
  Dans `legio-raft`, `RegistryMachine` modifie ensemble la valeur et l’index des entrées actives.
  Les identifiants des opérations permettent de rejouer une réponse perdue.
  Chaque instantané fige aussi les réponses récentes et la date de la dernière
  éviction anticipée. Une nouvelle tentative dont l’issue est incertaine après
  éviction est refusée. Le format du registre est propre à cette version.
- `legio-files` utilise des opérations sur des octets dans les maps réservées aux fichiers.
  `internal.crypto` enveloppe `Maps` (section 12). `node` le place devant `data` quand une clé est configurée.
  `internal.nearcache` est fait de même (un `Maps` sur celui de `data`, qui ne voit que `Maps` et
  `MapOperation`) ; `node` le place entre `crypto` et `data`, si bien que le cache ne garde que des
  valeurs scellées.
- Pas de cycle entre paquets, pas de singleton, pas d'état statique mutable. Seule exception,
  imposée par `java.nio.file` : le JDK crée une seule instance de `LegioFileSystemProvider` par JVM
  et `Path.of(URI)` ne lui donne que l'URI ; cette instance garde donc les systèmes de fichiers des
  nœuds démarrés (état d'instance, pas de champ statique, voir section 11).

La tâche [`checkModularity`](../gradle/modularity.gradle.kts) de chaque projet Java s’exécute
avec `check`. Elle vérifie les dépendances résolues du cœur et de l’API, interdit aux autres
projets d’utiliser `io.fginc.legio.internal` et compare les classes et méthodes surveillées à
[`core-surface.txt`](../gradle/core-surface.txt). Une évolution de ce fichier demande une
[revue de modularité](guidelines/modularity.fr.md). Le contrôle ne détecte pas toute
nouvelle logique ajoutée à une méthode existante.

Le test d'architecture (`ArchitectureTest`, [ArchUnit](https://www.archunit.org/), dépendance de
vérification seulement) lit les classes compilées du cœur, hors tests : toute dépendance du bytecode compte,
y compris un appel chaîné sans import (`node.membership().view()` depuis l'API est refusé). Règles :

- `layeredArchitecture()` : l'ordre des couches ci-dessus, les paquets partagés, l'API qui n'est vue
  de l'intérieur que par ses types valeur, ces types valeur qui n'utilisent que `spi`, `time` et
  `store`. Seules comptent les dépendances vers `io.fginc.legio..` (le JDK est libre), mais toutes : une
  classe hors de toute couche, donc un nouveau paquet, fait échouer le test tant qu'il n'a pas sa
  place ici et dans le test ;
- l'API ne voit de `internal.data` que ses points d’entrée.
  `internal.crypto` et `internal.nearcache` ne voient de `internal.data` que `Maps` et `MapOperation` ;
- pas de cycle entre ces unités (`slices()`, les types valeur de l'API formant leur propre unité) ;
- dans les paquets exportés du cœur et de l’API, les champs, paramètres et retours publics ou
  protégés ne nomment aucun type de `io.fginc.legio.internal`, y compris dans les arguments génériques,
  les tableaux et les bornes de types génériques des méthodes.
- tout champ statique est `final` ; ni `System.out`, ni `System.err`, ni `printStackTrace()`.

`ArchitectureViolationsTest` passe ces règles sur des classes de test (`io.fginc.legio.archfixture`, même
disposition que le cœur) qui enfreignent chacune une règle, pour prouver qu'elles détectent la faute.
Les autres modules ont leurs règles : `legio-server`,
`legio-console` et `legio-examples` utilisent les API publiques des modules, jamais `io.fginc.legio.internal` ; seul le point d'entrée de la console choisit ses flux (le reste écrit par `ConsoleOutput`) ; le serveur
n'écrit pas sur la console hors des logs ; `legio-examples` n'écrit jamais sur `System.out` ni
`System.err` : ce qu'une démo montre passe par slf4j (`DemoOutput`), comme les logs. Les modules
`legio-dataset-*`, `legio-stream-kafka`, `legio-sql` et `legio-jcache` ont les mêmes règles (API publique seule, pas d'état statique mutable, slf4j).
Dans `legio-sql`, seul `internal.plan` voit Calcite : ni l'API, ni `internal.exec`, le code envoyé aux membres.

### Modules

Le serveur et la console incluent `legio-pem`, `legio-trust`, `legio-crypto`, `legio-persistence` et `legio-nearcache` à
l’exécution. Le starter Spring Boot fournit aussi le cache local. Ces modules
utilisent les SPI publiques du membre. Aucun n’exporte de paquet ni n’est requis
pour démarrer un nœud sans ces fonctions.

```
legio-api        io.fginc.legio.api                                   JDK 17 seul
legio-operations-api  io.fginc.legio.operations                       legio-api, JDK 17
legio-core       io.fginc.legio, spi, engine, internal.*             api, JDK 25 (java.base)
legio-raft        io.fginc.legio.raft                                core
legio-cp          io.fginc.legio.cp                                  core, raft à l’exécution
legio-backup      io.fginc.legio.backup                              core
legio-collections io.fginc.legio.collections, api                    core
legio-compute    io.fginc.legio.compute, protocol                    core
legio-coordination  io.fginc.legio.coordination                     core, raft à l’exécution
legio-batch      io.fginc.legio.batch, protocol                      core, operations-api, compute, coordination ; metrics facultatif
legio-dataset-client  io.fginc.legio.dataset.api, client, protocol         core
legio-stream-client   io.fginc.legio.stream.api, client, protocol          core
legio-dataset    io.fginc.legio.dataset                            dataset-client, compute, coordination, operations-api
legio-stream     io.fginc.legio.stream                             stream-client, core, compute, coordination, operations-api
legio-workflow   io.fginc.legio.workflow                           batch, coordination, dataset-client
legio-workflow-yaml  io.fginc.legio.workflow.yaml                  workflow, dataset-csv, dataset-parquet, dataset-jdbc, SnakeYAML Engine, slf4j
legio-files      io.fginc.legio.files, api                         core, operations-api
legio-metrics    sonde JVM, MXBean et format Prometheus         core, java.management
legio-spring-boot-starter   nœud embarqué géré par Spring Boot, cache Spring  core, spring-boot-starter ; spring-boot-cache et Micrometer facultatifs
legio-otel       traces des opérations de map                   core, API OpenTelemetry
legio-otlp       logs, métriques et traces de legio-server par OTLP   core, metrics, otel, reports, Logback, SDK OpenTelemetry
legio-crypto     chiffrement côté application                    core
legio-persistence  journaux, instantanés et blocs sur disque     core
legio-nearcache  mémoire locale et invalidations                 core
legio-query-cache  vues locales d'un prédicat, JDK 17            legio-api
legio-query      index et requêtes par prédicat                  core
legio-ids        identifiants 64 bits réservés par blocs, JDK 17  legio-api
legio-trust      profil et autorisation des membres administrés  core
legio-pem        certificats et clés PEM en mémoire              core
legio-offheap    entrées des maps hors tas (FFM)                core
legio-server     nœud autonome, API HTTP                        core, files, operations-api, dataset-client, stream-client, workflow-yaml, reports, metrics, slf4j, Logback ; offheap à l’exécution
legio-console    lanceur embarqué, page web locale (--ui)       core, files, operations-api, cli, reports, slf4j, Logback, picocli, JLine, jdk.httpserver ; dataset-jdbc, sql facultatif
legio-examples   une démo par fonction clé, exécutée par un test core, server, python, nuntius, cli, dataset-*, sql, jcache, metrics, otel, offheap, spring-boot-starter, SDK OpenTelemetry, slf4j, Logback
legio-python     scripts Python                                 core, GraalPy
legio-nuntius    client HTTP                                    operations-api, java.net.http (JDK 17)
legio-nuntius-quarkus  client HTTP dans Quarkus                nuntius, Quarkus
legio-nuntius-spring-boot-starter  client HTTP dans Spring Boot  nuntius, spring-boot-starter
legio-render     sorties texte et JSON des commandes           operations-api, JDK 21 seul
legio-cli        commandes et lanceur HTTP natif                nuntius, render, Picocli, JLine, Gson
legio-reports    rendus, options des lanceurs, ressources web   core, files, operations-api, dataset-client, metrics, render, picocli, jdk.httpserver
legio-dataset-files    fichiers des connecteurs CSV et Parquet  aucune ; paquet exporté vers eux seuls
legio-dataset-csv      source et puits CSV                      dataset-client, dataset-files, FastCSV, slf4j
legio-dataset-jdbc     source et puits JDBC                     dataset-client, java.sql, slf4j
legio-dataset-parquet  source et puits Parquet (format maison)  dataset-client, dataset-files, slf4j
legio-sql              requêtes SQL sur les datasets            dataset-client, dataset-parquet, dataset-jdbc, Calcite
legio-jdbc             pilote JDBC (JDK 17), sans membre Legio  Avatica
legio-jdbc-server      service JDBC d’un membre                 core, sql, Avatica ; dataset à l’exécution
legio-stream-kafka     source et destination Kafka des streams  stream-client, slf4j, kafka-clients
legio-jcache           fournisseur JCache (JSR-107)             core, slf4j, cache-api, java.management
legio-service-test     fournisseur d’écho des tests de la SPI        core, jamais publié
legio-testing          ports de test réservés entre JVM (TestPorts)  aucune ; chemin de classes de test des autres modules, jamais publié
```

Les modules applicatifs utilisent Legio comme une application : par l'API publique. `legio-examples`
range une démo par classe dans `io.fginc.legio.examples.<domaine>` (`map`, `serial`, `cluster`, `files`,
`crypto`, `compute`, `structures`…), inscrite sur une ligne de `Demos.ALL` ; le test `DemosTest` les exécute toutes. Une
fonction clé arrive avec sa démo, dans la même PR.

<a id="sql"></a>
**SQL.** `legio-sql` sépare la planification de l'exécution. Dans `internal.plan`, `Syntax` ne laisse passer que
les constructions connues, puis Calcite valide la requête et produit un plan relationnel, sans ajouter de conversion
ni simplifier de condition. `Translator` parcourt ce plan des tables vers le haut et ajoute une opération Dataset par
nœud : un nouvel opérateur est un nouveau cas. Entre deux opérations, une ligne est un tableau qui garde une place par
champ, `null` si rien ne le lit : les indices du plan restent valables. Les expressions deviennent des `Expr` de
`internal.exec`, des records sérialisables sans Calcite, seuls à voyager. Un agrégat devient un `reduceByKey` :
`GroupKey` écrit les valeurs égales de la même façon et range les `NULL` dans une liste, car Dataset compare les octets
des clés et refuse une clé nulle. Sans `GROUP BY`, un état vide ajouté aux partitions garantit la ligne de résultat.
Pour une jointure, `Joins` trie les
parties du `ON` et du `WHERE` : égalités, qui deviennent la clé, conditions d’une seule table, conditions sur chaque
paire. Une condition ne passe avant la jointure que si le résultat n’en dépend pas et si elle ne peut pas échouer.
Pour une map, `MapKeys` tire de la condition les seules clés qui peuvent convenir, quand elle les nomme.
`JoinKey` donne aux lignes qu’une jointure externe garde sans correspondance, `NULL` compris, une clé absente de
l’autre table. `Pushdown` propose à la source une partie
de la condition, que les membres réévaluent entière : la source peut garder trop de lignes, jamais en perdre.
`Translator` note chaque `SqlStep` du plan lisible là où il ajoute l’opération, et `Text` écrit les `Expr` exécutées : le
plan ne peut pas décrire autre chose que le calcul.

**Commande `legio`.** Dans `io.fginc.legio.cli`, chaque `CommandSession` garde sa map courante et exécute
les commandes sur une interface `LegioClient`. `HttpBackend` crée un seul client Nuntius au premier appel
distant. Le binaire natif ne contient ni le cœur ni les classes du serveur. Dans `io.fginc.legio.console`,
`EmbeddedClient` utilise le nœud du lanceur. Picocli gère les commandes propres au nœud, dont les
démonstrations de calcul. Le même éditeur JLine complète les commandes et les maps dans les deux
terminaux. Pour le client HTTP, `GET /api/maps?format=names` applique les droits de lecture du jeton.
**Options des lanceurs.** La table `Setting.MEMBER` de `legio-reports` associe chaque variable d'un membre à
son option. `LauncherOptions` en tire l'analyse et l'aide avec Picocli, par son API de programmation, pour
`legio-server` et `legio-console`. Les options forment un environnement complété, que `LegioConfig` lit comme
les variables. Un test compare la table aux variables que la configuration demande et au [tableau de configuration](reference/configuration.fr.md#configuration).
Le client natif `legio` n'embarque pas cette table. Il a la sienne, `Commands` : les arguments, les options
et l'action de chaque commande. Picocli en tire l'analyse et l'aide, la complétion la lit aussi.

Le serveur et le lanceur embarqué utilisent `io.fginc.legio.reports` pour produire les mêmes tableaux et
documents JSON à partir de la vue du cluster et de la liste des applications. `MapReports`
partage les statistiques et les pages triées entre les deux lanceurs. `MapOperationsApi` vérifie
les droits sur le nom décodé avant d'accéder à une map. Le client Nuntius conserve les options
de cohérence sur une vue limitée à la commande. Le plein écran de la console (`tui`) dessine ses
panneaux avec le `Display` de JLine à partir de `ClusterInfo` et des statistiques publiques. Un
`LineReader` ne partage pas l'écran avec ce dessin : `TuiInput` édite donc la ligne de commande et
réutilise l'historique, l'analyseur et la complétion du lecteur du shell.

**Événements de la console.** `LiveEvents` fournit les mêmes lignes à `EmbeddedClient` et à
`EventsApi`. Un écouteur de map, filtré par le primaire s’il suit une clé ou un prédicat, dépose ses changements dans une file de 256 lignes. Le lecteur
vide les lignes antérieures avant de signaler un débordement. La fermeture désinscrit l’écouteur.
Pour un topic, `ReliableTopic.read` lit un lot sur un instantané du tampon répliqué. Le client
garde la position sans créer de curseur permanent dans le cluster. Nuntius valide l’identifiant
SSE après réception du séparateur de fin et remise de la ligne à l’appelant. Une reconnexion
réinstalle l’écouteur de map avec un avertissement, ou reprend le topic à cette position.

**Métriques et traces.** `NodeMetrics` lit la vue locale (`LegioNode.info()`) à la demande sans
solliciter les autres nœuds. Le MXBean expose un attribut composite et le serveur HTTP rend
les mêmes jauges sur `/metrics` avec les droits opérateur ou le droit `metrics`. Le serveur retire le MXBean à l’arrêt.
Le SPI facultatif `MapTracer` encadre le routage d’une opération mono-clé côté appelant,
reprises comprises. Il reçoit uniquement le type d’opération et son succès. Une opération asynchrone
passe par `startDetached`, dont le span ne suit aucun thread. Les exceptions
d’exécution du traceur sont isolées du résultat. Seul l’adaptateur `legio-otel` dépend de l’API
OpenTelemetry et le SDK reste à la charge de l’application, ou de `legio-otlp` dans `legio-server`.

**Logs par OTLP.** `legio-server` cherche un `Telemetry.Provider` (`io.fginc.legio.reports.spi`) avec `ServiceLoader`
avant de démarrer le membre, puis lui donne le nœud. `legio-otlp` ajoute un appender Logback à la racine. Le SDK
fige l’identité de la source à sa création : les lignes antérieures attendent donc en mémoire. `Delivery` n’admet pas
plus de lignes que la file du SDK n’en contient, car le SDK perd les suivantes sans le dire. L’image Docker embarque
le module par une configuration Gradle à part (`imageClasspath`).

**Métriques par OTLP.** `NodeMetrics.measures()` est la source unique de `/metrics` et de l’envoi. `OtlpMetrics` la lit une
fois par intervalle, sur le fil du SDK. Il filtre les mesures que le SDK prend sur lui-même et ignore le refus d’un envoi
retenté qu’un plus récent a dépassé.

**Traces par OTLP.** `Telemetry.mapTracer()` donne le traceur à la configuration, avant le démarrage du membre. Le SDK
n’existe qu’après : `OtlpTraces` ne trace donc rien jusque-là, puis délègue à `OpenTelemetryMapTracer`. `HttpApi` ouvre
`Telemetry.received` autour de chaque requête admise, une fois l’appelant authentifié, pour que ses opérations suivent
`traceparent`. Sans traces demandées, la configuration n’a pas de traceur et le chemin d’une opération ne change pas.

**Extensions du serveur.** `Extensions` cherche avec `ServiceLoader` les `ServerExtension.Provider` (`io.fginc.legio.server.spi`) que
nomme `LEGIO_EXTENSIONS`, et eux seuls. Elles démarrent avant le membre, qui active leurs services, et reçoivent le nœud avant
l’ouverture de l’API. Deux règles guident les pannes : une extension n’arrête jamais le membre, et son absence n’ouvre jamais
l’API. Si le membre ne démarre pas avec leurs services, `LegioServer` le relance sans eux. `Entrance` vérifie les jetons du
serveur, puis interroge chaque `SignIn`, et refuse tout le monde quand il ne reste ni l’un ni l’autre. `MapAccess` porte les
droits, d’où qu’ils viennent : aucune route ne distingue un client de `LEGIO_HTTP_CLIENTS` d’un appelant reconnu par une
extension. Legio ne dépend d’aucune extension. Le numéro `ServerExtension.CONTRACT`, copié par le compilateur, écarte celles
qui ont été compilées pour d’autres contrats.

**Console web** (`legio-server`). `HttpApi` sert sur le port HTTP du nœud l'API texte, `GET /info`,
l'API JSON en lecture seule (`MapsApi` : `/api/maps`, `FilesApi` : `/api/files`, `DatasetsApi` : `/api/datasets/jobs`), les applications
déployées pour l'opérateur (`ApplicationsApi` : `GET /applications`, `DELETE /applications/{id}`) et la page
(`WebUi` : HTML, CSS et JavaScript statiques embarqués dans le jar, sans framework ni CDN), qui
interroge ces routes toutes les 2 s, sur un relevé du cluster commun aux pages ouvertes (`SharedClusterInfo`). Elle passe par l'API publique seulement : `clusterInfo()`,
`LegioMap.stats()`, `LegioMap.describePage()`, `LegioFiles.on(legio, nom)`, `LegioFiles.fileSystem(legio)` et `Datasets.on(legio).jobs()`. Un nœud serveur
n'a ni les classes des applications ni leurs clés : `Serializer.describe` rend une valeur en texte
par le fournisseur `ValueRenderer` de `legio-reports`. Le lecteur par défaut
(`internal.serial.StoredValueReader`) parcourt les octets et transmet les éléments au fil de la
lecture. Les records et les enums restent identifiés par leur nom, les flux Java ne sont jamais
désérialisés. Un codec explicitement enregistré peut lire son propre type. Une valeur
scellée est signalée chiffrée, sa clé (HMAC) montrée en hexadécimal. Une fois lié, `HttpApi`
publie son URL de base comme attribut de membre `http.url` (`LegioNode.setMemberAttribute`, section 4) ;
chaque console lit ces attributs dans `/info` et renvoie vers les consoles des autres membres. Le
cœur ne sait rien de HTTP : il transporte des paires clé-valeur opaques.

**Page locale de la console** (`legio-console --ui`). `WebConsole` sert une page sur le serveur
HTTP du JDK, sur la boucle locale par défaut. Le jeton de l'URL affichée, à usage unique, s'échange
contre un cookie de session `HttpOnly` ; le navigateur est lancé sur un fichier privé qui mène à
l'URL, jamais sur l'URL elle-même (les arguments d'un processus sont lisibles par tous) ; les lectures se contentent du cookie, les écritures exigent le jeton
de session en en-tête `X-Legio-Token`, qu'un autre site ne peut pas poser. Les actions de la page sont des commandes de la console : `WebShells`
exécute leurs mots avec `CommandSession` et `ConsoleShell`, comme le shell, et rend la sortie texte
ou JSON de la commande. Seuls le dépôt et le téléchargement de fichiers ont leurs routes. `LiveEvents`
pousse `info --json` et `apps --json` par Server-Sent Events quand ils changent. La page de la
console et celle du serveur partagent `app.css` et `common.js` (vue du cluster, grille des
partitions), servis par `WebAssets` de `legio-reports`. Couleurs, polices, arrondis et icône sont dans
`ui/themes/<nom>/` ; `LEGIO_UI_THEME` choisit le dossier. Pour ajouter un thème : copier un dossier,
changer ses valeurs, ajouter une constante à `WebTheme`. `WebThemeTest` refuse une variable manquante
ou une couleur écrite dans `app.css` ou `observatory.css`. `FileReports` rend le même
document de répertoire pour les deux.

### Services entre membres

Le [registre](../legio-core/src/main/java/io/fginc/legio/internal/node/ServiceRegistry.java)
est propre à chaque membre. Le cœur ne connaît que les descriptions et les échanges
nécessaires pour raccorder les extensions au transport et au cycle de vie. Le seul
ajout à la surface surveillée de `LegioNode` est `serviceDirectory()`. Le protocole
de chaque service reste dans son module. Le [fournisseur d’écho](../legio-service-test/README.fr.md)
est limité aux tests.

- **Activation.** Sans demande locale, le registre ne parcourt aucun fournisseur.
  Sinon, `ServiceLoader` instancie les descriptions. Une dépendance manquante, plusieurs
  fournisseurs du même couple nom/version ou un cycle empêchent l’ouverture du port.
  Le membre démarre uniquement les services demandés et leurs dépendances après
  adhésion. Un échec entraîne leur fermeture en ordre inverse.
- **Découverte.** L’attribut SWIM réservé `legio.services` contient les couples
  `nom@version` triés et séparés par des virgules. Le nom est limité à 63 caractères
  ASCII parmi les lettres minuscules, chiffres, points, tirets et soulignés. Il commence
  par une lettre. La version est un entier positif. La liste occupe une des 32 places
  ordinaires, avec une limite de 1 024 caractères. Le membre sans service n’annonce
  aucune liste. L’incarnation ordonne les annonces au sein d’une génération.
- **Transport.** Les messages 180 et 181 portent la requête et la réponse. Une requête
  cible l’UUID et la génération annoncés, une capacité et une opération de 128 caractères
  au plus. Les octets sont bornés par `Messenger.maxItemBytes()`. Le numéro de requête
  associe la réponse à l’appel. Il ne garantit pas la déduplication. `callTimeout` borne
  l’attente de l’appelant et fournit un budget au gestionnaire. Son expiration n’annule
  pas les effets éventuels. Le mécanisme repose sur les pairs admis par le transport.
  Il n’ajoute pas de contrôle d’accès individuel par opération.
- **Fin de service.** Le destinataire revérifie l’identité de sa propre instance,
  le contrat et l’admission avant d’appeler le fournisseur. La maintenance tient compte
  des appels en cours et de `busy()`. Lors d’un arrêt, le dernier gestionnaire actif
  libère les fournisseurs si le membre a déjà demandé leur fermeture.

### Clients HTTP v1

Dans `legio-server`, `HttpApi` authentifie les requêtes vers `/v1/`.
`ClientApi` découpe le chemin brut, décode chaque segment une fois puis
vérifie les droits via `MapAccess` avant tout accès à la map. Le membre
contacté délègue le routage à la map distribuée. Les clients ne suivent
ni la topologie ni le protocole interne entre membres. Le [contrat v1](../clients/README.fr.md)
définit le format des chaînes et les statuts HTTP. `GET` lit la valeur par
`LegioMap.getChecked(clé, String.class)` : une valeur d'un autre type, ou d'une
classe que le serveur n'a pas, donne 409 ; `DELETE` passe par `LegioMap.delete`,
qui ne décode pas l'ancienne valeur.

**Limites communes des serveurs HTTP.** `HttpLimits` fixe, avant le premier serveur HTTP du
processus, `jdk.httpserver.maxConnections` (`LEGIO_HTTP_MAX_CONNECTIONS`, 512) et
`sun.net.httpserver.maxReqTime` (`LEGIO_HTTP_REQUEST_TIMEOUT`, 60 s) : une requête à moitié
envoyée, avant toute authentification, ne garde plus sa connexion indéfiniment. La durée des
réponses n'est pas bornée, pour les flux d'événements, que `EventsApi` limite à 8 par identité
(par adresse sans jeton) et à la moitié des connexions. `/health/safe/` ne
compte que les attentes de plus de 5 s, par adresse : la sonde readiness n'est jamais refusée.
`HealthProbes` sert aussi ces routes, seules, sur `LEGIO_HTTP_PROBE_PORT` : le JDK compte les connexions
par serveur, donc celles de l'API n'y prennent aucune place. Ce port reste en HTTP simple.
`GET /map-ops/<map>/query` répond par pages (`LegioMap.page(curseur, limite, filtre)`) bornées en
lignes et en caractères : le nœud ne tient qu'une page d'entrées à la fois.

**Défenses de l'API sans jeton.** `HttpAddress` lie l’API à `127.0.0.1` tant qu’aucun
authentificateur ne la protège, sauf `LEGIO_HTTP_BIND_ADDRESS`. Le choix se fait après
`Extensions.protect` : une extension écartée laisse un authentificateur qui refuse tout
appelant sans jeton. Sans authentificateur, chaque contexte (hors `/health`) passe par le filtre
`BrowserGuard` : `Host` doit nommer le serveur
(adresse IP, `localhost`, ses noms, `LEGIO_HTTP_ALLOWED_HOSTS`), et une écriture
portant un `Origin` d'un autre site est refusée (403). `MapAccess.administrator`
réserve les écritures d'administration à la boucle locale, sans en-tête de proxy
(`Forwarded`, `X-Forwarded-For`, `X-Real-IP`) ; `/compute/` exige
toujours le jeton opérateur. Avec un jeton, ces contrôles n'ont pas d'objet : un
autre site ne peut pas ajouter l'en-tête `Authorization`. Les réponses 500 portent un
message fixe, le détail va au journal. `WebUi` envoie une politique de contenu
(`default-src 'self'`, `frame-ancestors 'none'`).

## 3. Interfaces principales

Extraits simplifiés : les signatures exactes sont dans le code et la Javadoc.

```java
// --- io.fginc.legio.spi : remplaçables par configuration -------------------------------------------

/** Envoie des messages à d'autres nœuds. Implémentations : TCP, simulation. */
public interface Transport extends AutoCloseable {
    Address localAddress();
    CompletableFuture<Message> request(Address to, Message message, Duration timeout);
    void send(Address to, Message message);                 // sans réponse (gossip)
    void onMessage(MessageHandler handler);
}

/** Trouve des nœuds à contacter pour rejoindre le cluster. Multicast, seeds, DNS, Kubernetes. */
public interface Discovery extends AutoCloseable {
    List<Address> candidates();
}

/** Transforme clés et valeurs en octets. Défaut : format compact (internal.serial). */
public interface Serializer {
    byte[] toBytes(Object value);
    Object fromBytes(byte[] bytes);
}

/** Format d'une classe d'application dans le sérialiseur par défaut, choisi par son identifiant. */
public interface TypeSerializer<T> {
    int typeId();                                  // >= 64, stable : fait partie du format stocké
    Class<T> type();
    void write(T value, ValueWriter out);
    T read(ValueReader in);
}

/** Temps physique. Simulation en test. */
public interface Clock {
    long millis();
    long nanos();
}

// --- io.fginc.legio.internal.time : fourni à chaque nœud par sa Machine (internal.node) ------------

/** Threads, minuteries et attentes d'un nœud. Réel : ThreadScheduler. Simulation : temps virtuel. */
interface Scheduler {
    void execute(String name, Runnable task);
    Cancellable schedule(Duration delay, Runnable task);
    Cancellable repeat(Duration period, Runnable task);
    void sleep(Duration duration);
    <T> T await(CompletableFuture<T> future, Duration timeout);   // et sans délai
    void close();
}

// --- io.fginc.legio.spi, suite ----------------------------------------------------------------------

/** Stockage local des entrées d'une partition. Défaut : tas ; journal sur disque ; hors tas (legio-offheap). */
public interface PartitionStore {
    Versioned get(int partition, String map, Key key);
    void put(int partition, String map, Key key, Versioned value);   // garde la plus récente
    void putAfter(int partition, String map, Key key, Versioned value,
                  Runnable beforePublish);   // réserve, puis journal (beforePublish), puis publie
    Stream<StoredEntry> scan(int partition);
    MerkleTree digest(int partition);
    void drop(int partition);
    void touch(int partition, String map, Key key, long millis);     // lecture : dernier accès, +1 hit
    int liveCount(int partition, String map);                        // éviction, statistiques, size()
    long liveBytes(int partition, String map);                       // octets clé + valeur (statistiques)
    int expiringCount(int partition, String map);                    // entrées à durée de vie ; -1 : inconnu
    int removedCount(int partition, String map);                     // marques de suppression ; -1 : inconnu
    long forEachVersion(int partition, String map, long cursor, int limit,
                        Consumer<EntryVersion> action);              // purge : un morceau, curseur suivant (0 : fin)
    List<StoredEntry> sample(int partition, String map, int count, RandomGenerator random);
    Set<String> maps(int partition);                                 // maps présentes (files d'écriture différée)
}

/** Octets des blocs de fichiers, par partition. Défaut : mémoire ; fourni : disque. */
public interface BlockStore extends AutoCloseable {
    void write(int partition, String id, byte[] header, byte[] data);   // atomique, durable au retour
    byte[] read(int partition, String id);          // vérifié ; CorruptBlockException si abîmé
    void delete(int partition, String id);
    void clear(int partition);
    void headers(int partition, BiConsumer<String, byte[]> action);     // redémarrage, sans lire les données
}

/** Quelle entrée évincer parmi un échantillon. LRU par défaut, LFU fourni. */
public interface EvictionPolicy {
    int compare(EntryAccess a, EntryAccess b);
}

/** Valeur à garder quand deux copies d'une entrée divergent, par map. Défaut : latestWins() (HLC). */
public interface ConflictResolver<K, V> {
    V resolve(K key, Version<V> older, Version<V> newer);   // associatif, idempotent, déterministe
}

// --- io.fginc.legio.internal : contrats entre services ----------------------------------------------

/** Qui est vivant, d'après ce nœud. */
interface Membership {
    Member self();
    ClusterView view();                              // membres ALIVE et SUSPECT
    List<MemberRecord> records();                    // état et incarnation de chaque membre connu
    void addListener(MembershipListener listener);   // viewChanged, memberChanged, memberRestarted, leaving
}

/** Où vit chaque partition, et dans quel état. */
final class PartitionService implements MembershipListener {
    int partitionOf(byte[] key);
    PartitionTable table();                          // primaire et copies de chaque partition
    ReplicaState state(int partition);               // copie de ce nœud : SYNCING, ACTIVE, LEAVING ou aucune
    long epoch(int partition);                       // plus grande époque vue
    boolean serves(int partition);                   // primaire et copie ACTIVE
}

/** Une opération de map. Une classe par opération : Get, Put, PutIfAbsent, Replace, Remove... */
sealed interface MapOperation permits Get, Put, PutIfAbsent, Replace, ReplaceIf, Remove, RemoveIf, Process {
    boolean isWrite();
    OperationResult apply(Versioned current, Timestamp now);   // pure : pas de réseau, pas de verrou
}
```

Le point clé de `MapOperation.apply` : la logique d'une opération est une **fonction pure** de
l'entrée actuelle. Le réseau, la réplication, les verrous et les retries sont gérés une seule fois,
autour, par le service de données. Ajouter une opération = ajouter une classe.

## 4. Appartenance : gossip SWIM

Chaque nœud tient sa propre liste de membres (`SwimMembership`), chacun avec un **numéro
d'incarnation** et un état (`ALIVE`, `SUSPECT`, `DEAD`, `LEFT`). Entre deux nouvelles sur un même
membre, la plus grande incarnation gagne, puis, à incarnation égale, le pire état ; `LEFT` est
définitif. C'est un ordre total : chaque nœud finit avec le même état quel que soit l'ordre
d'arrivée des nouvelles (`MemberTable`). Deux règles le complètent :

- **Une mort se constate soi-même.** Une nouvelle `DEAD` reçue d'un autre nœud sur un membre que
  ce nœud compte encore ne le rend que `SUSPECT` (à la même incarnation) : seul son propre délai de
  suspicion le déclare mort. Sans elle, au retour d'une coupure, les vieilles morts colportées par
  l'autre côté retirent des membres bien vivants, qui n'ont pas le temps de réfuter.
- **Une adresse, un membre.** L'émetteur d'un `Ping`, `PingReq`, `Sync` ou `SyncResponse` parle
  pour lui-même : tout autre identifiant compté à son adresse est un processus remplacé, déclaré
  `DEAD`. Un nœud traite de même un autre identifiant annoncé à sa propre adresse. Un processus
  redémarré sur la même adresse remplace donc l'ancien aussitôt, sans attendre la suspicion.

- **Sondage.** À chaque période (`probeInterval`, 1 s), un nœud ping le membre suivant d'un tour
  mélangé au hasard (un nouveau venu est inséré à une place au hasard du tour en cours). Sans
  réponse en `probeTimeout` (500 ms), il demande à `indirectProbes` autres membres (3) de le pinger
  à sa place (*ping indirect*, `PingReq` puis `IndirectAck`). Personne n'a de réponse à la période
  suivante : le membre devient `SUSPECT`. Un ping vise un identifiant : un autre processus
  redémarré à la même adresse ne répond pas à la place de l'ancien.
- **Suspicion.** Un membre suspect qui apprend qu'on le soupçonne augmente son incarnation et le
  fait savoir : ça annule la suspicion. Sinon, après `suspicionTimeout` (5 s) sur un nœud, ce nœud le
  déclare `DEAD`. Ce délai évite de déclarer mort un nœud en pause GC. Pour accélérer la réfutation,
  un message vers un membre porte d'abord ce que l'émetteur lui reproche, et chaque ping porte
  l'état de son émetteur : un nœud déclaré mort qui parle encore l'apprend aussitôt.
- **Connexion refusée.** Une machine dont le processus Legio est mort répond « personne n'écoute ici ».
  Le transport le signale par `ConnectionRefusedException`, jamais pour un délai dépassé ni une machine
  injoignable. Dès qu'une requête vers un membre casse, ou qu'un autre membre le soupçonne, le nœud le
  pinge hors tour (une vérification par membre et par `probeInterval` au plus). Au premier refus, le
  membre devient `SUSPECT` et d'autres membres essaient à leur tour ; au second, `probeTimeout` plus
  tard, il est `DEAD` sans attendre `suspicionTimeout`, sauf si lui-même ou un autre membre l'a montré
  vivant entre-temps. Le verdict exige aussi que le membre n'ait rien envoyé au nœud (ping, ping
  indirect, `Sync`) depuis `probeInterval` + `probeTimeout`/10 (1,05 s par défaut) : sinon le nœud le
  pinge de nouveau quand ce délai est écoulé, et un message reçu d'ici là laisse le membre au délai de
  suspicion. Un processus tué a envoyé son dernier message avant sa mort : il sort au plus tard
  environ 1,05 s après, au lieu de 0,5 s quand il venait de parler. Un processus qui a parlé au nœud
  après lui avoir refusé une connexion (même `generation`) n'est plus jamais déclaré mort sur des
  refus : seuls `suspicionTimeout` et sa réfutation décident, jusqu'à ce qu'il réponde de nouveau à un
  ping direct. Un message reçu moins de `probeTimeout`/10 (50 ms) après le premier refus ne compte pas : le
  processus a pu l'envoyer avant de mourir. Il fait seulement attendre de nouveau 1,05 s de silence.
  Chaque nœud fait sa propre vérification : une mort se constate toujours soi-même.
  Un membre en pause GC ou coupé du réseau ne refuse rien : il garde tout son délai. Une machine éteinte
  ou un conteneur dont l'adresse disparaît ne refuse rien non plus, et prend le délai entier. Un
  pare-feu qui rejette les connexions vers un membre dans les deux sens ressemble à une mort si aucun
  autre membre ne passe : chaque côté conclut plus vite, comme pour une coupure. S'il ne rejette que
  dans un sens (traduction d'adresse à sens unique, adresse publique fausse) et que le membre continue
  de pinger le nœud, le membre est soupçonné, réfute et reste dans la vue. Il peut en sortir
  seulement avant son premier message au nœud après un refus, quand il ne le pinge qu'une fois par
  tour (trois membres ou plus) : en simulation, deux retraits au plus dans les premières secondes,
  puis plus aucun. Un processus tué puis relancé en quelques secondes sort donc de la vue et y
  revient ; `baselineDelay` lui garde ses partitions.
- **Diffusion.** Les changements d'état voyagent en pièces jointes des pings et des réponses
  (*piggyback*, 16 au plus par message), chacun λ·⌈log₂(n+1)⌉ fois avec λ = 4, les moins envoyés
  d'abord (`Dissemination`) : chaque nouvelle atteint tout le cluster en O(log n) périodes, sans
  message supplémentaire.
- **Push-pull.** `Sync` échange les listes complètes, tombes comprises. Il sert à rejoindre, à se
  resynchroniser avec un membre au hasard toutes les `syncInterval` (5 s), et à contacter une adresse
  de `Discovery` qu'aucun membre compté n'a : c'est ainsi que les deux côtés d'une coupure réseau se
  retrouvent (section 8).
- **Rejoindre.** Un nouveau nœud envoie sa liste à toutes les adresses de `Discovery` et reçoit la
  liste complète du premier qui répond. Il n'y a pas d'admission : il fait partie du cluster dès
  qu'on le connaît. Si personne ne répond, il forme un cluster seul, et le push-pull trouvera les
  autres. Un cluster d'un autre nom refuse le `Sync`. Une adresse qui parle un autre [protocole du cluster](#protocole-du-cluster)
  empêche le nœud de démarrer.
- **Partir.** Un arrêt propre transmet d'abord les partitions du nœud (section 6), puis envoie `LEFT`
  à chaque membre, qui le diffuse. Ses liaisons TCP se ferment ensuite dans l'ordre décrit en
  « Départ d'un membre et liaisons TCP ».
- **Attributs.** Un membre publie sur lui-même quelques paires clé-valeur publiques
  (`LegioNode.setMemberAttribute`, 32 au plus, clé ≤ 128 caractères, valeur ≤ 1024), comme les *meta*
  de memberlist ou les *tags* de Serf. Elles sont dans `MemberRecord`, pas dans `Member` : `Member`
  est l'identité (clé de tables, table de partitions, chaque message routé) et ne change jamais,
  alors que les attributs changent pendant la vie du processus. Les publier augmente l'incarnation
  du membre : le nouvel ensemble l'emporte partout par la règle des états, voyage par la diffusion
  et le push-pull comme un changement d'état, et une réfutation le garde. Sur le fil, un
  `MemberRecord` porte après l'état un `short` (nombre d'attributs) puis les paires en UTF.
  `MemberInfo.attributes()` les expose ; `legio-server` y met `http.url`. Quatre clés sont réservées :
  `legio.cluster.policy` (état du cluster, hors des 32), `legio.cluster.reference` (membres de référence
  des calculs détachés, section 9, hors des 32), `legio.cluster.entry` (processus par lequel le membre est
  entré dans son cluster, section 5, hors des 32) et `legio.topology` (section 5, comptée dans les 32) ;
  `attributes()` ne les montre pas.
- **Tombes.** Un membre `DEAD` ou `LEFT` reste dans la liste 10 délais de suspicion, pour qu'une
  vieille nouvelle ne le ressuscite pas, puis il est oublié. Les autres membres l'oublient à peu
  près en même temps mais pas au même instant : la tombe oubliée reste donc retenue, hors de la
  liste, une rétention de plus, et une tombe qu'elle bat est ignorée au lieu de revenir comme une
  tombe neuve et de repartir vers les autres. Une nouvelle `ALIVE` ou `SUSPECT` passe comme pour
  un inconnu : un membre coupé pendant qu'on le déclarait mort n'a jamais su sa mort et doit pouvoir
  revenir.
- **Identité stable.** Un nœud garde son identifiant (uuid) entre deux redémarrages
  (`internal.node.NodeIdentity`) : fichier `node.id` dans `dataDir` (verrouillé pendant que le nœud
  tourne), ou par défaut dans le premier emplacement libre `~/.legio/<cluster>/node-<n>`, ou
  identifiant fixe `nodeId` (nom de pod de StatefulSet). `persistIdentity(false)` tire un nouvel
  identifiant à chaque démarrage (tests). Chaque processus a une **génération** : son heure de
  démarrage (`MemberRecord.generation`). L'ordre des nouvelles devient : génération, puis
  incarnation, puis état ; une génération plus récente remplace même `LEFT`. Un membre compté qui
  revient avec une génération plus récente a **redémarré** : il reste dans la vue (même uuid, mêmes
  partitions, aucun rééquilibrage), mais ce que tenait l'ancien processus est perdu ; les couches
  l'apprennent par `MembershipListener.memberRestarted` (le calcul replace ses tâches, les
  partitions oublient ce qu'il avait accusé réception). Un nœud qui entend parler d'une génération
  plus récente de lui-même (horloge revenue en arrière) prend celle-ci plus un. Avec
  `persistIdentity(false)`, un processus redémarré à la même adresse est un nouveau membre et
  l'ancien est déclaré mort (« une adresse, un membre »).

**La vue** (`ClusterView`) que voient les autres couches compte les membres `ALIVE` et `SUSPECT`,
triés par adresse puis identifiant. Un suspect garde ses partitions : une suspicion n'est pas une
panne, et retirer un nœud en pause GC déplacerait ses données pour rien ; une opération vers un
membre vraiment tombé échoue et se répète jusqu'à ce qu'il soit déclaré mort. Les membres « lite »
sont dans la vue et participent à la détection des pannes, mais pas au placement des données.

Il n'y a pas de version de vue commune au cluster : chaque nœud a sa propre suite de vues.
`ClusterView.id()` est un hachage des identifiants des membres : deux nœuds qui comptent les mêmes
membres ont le même `id`, ce qui suffit pour qu'une copie de migration désigne le placement pour
lequel elle a été calculée (avec les seuls membres de données). Il ne s'ordonne pas.

Deux nœuds peuvent avoir brièvement des listes différentes. Le reste de l'architecture le tolère :
chaque nœud calcule ses migrations depuis sa vue précédente, les copies se fusionnent par « dernière
écriture gagne », et les époques (étape 5) puis les réparations rattraperont les écarts.

Le temps, le hasard et les périodes sont injectés : l'horloge, le générateur aléatoire de la
`Machine` (rejouable avec une graine) et le `Scheduler`, sur lequel `SwimMembership` répète
`probe()` et `sync()`. Aucune méthode n'attend : les réponses arrivent en futures, et le verdict
d'un sondage tombe à la période suivante. Seuls le départ et le premier `start()` du nœud attendent,
par `Scheduler.await`.

## 5. Partitions : placement, primaire, époque

- Chaque clé tombe dans une des 271 partitions. Les copies d'une partition sont les `N` membres
  de données vivants les mieux classés par **rendezvous hashing** (`N = backupCount + 1`), ou, quand
  tous déclarent une topologie, répartis sur des hôtes et des zones différents (« Topologie »
  ci-dessous). Chaque nœud le calcule seul, sans échange.
- **Affinité.** La partition d'une clé ne dépend que de ses octets stockés :
  `PartitionTable.partitionOf` prend `AffinityFrame.placementHash`, le hachage de tous les octets
  (`Arrays.hashCode`), ou, pour une clé d'affinité, celui que porte son en-tête
  (`0x3D | hachage | ~hachage | clé`, `internal.serial.AffinityFrame`). L'API (`StoredKeys`) écrit
  cet en-tête pour une clé `AffinityKey` avec le hachage des octets de son affinité : une clé simple
  égale à l'affinité tombe dans la même partition, dans toute map. Chaque nœud (lite, copie qui
  fusionne une plage, tâche `KeyOwner`) retrouve donc la partition sans les classes de l'application,
  et aucun message ne change. Le complément rend l'en-tête reconnaissable parmi les octets de
  n'importe quel sérialiseur et les HMAC (2<sup>-40</sup> pour des octets aléatoires) ; 61 est un
  identifiant de type que `DefaultSerializer` n'écrit jamais. `LegioMap.partitionOf` / `ownerOf`
  donnent la partition et le primaire du moment d'une clé (`Maps.partitionOf`, qui passe par le chiffrement).
- Un **membre « lite »** (`Member.lite()`) est dans la liste des membres et calcule la même table,
  mais n'est jamais classé : il ne possède aucune partition et transmet chaque opération au
  primaire. Son arrivée ou son départ ne déplace donc aucune donnée. Sans membre de données, la table
  est vide et les opérations échouent au bout de `operationTimeout`.
- Le premier de la liste est le **primaire**. Il coordonne les écritures et les opérations atomiques
  de la partition.
- **Copies et états.** Sur chaque nœud, chaque partition a une copie dans un état
  (`ReplicaState`) : `SYNCING` (récupère ses données : reçoit les écritures, mais ne compte pas
  comme copie complète et, primaire, ne sert pas encore), `ACTIVE`, `LEAVING` (n'est plus
  propriétaire : transmet ses données avant de les abandonner), ou aucune.
- **Entrer.** À un changement de vue, un nœud qui devient propriétaire d'une partition, ou qui en
  devient le primaire, passe sa copie `SYNCING` et **tire** (`Pull`) la copie de chaque membre
  propriétaire dans sa table précédente ou nouvelle, l'un après l'autre, fusionnée entrée par entrée
  (dernière écriture gagne). La copie passe `ACTIVE` seulement quand chaque source a donné **toute**
  sa copie, ou a quitté la vue : **une copie n'est jamais `ACTIVE` avant d'avoir reçu ses données**,
  quelle que soit leur taille. Une opération sur un primaire `SYNCING` attend (au plus un
  `callTimeout`), puis l'appelant réessaie : un primaire ne sert qu'une copie active.
- **Relève du primaire.** Les membres peuvent installer la nouvelle table à des instants
  différents. Tant que la source est encore primaire et accepte des écritures, elle refuse
  d’ouvrir un transfert demandé par le nouveau primaire (`Pull.forPrimary`). Celui-ci
  réessaie en restant `SYNCING`. Il reçoit ainsi la dernière écriture de son prédécesseur
  même si ce dernier reste propriétaire comme sauvegarde et ne transmet donc aucun `HandOff`.
  Les autres transferts, dont ceux des sauvegardes, restent possibles. Le champ ajouté à la
  fin de `Pull` vaut faux en son absence. La protection demande que les deux membres soient à jour.
- **Store plein.** Les entrées que le store refuse pendant la synchronisation (plein ou en
  échec) ne la retiennent pas : la copie passe `ACTIVE` (primaire : elle réclame son époque) sans
  elles, et les note **manquantes** (clés par map, `PartitionService.lacks`). Une clé manquante est
  inconnue de cette copie : le primaire ne la sert pas (l'appelant réessaie), sauf `set` et
  `delete`, qui ne dépendent pas de la valeur d'avant et la rendent connue (la suppression pose sa
  marque même si la copie ne tenait pas la valeur) ; un parcours ou une requête sur une map à
  laquelle il en manque dans la partition attend aussi, de même que `size()`, `isEmpty()` et les
  vues de la map entière (`entrySet`, `keySet`, `values`, `page`) : le membre refuse le `Scan` au
  lieu de compter sans elles, ou répond la partition non servie à une page (`PageRequest`), et
  l'appelant redemande jusqu'à `operationTimeout`. Les autres clés et les autres maps de la
  partition sont servies : supprimer des fichiers (ou autre chose) reste possible, et libère la
  place. Une copie à laquelle il manque des entrées se déclare `SYNCING` (`copies()`) : elle ne
  compte pas comme copie, la redondance n'est pas `SAFE`. Elle retire ses sources encore dans la
  vue et les autres propriétaires (attente doublée jusqu'à 30 s) tant qu'il lui en manque ; ce
  qu'aucune source n'offre plus est perdu (avertissement) et n'est plus attendu. Dans une map à
  taille maximale, une entrée refusée est écartée comme une éviction, avec la version plus ancienne
  que la copie tenait. Un receveur de `HandOff` qui n'a pas tout pu stocker répond `Failure`,
  l'envoyeur garde sa copie et réessaie.
- **Primaire qui reste.** Quand un membre arrive (les copies qui sortent de la liste restent
  membres de la vue), un primaire dont la copie est `ACTIVE` et qui était déjà le premier de l'ancienne liste a servi
  toutes les écritures qu'elles détiennent : il ne repasse pas `SYNCING`. Il prend l'époque
  suivante comme une synchronisation qui finit (événements numérotés dans cette époque,
  `Handover.rewritten`), l'annonce (`Claim`) à ses copies sans attendre, et continue de servir.
  Exceptions : un nouveau membre qu'il connaissait déjà (retour d'une coupure, avec les écritures
  de l'autre côté), un membre qui servait dans un autre cluster (« Clusters qui se rencontrent »
  ci-dessous), ou n'importe quel nouveau membre quand les maps sont persistantes (il peut
  revenir avec les siennes) : il tire alors ces seules copies, en `SYNCING`. Quand une copie
  part parce que son membre a **quitté la vue** (mort, départ, coupure), la synchronisation
  habituelle s'applique : les copies restantes confirment la nouvelle époque avant que le primaire
  serve, ce qui écarte un ancien primaire isolé : ses `Backup` sont refusés (`STALE`), et une
  requête qu'il lit avec plus de `callTimeout` de retard n'est pas servie (section 6).
- **Clusters qui se rencontrent.** Un membre dont aucun *seed* ne répond démarre seul, sert, puis
  trouve les autres. Aucun des deux côtés n'a jamais vu l'autre, et chacun peut tenir des entrées que
  l'autre n'a pas. En rejoignant, chaque membre publie donc `legio.cluster.entry` (`EntryAttribute`) :
  le processus (identité et génération) d'un membre qui le précédait, ou le sien s'il a démarré seul.
  Quand un membre entre dans la vue, il arrive vide s'il n'a pas encore cet attribut ou s'il est entré
  par un processus de ce côté ; sinon il était en service ailleurs (`PartitionService.settleUnsure`).
  Chaque copie d'ici, primaire ou secours, que sa liste change ou non, tire alors celles de **tous** les
  membres de l'autre côté, en `SYNCING` : n'importe lequel peut tenir des entrées de la partition. Une
  lecture attend, elle ne répond pas « absent », et la copie ne compte pour `SAFE` qu'avec les entrées
  des deux côtés. Il en est de même au retour d'une coupure. Dans le doute (le membre d'entrée est mort
  depuis), la copie est tirée pour rien : seules les différences voyagent.
    - **Dans une vue qui ne change pas.** Un membre tué puis relancé sous la même identité avant d'être
      déclaré mort ne quitte jamais la vue des autres, et un membre dont la réponse d'admission s'est
      perdue y est compté alors qu'il démarre seul. C'est l'attribut publié par ce nouveau processus qui
      dit s'il a servi seul (`memberChanged`) ; un redémarrage ordinaire, entré par les autres, ne leur
      fait rien tirer. Si l'attribut nomme un processus dont les nouvelles ne sont pas arrivées
      (redémarrages en chaîne), la décision les attend.
    - **Le temps de la rencontre**, soit deux fois `suspicionTimeout`. Un membre entré par un membre de
      l'autre côté en vient aussi, et un nouveau propriétaire tire encore de tout ce côté. Un primaire venu
      de l'autre côté a pu écrire sans ses secours d'ici tant qu'il ne les comptait pas : quand il réclame
      l'époque (`Claim`), chaque secours tire sa copie une fois de plus.
    - **Un membre déclaré mort qui n'en sait rien** (figé plus longtemps que `suspicionTimeout`, ou coupé
      dans un seul sens) retrouve les autres sans que sa propre vue ait changé. Chaque réclamation ajoute 1 à
      l'époque : une copie `ACTIVE` qui en découvre une plus loin a été laissée de côté, et se
      resynchronise avant de servir (`PartitionService.catchUp`).
- **Transferts découpés** (`Transfers`, `CopyTransfers`). Une copie voyage par morceaux d'au plus
  1 Mio (une entrée plus grosse part seule). Le `Pull` du morceau 0 ouvre un transfert : la source
  prend alors les **versions** de sa copie (`forEachVersion` : aucun bloc de fichier lu, longueur
  et condensat tirés des références), sans les valeurs, et lit les valeurs de chaque morceau au
  moment de le composer (une entrée changée depuis part dans sa version courante, une entrée
  disparue est sautée) : un transfert ne tient jamais plus d'un morceau de valeurs, quelle que
  soit la taille de la partition, même de blocs sur disque. Les feuilles Merkle viennent des mêmes
  versions. Une source sert au plus 16 transferts à la fois (au-delà, `Failure` : le demandeur
  réessaie). Elle sert la copie morceau après morceau (`seq`), en ne gardant que les
  plages Merkle qui diffèrent des feuilles envoyées par le demandeur (`leaves` : rien ne revient de
  ce qu'une source précédente a déjà donné). Chaque morceau a son délai (`callTimeout / 2`) : un
  morceau en retard est redemandé (attente de 50 ms à 1 s), un transfert oublié par la source
  (redémarrage, ou inactif depuis `2 × callTimeout`) recommence ; le transfert dure tant que la
  synchronisation est la même et que la source est dans la vue. Au plus 32 transferts (tirés ou
  envoyés) à la fois par membre, les autres attendent leur tour. Un membre qui part abandonne ses
  tirages en cours, dont les tours vont aux copies qu'il remet. La fusion de chaque morceau
  s'exécute dans une tâche, jamais sur le fil qui lit la connexion.
- **Époque.** Chaque copie retient la plus grande époque vue pour sa partition ; tout message sur la
  partition (`Backup`, `Discard`, `Pull`, `Copy`, `HandOff`, `Claim`) porte celle de l'émetteur, et le
  receveur garde la plus grande. Une époque au-delà de 2^62 (`PartitionService.MAX_EPOCH`, que des changements de
  primaire réels n'atteignent jamais) ou une partition hors plage vient d'un pair fautif ou forgé :
  le message est refusé et journalisé, pour qu'aucune époque n'atteigne `Long.MAX_VALUE`. Un primaire qui termine sa synchronisation prend la plus grande
  époque vue plus un, et l'annonce aux autres copies (`Claim`) avant de servir (il attend leurs
  réponses, au plus `callTimeout / 2`) : un primaire suivant, qui tire ces copies, prend donc une
  époque plus grande encore, même si l'ancien n'a rien écrit entre-temps. L'époque augmente à chaque changement des copies, et c'est le primaire que
  la table commune désigne qui l'augmente. Pas d'élection : tous les nœuds qui ont la même vue
  calculent les mêmes propriétaires. La valeur de l'époque, elle, n'est pas une fonction de la vue :
  SWIM n'ordonne pas les vues, une époque calculée d'après la seule vue ne pourrait pas croître à
  chaque changement ; elle se propage donc avec les copies, comme une horloge de Lamport.
  Après une coupure, chaque côté a pris ses propres époques : un primaire `ACTIVE` qui apprend
  par une copie (`HandOff`, `Copy` fusionnée, `Pull` d'une copie de secours) une époque plus
  grande que celle où il numérote ses événements en prend une plus grande encore, sans quitter
  `ACTIVE` (comme un primaire qui reste). Sinon un abonné qui a suivi le primaire de l'autre côté
  prendrait pour toujours ses événements et ses réponses pour ceux d'un primaire antérieur (un
  near cache ne garderait plus rien de la partition).
- **Écriture d'une époque périmée.** Une copie de secours qui connaît une époque plus grande que
  celle d'un `Backup` répond `STALE` sans modifier la donnée, même si l'horodatage de l'écriture
  est plus récent. Le primaire périmé se resynchronise (tire les copies, prend une époque plus
  grande). La copie de secours passe aussi en `SYNCING` et demande la partition au primaire
  de sa table avant de compter à nouveau pour `SAFE`. L’écriture refusée peut en effet avoir été
  confirmée au client et n’exister que sur le primaire. Si la copie se synchronise déjà, elle
  redemande la partition après le transfert en cours, dont l’instantané a pu précéder cette
  écriture. Les copies échangées lors de la réconciliation restent fusionnées par horodatage.
  Un `Discard` (expiration, éviction) d'une époque périmée est ignoré.
- **Sortir.** Un nœud qui n'est plus propriétaire mais garde des données passe sa copie `LEAVING`
  et l'envoie (`HandOff`, par morceaux, après avoir demandé au receveur les feuilles Merkle de sa
  copie par un `Digest` : seules les plages qui diffèrent voyagent) à chaque propriétaire de sa table actuelle, à chaque changement de vue et
  chaque seconde, jusqu'à ce que chacun ait accusé réception de la copie telle qu'elle est
  maintenant (un compteur de versions par copie) ; alors seulement il l'abandonne. Un receveur
  n'accuse réception qu'une fois les données gardées : comme propriétaire, ou comme copie
  `LEAVING` qu'il transmettra à son tour. **Aucune copie n'est donc jamais abandonnée avant que les
  propriétaires d'une vue l'aient**, quel que soit l'ordre dans lequel les nœuds apprennent les vues.
  C'est ce qui corrige les pertes après le retour d'une coupure 2|3 (section 10). Les copies vides
  sont abandonnées sans transfert ; si le nœud a lui-même pris la partition et ne connaît pas
  d'époque plus récente que la sienne, il envoie d'abord au primaire un `HandOff` vide qui porte
  cette époque : c'est le seul à la connaître quand il a servi seul, d'un côté d'une coupure,
  une partition dont il ne tenait rien.
- **Redémarrage avec la même identité.** Le nœud repart vide, sauf ses blocs de fichiers sur disque
  (section 11) : toutes ses copies passent `SYNCING` et tirent celles des autres propriétaires ; les
  autres nœuds ne changent pas de vue et rien d'autre ne bouge. Un redémarrage n'est donc sûr qu'une fois les copies du nœud précédent
  redevenues `ACTIVE` (`info()` à `SAFE`).
- `info()` / `clusterInfo()` : chaque `PartitionInfo` donne l'époque et l'état des copies connues
  (`copies`, anciens détenteurs `LEAVING` compris) ; la redondance ne compte que les copies
  `ACTIVE` ; `migrations` liste les copies `SYNCING`.

### Mise à jour progressive
La sonde HTTP ouverte `/health/safe/{secondes}` exige un rapport `clusterInfo()` complet à SAFE. Les requêtes simultanées partagent la collecte en vol. Le StatefulSet démarre en parallèle avec DNS des pods non prêts et attend la disponibilité du pod remplacé avant de poursuivre. Le hook preStop vérifie à nouveau les copies avant SIGTERM, dans la limite de la période de grâce. Une expiration renvoie 503 et ne peut pas annuler un arrêt déjà demandé.

### Observation d’une clé

L’onglet [Flux](guides/observatory-flux.fr.md) sépare deux mesures. `LinkProbe`
lit les compteurs d’une connexion TCP. `KeyProbe` interroge le primaire et les secours
désignés par la table locale (messages 28 et 29). Il envoie le nom de la map et la clé
sérialisée, jamais la valeur. Chaque destinataire vérifie sa génération et son rôle
dans le placement avant de renouveler le suivi. `KeyMeter` compte les opérations traitées
par `MapService` et les messages de réplication acceptés. En l’absence de suivi, il parcourt
un tableau vide, sans verrou ni allocation. Le navigateur calcule les écarts sur deux
relevés du même membre, de la même génération et de la même série.

### Écritures du transport TCP
Chaque connexion a deux threads de plateforme, un lecteur et un écrivain. Les requêtes sont traitées sur des threads virtuels. Sous Windows, les lectures et écritures restent sur les threads de plateforme car une lecture et une écriture simultanées sur des threads virtuels peuvent perdre un réveil du poller du JDK et bloquer la connexion.

Sous Linux sans TLS, un thread virtuel supplémentaire écrit les trames isolées pour réduire la latence des allers-retours. Dès que plusieurs trames attendent ensemble, le thread de plateforme prend le relais. Il conserve la main jusqu'à 16 lots consécutifs d'une seule trame pour éviter les changements répétés pendant une rafale. Ce seuil est interne. Le transfert s'effectue entre deux lots sous le verrou de la file. Un seul thread à la fois accède au flux. Une fois la fermeture demandée, le dernier écrivain actif vide seul la file.

Les appelants déposent leurs trames dans la file de `FrameWriter`. L'écrivain actif la vide dans un tampon de 64 Kio et appelle `flush` dès qu'aucune trame n'attend. Les trames arrivées pendant une écriture partagent donc le prochain envoi. La file accepte au plus 1 Mio, ou une seule trame plus grosse. Au-delà, l'appelant attend que de la place se libère. Une requête vers un pair déjà connecté ne crée qu'un minuteur.

Une écriture qui n'avance plus pendant `Settings.writeTimeout` (le `callTimeout` du nœud) ferme la connexion : ses requêtes en cours échouent, les appelants en attente sont libérés, et l'appel suivant ouvre une autre connexion. Le délai court depuis le dernier morceau de 128 Kio accepté par la socket, pas depuis le début de la trame : un gros message sur un lien lent mais vivant n'est pas coupé. La socket TCP se ferme avant la socket TLS, dont la fermeture attendrait l'écriture bloquée. À l'arrêt, `close()` laisse partir les trames déjà déposées, une seconde au plus.

### Départ d'un membre et liaisons TCP
Fermer une liaison perd ce qui y circule : une requête pas encore lue, ou une réponse pas encore reçue. L'appelant ne peut pas distinguer les deux et lève `UnknownOutcomeException`. C'est donc le côté qui envoie les requêtes qui ferme, après sa dernière réponse. `Node.shutdown` suit cet ordre :

1. Le membre transmet ses partitions. Une opération qui attendait chez lui la fin d'une synchronisation répond « pas primaire » aussitôt (`PartitionService.awaitReady`).
2. Il ferme son port d'écoute (`TcpTransport.stopAccepting`), puis annonce `LEFT`.
3. Chaque pair qui apprend `LEFT` lâche sa liaison (`DepartureLinks`, `release`) : elle ne prend plus de requête et se ferme une fois toutes ses réponses reçues. Une requête tardive tente une nouvelle connexion, refusée : `ConnectException`, donc certainement pas envoyée.
4. Le membre refuse les nouvelles requêtes (`NODE_STOPPED`) et attend (`drain`) que ses requêtes servies aient répondu, que les siennes aient leur réponse et que les pairs aient fermé. Puis il ferme tout.

L'attente dure au plus `callTimeout` : au-delà, tous les appelants ont abandonné. Rien ne change sur le réseau. Un pair d'une version antérieure ne lâche pas sa liaison : le membre la sert encore 500 ms (`GRACE`), le temps qu'arrivent les requêtes parties avant l'annonce. `Node.crash` ne fait rien de tout cela. Un transport fourni par l'application (`transportFactory`) non plus : il se ferme directement. Tests : `ShutdownAnswerTest`, `TcpTransportTest`, `MapRetrySimulationTest`.

### Protocole du cluster
`ClusterProtocol.NUMBER` numérote ce que les membres se disent : les messages avec leurs champs et leurs codes, les commandes CP, et leur sens. Le hello TCP le porte dans son premier octet après `LGIO`. **Les deux côtés doivent avoir le même numéro.** Sinon la connexion se ferme avant tout message, et chaque côté journalise un avertissement.

| Situation | Effet |
| --- | --- |
| Un membre démarre et l'une de ses adresses parle un autre numéro | Il s'arrête, sans prendre de partition ni de rôle CP. L'erreur nomme les deux versions et la page de mise à jour. Seule exception : un membre de sa version lui a déjà répondu, et il rejoint celui-là |
| Un membre d'un autre numéro appelle un membre en marche | Refusé. Il ne figure dans aucune liste de membres |
| Deux groupes de versions différentes se retrouvent après une coupure | Chacun reste de son côté, avec ses données |

- **Quand l'augmenter.** D'un, une fois par version publiée, dès qu'un message, un champ, un code ou une commande CP change ou s'ajoute, même à la fin d'un message. Deux versions qui gardent le même numéro peuvent partager un cluster et se remplacer un membre à la fois.
- **La 0.9.0.** Cet octet y nommait le format des trames : elle envoie 1 et accepte 1 ou 2. Elle refuse donc d'elle-même 3 et au-delà, et la version actuelle refuse 1. Un membre 0.9.0 refusé ne s'arrête pas : il forme un cluster seul, en `AT_RISK` dès qu'une copie de secours est demandée. Rien dans ce que reçoit la 0.9.0 ne peut l'en empêcher.
- **Transport fourni par l'application.** Il doit refuser lui-même l'autre version, `ClusterProtocol` n'étant porté que par le transport TCP.
- **Octets en trop.** `Messenger` refuse un message qu'il n'a pas lu jusqu'au bout : un champ inconnu n'est jamais ignoré ni pris pour un autre. `Wire.appended` lit un champ absent, l'inverse n'existe pas.

Tests : `OtherVersionTest` (sockets réelles, octets de la 0.9.0), `OtherVersionSimulationTest`, `ProtocolTest`, et des processus réels dans `scripts/qualification/upgrade`.

### Versions du transport TCP
Le bit 2 des drapeaux du hello annonce la prise en charge des trames de version 2. La réponse choisit le format commun pour toute la connexion, sans nouvel essai. Après la longueur, l’identifiant et le type de trame, chaque requête et réponse en format 2 porte un octet de version contrôlé avant le contenu. Le format 1 reste strictement identique, version implicite par connexion.

### Formats et versions
Utiliser une seule version de Legio par cluster : le [protocole du cluster](#protocole-du-cluster) refuse les autres.
Il ne dit rien des volumes sur disque.
Pour les maps persistantes, un changement de format
passe par une [sauvegarde](guides/persistence.fr.md) et une restauration sur une cible vide. Conserver les volumes originaux
pour un éventuel retour en arrière.

`MessageFormatsTest` vérifie que chaque message se relit jusqu’à son dernier octet, et l’unicité des codes de type.

### Topologie
Un membre déclare où il tourne (`LegioConfig.topology()` : zone, baie, hôte ; `LEGIO_ZONE`,
`LEGIO_RACK`, `LEGIO_HOST`). `SwimMembership` la publie dès sa construction dans l'attribut réservé
`legio.topology` (les trois noms séparés par U+001F, que `Topology` interdit), donc dans le premier
record que les autres reçoivent : la topologie arrive avec le membre, avant le changement de vue
qu'il provoque. `PartitionService` garde la topologie de chaque membre (`memberChanged`), celle des
membres réservés comprise, et refait la table si celle d'un membre placé change (au retour `ACTIVE`
si le cluster est gelé).

`PartitionTable.of` reste une fonction de la liste des membres, des réservations et des
topologies : chaque membre calcule la même table, sans échange.

- Le **primaire** est toujours le premier du classement par rendezvous hashing, comme sans topologie.
- Chaque **copie de secours** suivante est le mieux classé des membres restants qui partagent le
  moins de copies déjà choisies, comparés par hôte, puis baie, puis zone (trois compteurs
  lexicographiques). Les niveaux s'emboîtent : même baie seulement dans la même zone, même hôte
  seulement dans la même baie ; un hôte non déclaré est propre au membre, une zone ou une baie non
  déclarée ne se partage avec personne. Ce choix glouton atteint le maximum de zones, de baies et
  d'hôtes distincts possible pour chaque partition.
- Une topologie uniforme (une zone, hôtes distincts) laisse tous les compteurs égaux : la table est
  celle du classement seul. Sans topologie, le code est celui d'avant (`PartitionTableTest` le
  compare à une réécriture indépendante de l'ancien calcul).
- **Tous ou personne** : si un membre de données ne déclare pas de topologie, elle est ignorée et
  `PlacementInfo.undeclared()` le nomme.
- **Dégradé** : une partition dont deux copies partagent un hôte, ou une baie ou une zone quand les
  membres en ont plusieurs, est comptée dans `PlacementInfo.degradedPartitions()` (moins de zones
  ou d'hôtes que de copies). `PartitionService` logue un avertissement quand le placement devient
  dégradé ou ignore la topologie, et une information quand il redevient complet.

L'arrivée d'un septième membre dans trois zones de deux hôtes déplace en moyenne 70 copies avec la
topologie contre 78 sans (271 partitions, une copie de secours, 200 tirages d'identifiants) ; la perte
d'une zone n'emporte aucune partition, contre 17,6 en moyenne sans topologie. `affinity` ne change
que le passage clé → partition, la topologie que le passage partition → membres : les deux se
composent, et `LegioMap.ownerOf` reste le primaire de la table.

### Réservation des partitions
Avec `baselineDelay`, chaque observateur garde les UUID absents dans le classement puis les retire des copies disponibles après sélection. La première copie restante sert. Sans copie disponible, la partition attend le retour ou la fin du délai. Les transitions SYNCING et les époques restent celles du changement de propriétaires. Le retour SWIM annule la réservation locale, même si le port change. Le délai démarre à la disparition de la vue locale. Un nouveau membre ou un observateur redémarré ne connaît pas les réservations antérieures. Prévoir au moins une sauvegarde et redémarrer un seul membre à la fois.

### État du cluster
`setClusterState` incrémente un compteur logique. Chaque membre republie le maximum (compteur, priorité PASSIVE > FROZEN > ACTIVE) dans un attribut SWIM réservé. Le maximum est commutatif et idempotent, sans horloge partagée ni chef. Un départ après diffusion conserve la décision. Après arrêt total, démarrage ACTIVE. Une coupure permet des décisions concurrentes. Vérifier `clusterState()` sur chaque membre avant intervention.
Une expiration de réservation pendant le gel est prise en compte à la reprise, sans réaffectation intermédiaire. FROZEN conserve la table installée et suspend les transferts de placement : aucun membre ne prend une nouvelle copie. Un départ volontaire envoie encore ses copies aux répliques de la table installée ; une partition sans autre réplique part avec le membre. Les copies LEAVING reprennent leur transfert au retour ACTIVE. Les nouveaux membres attendent ACTIVE pour installer leur table. Un primaire absent reste indisponible. PASSIVE ajoute le refus des mutations applicatives côté appelant et propriétaire. La réplication, les expirations et les réparations restent internes.

## 6. Chemin d'une écriture

```
application ──put(k,v)──► nœud local
                              │ partition = hash(k) ; primaire = replicas(p).primary
                              ▼
                          primaire (ou lui-même)
                              │ 1. MapOperation.apply(entrée actuelle, horloge HLC)
                              │ 2. stocke localement
                              │ 3. envoie la nouvelle version aux N-1 copies
                              │ 4. attend W-1 accusés selon Consistency (ONE : aucun)
                              ▼
                          réponse à l'application
```

- Une copie injoignable ne bloque pas l'écriture si `W` est atteint ; le primaire garde un **indice**
  (*hinted handoff*) et lui remettra l'écriture à son retour.
- Sans niveau explicite, le primaire attend l'accusé de chaque copie, mais **au plus
  `callTimeout / 2`** : il répond avant que l'appelant n'abandonne. Une copie figée (pause GC) ou
  pas encore déclarée morte reçoit l'écriture plus tard, à sa réponse ou par un indice. Avec un niveau
  explicite, il attend les `W - 1` accusés jusqu'à `callTimeout`.
- **Une opération s'applique au plus une fois.** L'appelant ne renvoie une requête que s'il sait
  que le primaire ne l'a pas exécutée : réponse `NOT_PRIMARY` (pas ou plus primaire), ou
  `Undelivered` (le transport n'a pas pu ouvrir de connexion, `ConnectException`, ou le membre
  s'arrêtait). Un primaire tombé avant l'envoi est donc remplacé sans erreur. Après une
  réponse perdue (délai `callTimeout` écoulé, connexion coupée après l'envoi), seules les opérations
  **répétables** repartent : les lectures et `Set`, dont personne ne lit la réponse
  (`MapOperation.repeatable`). Les autres (`Put`, `PutIfAbsent`, `Replace`, `ReplaceIf`, `Remove`,
  `RemoveIf`, `Delete`, `Process`) lèvent `UnknownOutcomeException` : une seconde tentative répondrait
  d'après l'entrée que la première a écrite (`putIfAbsent` qui rend sa propre valeur, `merge` ou
  traitement compté deux fois). Le code interne qui ignore la réponse écrit par `Set`.
- Les **lectures** vont au primaire (`ONE`) ou à `R` copies (`QUORUM`, `ALL`). Si des copies
  divergent, la lecture renvoie la plus récente ou le résultat du résolveur configuré. Le primaire
  lance la correction des copies divergentes (*read repair*). Si le résolveur préfère une valeur
  plus ancienne, le message `ReadRepair` (38) identifie la version observée sur la copie concernée.
  Sous le verrou de partition, celle-ci vérifie son rôle, le primaire, l'époque, la date HLC,
  l'auteur et la présence d'une marque de suppression avant de rejouer le résolveur. Une écriture
  intervenue entre la lecture et la réparation reste donc en place. Une réparation conditionnelle
  perdue attend une nouvelle lecture ou le prochain échange d'anti-entropie.
- **`AVAILABLE`** exige l'accusé de chaque copie de la table du moment (une seule sur un nœud seul).
  S'il en manque, le primaire répond `Unavailable` : copies exigées et confirmées, écriture appliquée
  ou non, raison donnée par une copie qui refuse. Un refus remonte tout de suite. Sinon l'appelant
  recommence jusqu'à `operationTimeout` si rien n'est appliqué ou si l'opération est un `Set` : un
  nœud tombé quitte la table, et les copies restantes suffisent alors.
- À niveau explicite, une écriture conserve l'horodatage HLC de son départ pendant les
  redirections. Sans niveau, chaque tentative porte sa propre date (`MapRequest.sentAt`).
  Chaque requête groupée d'écriture aussi (`BatchRequest.issuedAt`), avec ou sans niveau : les clés
  qu'elle renvoie n'ont jamais été exécutées, et un long lot n'est donc pas en retard dès son départ.
  Une requête reçue après `callTimeout` en présence d'une version plus récente est écartée
  sous verrou (`Superseded`). Avant de la servir, le primaire envoie un `Probe` à ses copies de
  secours, à son époque, et fusionne les versions qu'elles donnent : sa propre copie ne connaît
  pas les écritures prises par un nouveau primaire pendant qu'il était figé. Si aucune copie ne
  répond `ACCEPTED` (toutes `STALE`, absentes ou muettes), il répond `NOT_PRIMARY` sans rien
  écrire ; une réponse `STALE` lance aussi sa resynchronisation. C'est ce qui empêche un membre
  déclaré mort puis réveillé d'appliquer les requêtes restées dans ses connexions : datées de son
  horloge du moment, elles l'emporteraient à la fusion par horodatage sur les écritures confirmées
  entre-temps. À elle seule, la date d'une valeur ne prouve pas qu'une écriture
  a eu lieu.
- **Réveil après un arrêt** (`PauseFence`). Les requêtes qu'un membre reçoit lui-même (son API,
  une requête HTTP) ne portent pas de date d'arrivée : lues au réveil d'un arrêt, elles seraient
  datées du réveil, comme un `clear` ou un chargement depuis le store, et l'emporteraient sur les
  écritures confirmées entre-temps. Une minuterie relève l'horloge monotone tous les quarts de
  `callTimeout`, et au moins toutes les 250 ms. Si son relevé précédent a `callTimeout` ou plus, ou si une
  opération constate un tel écart avant qu'elle ne repasse, le membre n'écrit rien jusqu'à
  `callTimeout` après : `MapService.route` et `batch` refusent les écritures et les lectures d'une
  map à store (`LegioException`), `clear` est refusé sans nouvel essai, et comme primaire il
  répond `NOT_PRIMARY` à ces opérations et refuse un `Scan` de `clear`. Les lectures simples
  continuent. Ce mécanisme couvre aussi `backupCount` à 0. Un membre seul dans sa vue n'est pas
  concerné. La minuterie tourne sur un fil virtuel, comme les requêtes : des tâches de calcul qui
  occupent tous les fils porteurs la retardent autant que les requêtes restées en attente, que le
  membre applique ensuite ; SWIM, retardé de même, le déclare d'ailleurs mort. Un fil de plateforme
  ne verrait pas ce retard. Coût sur le chemin normal : au point d'entrée, trois lectures volatiles et
  deux comparaisons, sur la lecture d'horloge que l'opération fait déjà ; comme primaire d'une
  écriture, une lecture d'horloge quand le membre n'est pas seul dans sa vue.
  Tests : `PauseFenceTest`, `MapRetrySimulationTest`. Deux émetteurs ont des compteurs logiques indépendants.
- **Reçus d'écriture.** Un `set` distant sans niveau (et chaque clé d'un `putAll`) porte son
  émetteur (`Writer` : UUID et génération SWIM du processus) et la date HLC de sa tentative ;
  une relance porte aussi la date de la tentative restée sans réponse (`resentSince`). L'émetteur
  et cette date nomment l'écriture : une horloge HLC ne donne jamais deux fois la même date dans
  un processus, et une nouvelle génération sépare deux processus du même UUID. Le primaire cherche
  le nom sous le verrou de la partition (`WriteReceipts`, un registre par partition) : déjà
  appliquée, la tentative répond le drapeau de la première et n'écrit rien, même après un
  remplacement, une suppression ou `clear` ; sinon il l'applique et enregistre le reçu
  (`WriteReceipt`), qu'il joint à la copie envoyée aux sauvegardes (`Backup`). Chaque sauvegarde
  l'enregistre en prenant la copie. Une copie de partition donnée à un autre membre (migration,
  remise, synchronisation) emporte le registre (`Handover` par partition) ; le receveur l'ajoute au
  sien (illisible, il est écarté et le receveur ne se fie plus à aucune absence antérieure, comme
  une copie relue du disque). Une sauvegarde promue primaire connaît donc les écritures que son prédécesseur lui a
  copiées, et le primaire n'a pas à être celui de la première tentative : un membre redémarré
  sous le même UUID sert une première tentative sans condition.
- Le registre est borné : 1 024 écritures et 64 Kio de clés de lots par partition (en plus des
  clés de l'écriture la plus récente, 1 Mio au plus par écriture), chacune gardée
  2 × `operationTimeout` + `callTimeout` au plus, plus longtemps qu'un appelant ne relance. Une
  écriture oubliée laisse une borne par émetteur (256 émetteurs, puis une borne commune) : une
  tentative de cet émetteur datée avant la borne et absente du registre est **inconnue**. Une
  copie relue du disque au démarrage ne sait rien des écritures d'avant (`knownSince`) : une
  relance commencée avant est inconnue, jusqu'à ce qu'elle reçoive le registre d'une autre copie
  (la réunion de deux registres sait tout depuis le plus ancien des deux moments). Inconnue, la
  tentative n'écrit rien (`Superseded`) et l'appelant lève `UnknownOutcomeException`. Une première
  tentative n'est jamais inconnue pour cette raison : rien n'a pu tourner avant elle, et une
  tentative en retard ne traverse pas le redémarrage de son destinataire (sa connexion meurt avec
  lui). Les envois locaux n'enregistrent rien, sauf une relance d'un envoi distant.
- Limites : les reçus ne sont pas persistés ; une sauvegarde remise à niveau par un indice, la
  réparation à la lecture ou l'anti-entropie reçoit la valeur sans le reçu ; si toutes les copies
  qui l'avaient disparaissent, la relance est réappliquée. Une écriture perdue avec ses copies est
  alors réécrite, ce qui est voulu, mais une écriture faite entre-temps sur la foi de la valeur
  perdue peut être remplacée. `Delete`, `put`, `remove` et les autres opérations ne portent pas de
  reçu : ils lèvent `UnknownOutcomeException` après une réponse perdue. Seul un lot de `Delete`,
  que le cœur emploie pour ses nettoyages (résultats de datasets, cache, états de flux), est encore
  renvoyé sans reçu : une relance peut alors supprimer une valeur écrite entre-temps.
- Le seuil se calcule sur `backupCount + 1`. Une sonde de lecture compte seulement une copie
  active à une époque compatible. Le primaire vérifie à nouveau sa table et son époque sous verrou
  après les réponses. À version identique la suppression gagne. Les réparations sont asynchrones.
- Un indice mémorise le destinataire, la partition, la map et la clé. Les tentatives successives
  sont regroupées et le primaire relit la version courante sous verrou. Toutes les secondes,
  il réessaie jusqu’à 4 096 indices. Un primaire garde au plus 65 536 indices : au-delà, l'écriture
  manquée est laissée à la réconciliation périodique (anti-entropie), avec un avertissement, sans
  rien perdre (le primaire la détient). Les changements de propriétaire passent par la migration.
  Une clé évincée ou une pierre tombale purgée ne peut plus être rejouée.
- **Opérations atomiques** (`putIfAbsent`, `replace`, `compute`) : toujours sur le primaire, qui les
  sérialise. Elles sont atomiques tant que le primaire est unique, et jamais rejouées par
  l'appelant (voir plus haut) : `compute` et `merge`, boucles de `get` et `replace`, lèvent
  `UnknownOutcomeException` au lieu de compter deux fois. Pendant une coupure réseau,
  chaque côté a son primaire : la réconciliation garde alors la dernière écriture. Pour une
  garantie stricte même en cas de coupure, utilisez le mode CP (section 15).
- **Opérations asynchrones.** `MapService.Route` et `Batch` coupent une tentative en deux : `send` envoie, `receive`
  lit la réponse et décide d’une reprise. L’appel synchrone les enchaîne en attendant (`waitFor`). L’appel
  asynchrone rend son thread entre les deux (`advance`) : la réponse lance un thread virtuel, qui termine le futur. Les
  règles de reprise n’existent donc qu’une fois. `AsyncCalls` borne les opérations en cours d’un membre. Côté
  Nuntius, `AsyncRequests` garde la même borne et n’envoie que 64 requêtes à la fois.

### Traitements sur le primaire (entry processors)

`LegioMap.executeOnKey(k, processor)` envoie au primaire l'opération `MapOperation.Process`, qui
porte le traitement **en octets** (sérialisation Java, comme une tâche du `ClusterExecutor`) par le
même `MapRequest` qu'un `put` : un aller-retour. La couche de données ne connaît pas Java : le
primaire demande au runtime `Maps.Processors`, installé par le cœur (`JavaEntryProcessors`), de **préparer** le traitement hors verrou (désérialisation, et
classes de l'application pour un traitement déployé par `Applications.processor`), puis l'exécute
**sous le verrou de partition**, à la place de `apply`, sur la valeur vivante (une entrée expirée
est vue absente). Ce qu'il écrit devient une version datée par le primaire, stockée puis copiée aux
sauvegardes par `Backup` avec l'époque du primaire, comme toute écriture : les copies reçoivent la
valeur, jamais le code. Le niveau de cohérence s'applique tel quel (sonde des copies avant,
accusés après). Une exception du traitement n'écrit rien : elle revient sérialisée, drapeau faux.
Le traitement choisit la durée de vie de ce qu'il écrit : `Entry.setValue(valeur, ttl)` la porte
dans `Maps.Processed.ttl` jusqu'à la version datée, comme `replace(clé, ancienne, nouvelle, ttl)`
la porte dans `ReplaceIf` ; `setValue(valeur)` garde celle de la map.

`executeOnKeys` et `executeOnEntries` passent par `BatchRequest` (65) / `BatchResponse` (69) : les
clés sont regroupées par partition (`Slice`), les partitions par primaire, une requête par membre.
Le membre prépare le traitement une fois, puis exécute chaque clé comme une opération mono-clé.
Pour toute la map, il lit sous verrou les clés vivantes de chaque partition qu'il sert, et saute une
clé disparue avant son tour. Une partition qu'il ne sert pas, ou le reste d'une partition perdue en
route, revient dans `retry` ; l'appelant la renvoie au primaire du moment. Le membre s'arrête aussi
après un quart de `callTimeout` (`BATCH_SHARE`) : le reste de la partition en cours (clés explicites,
`liveOnly` gardé) et les tranches suivantes reviennent dans `retry`, et l'appelant les renvoie
aussitôt. Sans niveau, les sauvegardes des clés partent sans attente une à une et le membre les
attend ensemble avant de répondre, au plus `callTimeout / 2` comme pour une écriture seule. La
réponse part donc avant que l'appelant n'abandonne, quelle que soit la taille du lot ; l'appelant
abandonne après `operationTimeout` sans progrès. Un membre qui a reçu ses tranches et ne répond pas
a pu les exécuter : l'appelant ne les renvoie que pour une opération idempotente
(`MapOperation.idempotent` : lectures, `Set`, `Delete`) sans niveau, sinon il lève
`UnknownOutcomeException`. Une tranche non partie (`Undelivered`) est renvoyée. Un traitement s'exécute sous
verrou : il ne doit ni attendre ni appeler le cluster. Une map chiffrée le refuse avant tout envoi
(`EncryptedMaps`), comme le calcul.

**Entrées qui vérifient un prédicat.** `removeAll(prédicat)` et `executeOnEntries(traitement, prédicat)`
ont leurs propres messages, `MatchRequest` (120) / `MatchResponse` (121), et leur classe,
`MatchingEntries` : une requête par membre, avec pour chaque partition la dernière clé traitée
(`PageStart`). Le prédicat voyage sérialisé ; le cœur installe `JavaSelections`, qui le décode une fois par
requête sous le filtre de classes du nœud. Le primaire prend sous verrou les 10 000 plus petites clés
après le curseur, parmi les candidates de l'index (`QueryStore.plan`) ou toutes, lit leurs valeurs par
morceaux de 1 Mio, teste le prédicat **hors verrou**, puis exécute celles qui conviennent comme une
opération mono-clé `liveOnly`. Le prédicat est **testé de nouveau sous le verrou**, après la réconciliation
des copies pour `QUORUM` et `ALL` : c'est ce test qui décide. L'ordre des octets des clés ne dépend pas du
membre : après une migration, le nouveau primaire reprend après la dernière clé traitée par l'ancien, donc
une entrée n'est ni traitée deux fois ni oubliée. Le membre répond après un quart de `callTimeout` ou 1 Mio de
résultats, sans jamais renvoyer les clés restantes. Contrairement à un lot, une requête sans réponse n'est pas
renvoyée, même pour une suppression, dont le compte serait faux ; dès qu'une entrée a pu changer, tout arrêt
devient une `UnknownOutcomeException`.

### Parcours par pages et écritures en lot

**Pages.** `Maps.page(map, curseur, limite)` lit une map dans un ordre fixe : partition, puis octets
de la clé stockée (`Arrays.compareUnsigned`). Le curseur (`Maps.Cursor`) est une partition et la
dernière clé lue, ou aucune pour le début de la partition. L'appelant demande une **fenêtre** de
partitions à partir du curseur : un `PageRequest` (85) par primaire, avec le début de chacune de
ses partitions de la fenêtre et la limite. Le primaire prend les clés suivantes dans l'ordre que tient
`KeyOrders` (voir ci-dessous), lit leurs valeurs et les renvoie dans un `PartitionPage`, marqué complet
s'il n'en reste pas d'autres ; il s'arrête à la limite ou à 4 Mio de clés et valeurs (`PageResponse`, 86). Une partition qu'il ne sert pas (ou à
laquelle il manque des clés de la map, voir [Maps persistantes](#maps-persistantes)) revient non
servie. L'appelant garde les partitions lues **en tête, dans l'ordre**, jusqu'à la première non
lue ou lue en partie, coupe à la limite et en déduit le curseur suivant ; il redemande la
partition manquante au primaire du moment. La première fenêtre est dimensionnée d'après la densité
de la map dans les copies que tient le membre appelant (une partition s'il n'en tient aucune), les
suivantes d'après les entrées vues : les membres lisent à peu près la limite en tout, pas la limite
chacun. Comme les clés sont uniques et l'ordre fixe, une entrée présente pendant tout le parcours
est lue une fois, même si sa partition change de primaire entre deux pages. Une lecture se
répète sans risque : un membre qui ne répond pas voit simplement ses partitions redemandées.
`LegioMap` en tire `page`/`describePage` (version, nom de map, partition et clé en Base64 URL).
Un curseur ancien ou celui d’une autre map est refusé. Il faut reprendre à la première page.
La map fournit aussi ses vues `entrySet`, `keySet`, `values`, dont l'itérateur lit des pages croissantes (100, puis ×4
jusqu'à 10 000). `entries(map)`, qui rend toute la map, passe par les requêtes (`QueryRequest`) ; `Scan`
sert à `size` et au vidage des maps persistantes et réservées.

**Vidage d’une map applicative non persistante.** Chaque primaire traite la demande `Destroy`
existante et réplique une marque de suppression par partition dans `Floors.MAP`, même si la
partition est vide. L’appel attend la confirmation des copies actuelles. Il conserve les compteurs
de la map. Tant que la marque existe, une sauvegarde tardive, un transfert, une récupération ou
une réparation ne peut rétablir une entrée de même date ou plus ancienne. L’écriture suivante
prend une date ultérieure. Le store parcourt les versions par pages de 1 000, sans charger
les valeurs. Une copie sans écriture plus récente retire la map en bloc. Une copie ayant reçu des
écritures plus récentes ne retire que les anciennes clés.

**Ordre des clés.** Un store ne range pas ses clés : trouver les suivantes demanderait de parcourir toute
la map à chaque page. La première lecture d'une map dans une partition range donc ses clés vivantes
(`KeyOrders`, un arbre par map et partition lues), par morceaux de 1 000 entrées entre lesquels elle rend
le verrou de la partition ; les pages suivantes ne lisent que leurs clés. `TrackedStore`, par où passe tout
changement de la partition, tient cet ordre à jour tant qu'il existe : il reste exact quel que soit le
lecteur, et un curseur ne désigne toujours qu'une clé. À la fin du parcours, son nombre de clés est comparé à
`liveCount` : un store qui a déplacé des entrées entre deux morceaux (index hors tas qui grandit) est
parcouru de nouveau. L'ordre est libéré quand un lecteur atteint la fin de la partition, après 10 s sans
lecture, ou quand la map est vidée ou la copie abandonnée. Il coûte environ 40 octets de tas par clé, plus
la clé pour une map hors tas, et un ajout dans l'arbre par écriture ; une map que personne ne parcourt ne
paie qu'un test par écriture. Un index trié permanent coûterait ces 40 octets et cet ajout à toutes les maps.
`removeAll(prédicat)` et `executeOnEntries` sans index, et le chargement d'une map suivie, avancent dans le même ordre.

**`putAll`.** `Maps.setAll` regroupe les entrées par partition, puis par primaire, en envois d'au plus
`Messenger.PIECE_BYTES` (1 Mio) de clés et de valeurs : le `BatchRequest` d'un `Set`, dont chaque `Slice` porte la valeur de
chacune de ses clés (`values`, refusé pour une autre opération). Le membre exécute chaque clé
comme un `set` seul, mais par groupes d'une partition (`MapService.BatchRun.group`, `GROUP_KEYS` = 1 024 clés
au plus) : le verrou de la partition est pris une fois, le journal forcé une fois (`inBatch`), puis le groupe part vers
chaque copie en un message `Backups`, que la copie applique et force de même. Les copies de tous les groupes sont
attendues ensemble à la fin, avec ou sans niveau. Une clé du groupe n'est confirmée que si tout le groupe est sur le
disque du nombre de copies demandé. Si le `fsync` du groupe échoue, aucune ne l'est, mais leurs valeurs et leurs
reçus restent en mémoire : le résultat est incertain. Un écouteur peut recevoir l'événement avant le `fsync`.
Une map devant une base et une requête lue avec `callTimeout` de retard restent clé par clé, car elles appellent la
base ou les copies pendant l'écriture. En cas de réponse perdue sans niveau explicite, seules les clés de
la requête concernée sont renvoyées avec la date de cette requête (`resentSince`) et l'émetteur
(`Writer`). Le reçu d'une clé de lot inclut ses octets sérialisés : le primaire a pu n'exécuter
qu'une partie de la requête. Les clés d'une même écriture forment une entrée du registre, jamais
oubliée au profit d'elle-même. Les autres morceaux du lot et les clés renvoyées sans exécution
gardent leur historique propre. Si une clé est incertaine, ou avec
un niveau explicite dès la perte d'une réponse, le lot lève `UnknownOutcomeException`.
`legio-crypto` scelle chaque valeur et protège les clés selon la configuration.
`legio-nearcache` invalide les clés stockées avant et après le lot, même si sa réponse est perdue.

### Requêtes

Les méthodes `LegioMap.values/keySet/entrySet(prédicat)`, `project` et `aggregate`
délèguent à l’unique fournisseur `MapQueries` de [`legio-query`](../legio-query/README.fr.md).
`QueryClient` construit un `QuerySpec` et assemble les réponses, y compris les
accumulations partielles. Le cœur sérialise la demande et la transporte par
`Maps.query`. Sur le primaire, `TaskCodec` la décode avec le filtre du membre.
Le module prépare un plan par message et l’évalue hors verrou sur les entrées
validées par le cœur. Le même transport sert à lire les entrées brutes sans
charger le fournisseur. Les index configurés au démarrage exigent le module.

- **Appelant** (`internal.data.MapQueries`). Il range les 271 partitions par primaire de sa table et
  envoie un `QueryRequest` (80) par membre ; un `QueryResponse` (81) rend les éléments de chaque
  partition lue et, dans `retry`, celles que le membre ne sert pas. L'appelant garde la première
  réponse de chaque partition et renvoie les autres (et celles d'un membre muet) au primaire du
  moment, jusqu'à `operationTimeout` : **chaque partition est comptée exactement une fois**. Il
  attend 50 ms entre deux tours sans progrès seulement.
- **Membre.** Pour chaque partition demandée dont il est primaire, il attend la fin d'une
  synchronisation (`awaitReady`), puis, **sous le verrou de partition** et seulement s'il la sert
  (primaire `ACTIVE`), copie les références des entrées vivantes et non expirées : celles que l'index
  désigne, ou toutes. C'est l'instant où la partition est lue, à l'époque courante de son primaire :
  une migration ou une panne qui suit ne change plus ce que la requête a vu, une partition prise par
  un autre primaire avant ce moment revient dans `retry`. Le code de l'utilisateur tourne ensuite,
  **hors verrou**. Une réponse s'arrête à 8 Mo d'éléments ou à la moitié de `callTimeout` ; les
  partitions restantes partent dans `retry` et l'appelant les redemande aussitôt. Une exception du
  code (ou une classe absente) arrête la requête : elle revient sérialisée et l'appelant la relance.
- **Résultats.** Clés, valeurs et entrées repartent avec leurs octets stockés, sans
  resérialisation ; une projection, par le sérialiseur ; une agrégation, un résultat partiel par
  partition, que l'appelant combine dans l'ordre des partitions.
- **Index** (`io.fginc.legio.query.IndexedStore`). Si le fournisseur est présent, `Node` place ce décorateur devant le `PartitionStore`.
  Toutes les modifications du stockage passent par lui (écritures, sauvegardes, migrations,
  réparations, expiration, éviction, `clear`), et il tient à jour les index construits. Un index
  couvre une map dans une partition : pour chaque attribut, les clés par valeur (`HashMap`, ou
  `TreeMap` dans l'ordre total de `Attributes.ORDER`), et pour chaque clé ses valeurs d'attributs
  (pour la retirer). Chaque seconde (`maintainIndexes`), un membre construit les index manquants des
  partitions qu'il sert (50 000 entrées par passage au plus ; sinon à la première requête) et
  oublie ceux des partitions dont il n'est plus primaire. Une entrée dont les attributs ne se lisent
  pas (classe absente) est candidate de toute recherche : la requête la teste et signale l'erreur.
  Le primaire lit les attributs d'une valeur écrite telle quelle (`put`, `set`, `putIfAbsent`,
  `replace`) **avant** de prendre le verrou de partition (`IndexedStore.prepareWrite`) : sous le verrou,
  l'écriture ne fait que les ranger, sans désérialiser la valeur. Ce qui a été lu est retrouvé par
  l'identité du tableau d'octets écrit, la clé et la liste des attributs ; si l'un d'eux diffère (index
  changé entre-temps, mêmes octets sous une autre clé), la lecture se refait sous le verrou. Une valeur
  calculée sous le verrou (traitement, `merge`), une sauvegarde, une migration ou une réparation sont
  lues sous le verrou comme avant ; une copie qui n'est pas primaire n'a d'ailleurs pas d'index construit.
  Le prédicat entier est toujours réévalué sur les candidats ; l'index ne fait que réduire le
  nombre d'entrées testées, il ne change jamais un résultat.
- **Plan** (`JavaQueries.plan`). Seules les conditions de `Predicates` sont lisibles : `equal` et
  `in` sur un index hash ou trié, un intervalle sur un index trié, `and` (intersection des index de
  ses conditions, en partant du plus petit ensemble), `or` (union, si chaque branche a un index).
  Une lambda, `not` et tout le reste : parcours. Les valeurs sont comparées sous une forme canonique
  (`Attributes` : entiers en `Long`, décimaux en `Double` ou `BigDecimal` exact) : un index et un
  parcours donnent la même réponse. Une condition compare l'attribut à sa constante exactement, sauf
  un `Double` face à une constante `BigDecimal` qu'aucun double ne porte : elle est arrondie au double
  le plus proche (`Attributes.match`). Le plan cherche alors dans l'index la constante et ce double
  (`equal`, `in`), ou élargit la borne au plus large des deux (intervalle) ; le prédicat trie les
  candidats.

### Réconciliation périodique des partitions

Les entrées d'une partition se répartissent en 64 plages par hachage du nom de map et de la clé. Chaque
copie tient une empreinte par plage (`RangeDigests`) : la somme, sur 64 bits, d'un hachage de chaque
entrée (map, clé, horodatage, auteur, expiration, suppression). Une écriture retire le hachage de
l'entrée qu'elle remplace et ajoute celui de la nouvelle : elle ne lit que cette version
(`PartitionStore.version`, sans la valeur). Comparer deux copies ne demande donc aucune lecture, quel que
soit le nombre d'écritures depuis le tour d'avant. Coût : 512 octets par partition, rien par entrée.

**Une empreinte fausse cacherait une divergence pour toujours.** Trois gardes :

- tout changement d'une partition passe par `TrackedStore`, et l'empreinte n'y change qu'à un endroit
  (`changed`, ou `forget` quand beaucoup d'entrées changent d'un coup : l'empreinte est alors oubliée, et
  recalculée au tour suivant). Les simulations comparent, à la fin de chaque scénario, l'empreinte tenue et
  celle recalculée entrée par entrée ;
- à chaque tour, le nombre d'entrées comptées dans l'empreinte doit être celui du store ;
- une partition sur dix est lue en entier à chaque tour, des deux côtés (`Compare.verify`) : les empreintes
  tenues sont remplacées par celles de cette lecture (un écart donne un `WARNING`), et les copies sont
  comparées par les feuilles d'un arbre de Merkle qui couvre aussi les valeurs. Une feuille est le SHA-256
  des entrées de la plage triées par nom et octets de clé : map, clé, horodatage, auteur, expiration,
  suppression, et SHA-256 de la valeur, ou l'empreinte que le stockage en garde (un bloc de fichier n'est
  jamais relu). Une valeur abîmée sous la même version se trouve donc en dix tours au plus.

La lecture d'une partition entière (`PartitionScan`) ne tient jamais le verrou pour plus de 1 000 versions
ou 1 Mio de valeurs, et hache hors verrou. Entre deux tranches, `TrackedStore` lui dit quelles clés
changent ; elle les relit à la fin, sous un même verrou pour les dernières, et finit ainsi sur l'état de la
partition à un instant. Un store qui déplace ses entrées entre deux tranches (index hors tas qui grandit)
peut en faire manquer : le nombre d'entrées le dit, et la lecture recommence. Après trois passages, ou si
les écritures vont plus vite qu'elle, une dernière se fait d'un seul tenant. Un store qui ne compte pas ses
entrées (`removedCount` à -1) est toujours lu d'un seul tenant.

Le primaire envoie ses 64 empreintes à chaque sauvegarde. Une sauvegarde qui connaît une époque plus
grande répond par un `Claim` de cette époque : un autre primaire l'a servie, et peut lui avoir laissé
des entrées. Le primaire se resynchronise alors. En cas d’écart, la sauvegarde renvoie
les siennes. Les versions des plages divergentes sont alors cherchées, par tranches aussi, puis relues, octets
compris, au moment de l'échange. Pour chaque plage divergente, les deux membres fusionnent
leurs entrées sous verrou en vérifiant le rôle et l’époque. La version la plus récente
gagne. À version identique, la suppression gagne et les octets du primaire départagent
deux valeurs vivantes. Une modification concurrente ou une liaison indisponible peut
nécessiter un tour supplémentaire. Une plage voyage par morceaux de 1 Mio : le primaire envoie
les siens (`Exchange`, accusés un à un), puis lit ceux de la sauvegarde page par page, chaque page
reprenant après la dernière entrée reçue (map puis clé, dans l'ordre de la plage) ; une plage
plus grosse qu'un message se répare donc aussi.

Le store du tas ne garde pas le SHA-256 de chaque valeur : seule la lecture d'une partition sur dix par
tour en a besoin. Le garder coûterait 32 octets de plus par entrée (320 Mo pour 10 millions d'entrées) et
un SHA-256 de plus à chaque écriture, sur chaque copie. Les blocs de fichiers, eux, gardent leur empreinte
dans leur référence (`BlockPartitionStore`).

### Événements de map (écouteurs)

`internal.data.MapEvents` porte les deux bouts. Messages 89–94 et 99 (`EventMessages`) : `Subscribe`,
`Unsubscribe`, `Events` (un lot), `EventsAck`, `SubscribeRefused`, `Renew` et sa réponse `Unknown`.

- **Numérotation.** Chaque changement fait par un primaire (écriture, suppression, expiration,
  éviction) reçoit, sous le verrou de partition, une place `EventMark(époque, numéro)` dans le flux
  de la map pour cette partition (`PartitionService.nextEvent`), qu'il y ait des abonnés ou non. Le
  numéro repart de 1 à chaque époque prise par un primaire ; le primaire note aussi la dernière place
  connue des époques précédentes (`EventPosition.prior`), tirée de sa copie et des copies tirées.
  La place part avec la valeur vers les copies (`Backup`, `Discard`) et avec les copies
  (`Copy`, `HandOff`) : un nouveau primaire sait où son prédécesseur en était. Une entrée qui expire plus tôt
  (`setTtl`) prend aussi une place, pour prévenir les near caches (`Item.SOONER`), mais cette place ne part pas vers les
  copies : si le primaire tombe avant de l'envoyer, aucun événement n'est compté perdu.
- **Envoi.** Une file par abonnement sur chaque primaire, vidée par lots de 256 éléments ou de
  1 Mio (le premier atteint ; un élément plus gros part seul), un lot en vol,
  renvoyé jusqu'à l'accusé (au moins une fois, dans l'ordre). Au-delà de 10 000 éléments, le plus
  ancien tombe ; la file retient, par partition, un `MARK` à la plus haute place retirée (et un
  `RESET` retiré), envoyés en tête du lot suivant : les éléments restants de la partition sont tous
  plus récents, et l'abonné signale l'écart même si la partition ne change plus.
- **Contre-pression.** Un abonné dont l'écouteur a 10 000 appels en attente répond `Failure` au
  lieu de `EventsAck` sans rien lire : le primaire garde le lot, le renvoie après 200 ms et, sa file
  pleine, retire et signale comme ci-dessus. Un écouteur local en retard d'autant compte par
  partition les événements non gardés et reçoit `lost` une fois sa file vidée.
- **Réception.** Par partition, l'abonné garde la dernière place vue. Même époque : un doublon est
  écarté, un trou signalé (`onLost`). Époque nouvelle : si l'abonné a vu `prior`, rien n'a manqué ;
  sinon il retient les événements (triés par place) pendant `callTimeout` pour laisser arriver les
  derniers de l'époque précédente, puis signale l'écart. Un événement d'une époque déjà dépassée,
  au-delà de ce qui a été vu, est signalé perdu (le livrer casserait l'ordre de sa clé).
- **Enregistrement.** L'abonnement part vers chaque membre de données. Chaque seconde, l'abonné nomme tous
  ses abonnements à chacun dans un seul message (`Renew`, 10 000 au plus par message) et ne renvoie que ceux
  que le membre ne connaît pas (membre arrivé, redémarré, ou qui a cru l'abonné parti). Le membre l'ouvre partition par
  partition sous verrou et met en file un repère (`Item.MARK`) avec la place du flux. Un membre qui
  donne une copie y joint ses abonnements (`partition.Handover`, items opaques pour la couche
  partition) : un membre qui arrive les a avant de servir. Un membre qui part en douceur envoie ses
  derniers événements après l'annonce de son départ, avant de fermer (`MapEvents.drain`).
- **Coût par écriture.** Le primaire range par clé les abonnements d'une seule clé (`Outbounds`) : une écriture ne
  coûte rien pour ceux des autres clés. Elle coûte une mise en file par abonnement à toute la map, et un test par prédicat.
- **Filtres.** `Subscribe.filter` (`Maps.EventFilter`) porte une clé stockée ou un prédicat sérialisé. Le primaire
  choisit sous le verrou de partition, avant la file : `Outbound.transition` compare l'ancienne et la nouvelle valeur au
  prédicat et donne `ADDED`, `UPDATED`, `REMOVED` ou rien. Les places du flux général auraient des trous pour un
  abonné filtré : il a donc **son propre flux** par partition (`EventStamp.Place`). Sa place part vers les copies avec
  chaque écriture (`Backup`, `Discard`) à côté de la place générale, et avec les copies de partition, donc un nouveau primaire
  compte les événements choisis qui manquent, pas les autres. `Item.START` ouvre ce flux, `Item.GAP` l'ouvre quand un
  écart de taille inconnue est possible (abonné oublié puis revenu). Un prédicat qui échoue consomme une place sans événement
  (`MARK`) : l'abonné signale une perte. `SubscribeRefused` arrête l'inscription d'un prédicat illisible sur un membre.
  L'abonné d'une clé écarte les autres clés reçues d'un membre de la génération précédente, qui ignore le filtre.
- **Maps suivies** (`Maps.follow`, base des vues de `legio-query-cache`). Un abonnement filtré avec `Subscribe.follows` :
  le primaire envoie ce que l'entrée est après chaque changement. L'état passe par le même flux que les changements, donc rien
  ne manque entre les deux. L'abonné (`MapFollows`) demande au primaire d'énoncer une partition (`FollowMessages.Load`, 122). Le
  primaire lit 100 clés ou 256 Kio à la fois et met chaque morceau en file sous le verrou de partition (`Item.STATED`, sans
  numéro), derrière les changements déjà faits, puis `Item.LOADED` avec le numéro de la demande. Une remise à zéro, une
  perte ou un `STATED` retiré d'une file pleine (envoyé comme `RESET`) font demander la partition à nouveau, au plus toutes les
  500 ms. Une seule demande à la fois par primaire, 1 000 entrées ou 4 Mio par réponse. Chaque seconde, l'abonné met en
  doute les partitions sans primaire, sans quorum de lecture, ou dont le primaire n'est plus celui qui les a énoncées. Si le
  primaire interrogé répond d'une place antérieure à celle du flux (toutes les copies perdues, ou coupure réseau), le flux
  repart de cette place et la partition est demandée à nouveau.
- **Locaux.** Un écouteur local est appelé par son nœud quand il est primaire, sans réseau ni
  numérotation. `EventSink.reset` lui signale une partition dont les entrées ont changé sans événement : le
  nœud en devient primaire, y fusionne une autre copie, ou la map est vidée.
- **Remises à zéro.** Ce que l'abonné sait d'une partition peut devenir faux sans trou visible : il
  appelle alors `EventSink.reset(partition, époque)`, que les écouteurs ignorent et dont le near
  cache se sert. Cas : le début du flux, l'entrée dans une nouvelle époque, un élément d'une époque
  dépassée (deux primaires après une coupure), `Item.CLEARED` (numéroté comme un événement : chaque
  primaire en publie un par partition servie lors d'un `clear`) et `Item.RESET` (non numéroté, lu
  hors de l'ordre du flux), que le primaire envoie quand sa copie change hors des changements qu'il
  numérote : prise de la partition sous une nouvelle époque, copie fusionnée par une remise
  (`HandOff`), une comparaison de copies, une réparation à la lecture ou une écriture de l'autre
  côté d'une coupure (`Handover.rewritten`). `Subscribe.resets` (champ ajouté) annonce que l'abonné
  lit ces deux éléments ; à un abonné de la génération précédente, `CLEARED` part en `MARK` (il y
  voit un événement perdu) et `RESET` ne part pas. `MapResponse.epoch` (champ ajouté) donne l'époque
  du primaire qui a servi l'opération, 0 depuis un membre précédent.
- **`RESET` lu aussi comme un repère.** Après la remise à zéro, l'abonné traite un `RESET` comme un
  `MARK` à sa place : celui d'une prise d'époque porte `prior`, la dernière place des époques
  précédentes copiée avec les écritures. Si l'abonné n'a pas vu `prior`, il attend `callTimeout` puis
  signale l'écart : la dernière écriture répliquée d'un primaire tombé avant de l'annoncer est
  signalée perdue, même si la partition reste calme.
- **Ce qui reste perdu.** L'événement d'une écriture que le primaire n'a ni envoyé ni répliqué avant
  une panne ; après une coupure réseau, les événements de l'ancien côté ; `clear()` ne publie rien ;
  l'expiration remarquée par une copie pendant une synchronisation et la purge des copies de secours
  non plus.

### Stockage externe (MapLoader, MapStore)

`spi.MapLoader` / `spi.MapStore` sont typés (clés et valeurs de l'application) ; la couche de
données ne voit que des octets par `Maps.Store`, que l'API installe (`JavaMapStores`, comme
`JavaEntryProcessors`) : clés décodées par `StoredKeys` (affinités comprises), valeurs par le
sérialiseur, octets bruts pour une map chiffrée (HMAC ou clé sérialisée, valeur scellée : les membres
n'ont pas les clés). Tout se passe sur le primaire, dans `MapService.execute` :

- **Lecture à la demande.** Une opération qui a besoin de la valeur (toutes sauf `Set`) et ne
  trouve pas de valeur vivante regarde sous verrou ce que la mémoire tient, appelle `load` **hors
  du verrou**, puis, sous verrou, garde la valeur seulement si la mémoire n'a pas bougé : même version
  de la clé et même compteur des entrées retirées sans trace de la partition (`Ownership.removals` :
  éviction, purge, `clear`), sinon recommence (5 fois au plus). La valeur chargée devient une version
  datée par le primaire, copiée aux sauvegardes comme une réparation, sans événement. Un lot
  (`BatchRequest`) charge les clés manquantes d'une tranche par un seul `loadAll`.
- **Écriture immédiate.** `MapService.execute` calcule le résultat et vérifie la taille de l’entrée
  avant d’appeler `store` ou `delete`. Le verrou de partition impose l’ordre des opérations par clé.
  Il reste tenu pendant l’appel externe et bloque les autres opérations de la partition.
  Si l’appel externe échoue, le primaire répond `Refused` sans appliquer la mutation en mémoire.
  Si l’appel réussit puis que `MapService.keep` refuse l’entrée faute de place, le primaire
  répond aussi `Refused`. La base conserve la modification, car aucune transaction commune ne lie
  le stockage externe et la mémoire. Une lecture à la demande peut donc charger la valeur d’une
  insertion refusée.
- **Écriture différée.** La file est la map `__legio.mapstore/<map>` (`WriteBehind`), aux mêmes
  octets de clé, donc dans la même partition : par clé, `type | première mise en file | valeur`.
  Le primaire l'écrit sous le même verrou que la valeur, juste avant elle, et envoie les deux `Backup`
  en parallèle avant de répondre (`WriteBehind.keep`) : ce que la map garde est toujours en file, même si le
  membre s'arrête entre les deux. Si la map refuse la valeur, la file reprend son entrée précédente ;
  si le disque empêche ce retour, l'appelant reçoit une `UnknownOutcomeException`. Elle profite ainsi de tout ce qui protège les données (copies, indices,
  migrations `Pull`/`HandOff`, anti-entropie). Toutes les 100 ms, chaque membre prend les clés
  dues des partitions qu'il sert, les plus anciennes d'abord, appelle `storeAll` / `deleteAll` par
  lots hors verrou (un seul passage à la fois), puis retire de la file, par une pierre tombale
  répliquée, chaque clé dont l'entrée n'a pas changé. Un lot en échec reste et la map attend
  (délai doublé, une minute au plus). Garanties : au moins une fois, ordre par clé, dernière valeur
  finale ; une file perdue l'est avec les données elles-mêmes.
- **Ordre des échéances.** Par partition servie et par map, `WriteBehind` garde sous le verrou de
  partition les entrées vivantes de la file triées par première mise en file. Il le construit en
  lisant la file une fois, à la première passe après la prise de la partition (époque nouvelle),
  puis le tient à jour à chaque mise en file et retrait ; une copie changée de l'extérieur
  (`Handover.rewritten` : remise fusionnée, anti-entropie) le fait relire. Une passe s'arrête,
  par map, à la première clé non due : son coût suit les clés dues, pas la taille des files ni
  leurs pierres tombales.
- **Ancien primaire.** Un lot en cours quand le membre perd la partition peut aboutir après la
  valeur plus récente stockée par le nouveau primaire. Au retrait, le membre voit qu'il ne sert plus
  la partition et envoie `Requeue` (78 : map, partition, clés) au primaire du moment, réessayé à
  chaque passe jusqu'à `Ack`. Celui-ci, sous verrou, remet en file la valeur courante de chaque clé
  (une suppression pour une pierre tombale ; rien pour une clé disparue sans trace) avec une version
  nouvelle, copiée aux sauvegardes : le stockage la reçoit de nouveau, et un lot en vol chez lui ne
  retire pas la clé.
- **Arrêt propre.** `Node.shutdown` vide les files une fois avant de partir : si une passe
  périodique est en cours, il attend sa fin (au plus `operationTimeout`) puis fait sa propre passe
  complète.
  Une partition dont il est primaire mais dont la copie se synchronise encore (un autre membre vient
  de partir) est stockée dès qu'il la sert, dans le même délai : s'il est le dernier membre, personne
  d'autre n'a sa file. Passé ce délai, un avertissement donne le nombre d'écritures non stockées.
  Un membre qui ne voit pas la taille minimale protégeant les écritures de la map (protection
  split brain, section 8) laisse sa file intacte, arrêt compris : il ne lit pas non plus le
  stockage pour charger une clé qu'il refuserait.
- **Refus dans un lot.** Une clé refusée revient `UNAVAILABLE` avec, dans le champ valeur jusque-là
  vide, le texte du refus : l'appelant récent l'affiche, l'ancien l'ignore. Aucun format ne change.
- Expiration, éviction et `clear` ne touchent pas le stockage.
- Valeurs chargées et lues depuis la file passent par `PartitionStore.put` du nœud, donc par
  `IndexedStore` : les index les voient comme toute écriture. Les files (`__legio.*`) n'ont pas d'index.

### Near cache

Le premier accès aux réglages de `NearCacheConfig.DEFAULT` ou un appel à
`NearCacheConfig.builder()` sollicite `spi.NearCacheProvider.defaults()`. Le nœud crée un cache uniquement
pour les maps qui le déclarent. Le fournisseur `legio-nearcache` gère les entrées, les réservations,
les échéances, les invalidations et les compteurs. Le cœur associe la configuration de
chaque map à son cache et traduit les événements de partition en appels au fournisseur.
Il contrôle la cohérence et le quorum avant tout accès au cache, car seul le membre
connaît la vue du cluster et le niveau demandé par chaque appel. Les modules ne
reçoivent ni `Maps` ni `MapOperation`.

`Node` place `NearCachedMaps` entre `EncryptedMaps` et les données. Le cache reçoit
les octets stockés. Sur une map chiffrée, les valeurs restent scellées. Les clés sont
des HMAC si `encryptKeys` est actif et les clés sérialisées d’origine sinon.
Une map sans `NearCacheConfig` et les maps réservées aux fichiers passent directement
à la couche de données.

- **Lecture.** `Get` et `ContainsKey` au niveau par défaut ou `ONE` consultent le cache
  (`NearCache`). Les entrées sont rangées par partition, chacune sous son propre verrou dans une
  `LinkedHashMap` en ordre d'accès : les lectures de partitions différentes ne s'attendent pas, et la
  remise à zéro d'une partition ne coûte que ses entrées. `maxSize` compte toute la map ; au-delà, la
  politique choisit dans la partition qui vient de recevoir l'entrée (l'ordre d'éviction est donc
  tenu par partition), ou, si l'entrée y est seule, dans la suivante qui en a. Un échec réserve la clé
  (emplacement vide), envoie un `Get`, puis garde la réponse si la réservation est toujours là et
  si l'époque de la réponse (`Result.epoch`) n'est pas plus ancienne que celle du flux suivi pour
  la partition. `QUORUM` et `ALL`, les requêtes et les parcours passent tels quels.
  `Maps.readPrimary`, la lecture qui décide une écriture conditionnelle (comparaison d'une map
  chiffrée, écritures vérifiées par type de `LegioMap`), ne passe jamais par le cache : un manque
  ou une valeur périmée ferait conclure à tort qu'une clé est absente ou a changé.
- **Invalidation.** À la première lecture, un abonnement à toute la map sans valeurs
  (`Maps.subscribe`), enregistré auprès de chaque membre de données ; tant qu'il ne l'est pas,
  rien n'est gardé (nouvel essai après 10 s). Un événement retire sa clé et la réservation
  éventuelle. `lost` et `reset` retirent toute la partition et notent l’époque.
  Pour une écriture locale, l’adaptateur signale les clés touchées à `Cache.writing`,
  ou appelle `writingAll` pour `executeOnEntries`, `clear` et les opérations sur prédicat. Le fournisseur invalide
  les entrées à l’ouverture puis à la fermeture de `Write`. Une lecture concurrente
  peut en effet avoir rempli le cache avant la réponse du primaire. Le membre ferme
  toujours `Write`, même après une exception, et reste seul responsable de l’envoi.
- **Protection split brain.** Pour une map dont `quorumOn` protège les lectures, chaque lecture
  demande d'abord `Maps.hasQuorum` : sans quorum, le cache de la map est vidé et la lecture passe à
  la couche de données, qui la refuse (`QuorumException`). Rien n'est donc servi ni gardé tant que
  la JVM ne voit pas `minClusterSize` membres de données.
- **Garantie.** Une valeur servie a été celle de la map ; elle est retirée à l'arrivée de son
  invalidation ou de la remise à zéro de sa partition, et au plus tard après `timeToLive` du near
  cache, seul filet pour les pertes qu'aucun flux ne montre (primaire tombé avec une écriture ni
  répliquée ni annoncée, `clear` d'une copie encore en synchronisation, membre de la version
  précédente).
- **Tests.** `EncryptedMapsTest.nearCacheReceivesOnlyStoredKeysAndSealedValues` compare
  les clés de lecture et d’invalidation et la valeur reçue par le cache aux octets stockés.
  `NearCachedMapsTest` couvre les courses, l’éviction, l’expiration, le refus d’abonnement
  et la perte d’une réponse en cours de lot. `SimulatedNearCacheTest` vérifie la convergence
  vers les lectures `QUORUM` après pannes, migrations et partitions réseau.

### JCache (`legio-jcache`)

Le module fournit `javax.cache` (JSR-107) au-dessus de l'API publique, sans rien d'interne. Le cache
`nom` est la map `jcache:nom` ; chaque entrée y est un `CachedValue` (valeur, instant d'expiration,
version tirée au hasard à chaque écriture et gardée quand seule l'expiration change, instant
d'écriture). La logique JCache tourne dans la JVM appelante : expiration, chargeur, écrivain,
filtres et écouteurs n'ont pas à voyager ni à être sérialisables.

- **Écritures.** Une création est un `putIfAbsent`, une mise à jour un `replace(clé, lue, nouvelle,
  ttl)`, une suppression conditionnelle un `remove(clé, lue)` : comparaison et échange, recommencés
  si l'entrée a changé. La durée de vie Legio de l'entrée suit son expiration JCache, si bien que la
  purge des membres et l'événement `EXPIRED` viennent de Legio. Un `put` sous une politique dont la
  création et la mise à jour donnent la même expiration est un `set` (répétable), un `putAll`
  éternel un `putAll` de Legio (reçus).
- **`invoke`.** Sans écrivain, avec une politique standard (ses durées tiennent dans un
  `ExpiryRule` sérialisable) et un processeur sérialisable, `PrimaryInvoke` porte le processeur au
  primaire par `executeOnKey` et y applique les règles de `MutableEntry` (`EntryState`) sous le
  verrou de partition ; il écrit avec `Entry.setValue(valeur, ttl)`. Une lecture à travers le
  chargeur revient à l'appelant (`needLoad`), qui charge puis renvoie le processeur avec la valeur.
  Une exception revient en `Failure` (noms de classe, messages, piles), reconstruite avec les
  classes de l'appelant : elle ne dépend pas de la liste d'autorisation de désérialisation. Sinon,
  le processeur tourne dans l'appelant et s'engage par comparaison et échange.
- **Écouteurs.** Un seul `EntryListener` Legio par objet cache, ouvert au premier enregistrement,
  traduit les événements : `ADDED` → créé ; `UPDATED` d'une nouvelle version → mis à jour, ou
  expiré puis créé si l'ancienne valeur était expirée à l'écriture ; même version → rien (lecture
  qui prolonge) ; `REMOVED` → supprimé ; `EXPIRED` → expiré. Une opération de l'objet cache attend
  que ses écouteurs synchrones aient vu l'événement de sa version (jeton version + sens), au plus
  10 s.
- **Tests.** `LegioCacheClusterTest` (plusieurs nœuds) et le TCK officiel (tâche `tck`, dans
  `check`).

## 7. Temps et conflits

- Chaque version porte un **timestamp HLC** (horloge logique hybride, `internal.time.HybridClock`) :
  un `long` dont les 48 bits hauts sont des millisecondes physiques (lues sur `spi.Clock`) et les
  16 bits bas un compteur logique. Les timestamps se comparent comme des `long`.
- L'horloge avance à chaque événement local (`now()` : écriture, envoi d'un message) et à chaque
  message reçu (`update(t)`). Chaque message porte dans son en-tête l'horloge de son émetteur
  (`short type | long HLC | champs`, posé par le `Messenger`) : une écriture causée par un message
  est toujours datée après tout ce que savait son émetteur, même si l'horloge de sa machine retarde.
- L'horloge ne recule jamais : si l'horloge physique recule, seul le compteur avance jusqu'à ce
  qu'elle rattrape. Après 65 536 événements dans la même milliseconde, le compteur déborde sur la
  partie physique (1 ms d'avance, résorbée dès que l'horloge physique la dépasse).
- **Dérive maximale** (`maxClockDrift`, 1 min) : un timestamp reçu en avance de plus que cela sur
  l'horloge physique locale n'est pas suivi (la réception compte comme un événement local) et un
  avertissement est journalisé, au plus une fois par minute. Le message est quand même traité et ses
  versions gardent leur date : une machine très en avance ne contamine pas l'horloge du cluster, mais
  ses écritures gagnent les conflits avec des écritures concurrentes jusqu'à ce que le temps réel les
  rattrape. Sur un nœud, une écriture est toujours datée après la version qu'elle remplace.
- Deux versions d'une même clé se départagent partout de la même façon (`Versioned.supersedes`) :
  le plus grand HLC, puis l'identifiant du nœud qui a écrit à égalité. Copies de secours, transferts
  de partitions et fusion après coupure appliquent cette même règle, sauf pour une map qui a son
  `ConflictResolver` (ci-dessous).
- **Résolveur de conflits** (`spi.ConflictResolver`, réglé par map). Chaque endroit qui réconcilie
  deux copies demande d'abord à `internal.partition.Conflicts` si la map a sa règle : `storeIfNewer`
  de `PartitionService` pour un transfert (`Pull`) ou une passation (`HandOff`), `AntiEntropy.merge`,
  le read repair de `MapService`. Une écriture du primaire vers ses copies (`Backup`, indices) reste
  « la plus récente gagne » : elle est faite sur la copie du primaire, elle la remplace ; seule
  exception, une version identique (même HLC et auteur) aux octets différents, qui ne peut être
  qu'une valeur fusionnée réparée. `internal.data.ConflictResolution` implémente la règle, la même
  sur chaque membre : même écriture des deux côtés → sa marque d'expiration si l'une l'est ;
  deux suppressions → la plus récente ; une suppression et une valeur → la valeur ; octets égaux →
  la version la plus récente ; sinon le résolveur, appelé la plus ancienne d'abord (HLC, auteur,
  puis octets) par le runtime que l'API installe (`JavaConflictResolvers`, qui désérialise avec le
  sérialiseur du nœud). Un résultat égal à une valeur garde sa version ; une valeur nouvelle prend
  la version et l'expiration de la plus récente : avec un résolveur associatif et idempotent, la
  valeur et la version finales ne dépendent que de l'ensemble des copies, pas de l'ordre de leurs
  rencontres. Sans aucun résolveur dans la configuration, `resolves` répond faux sans même lire le
  réglage de la map : le chemin par défaut est inchangé (même suite de pas en simulation).
  Une copie changée par une fusion passe par le même chemin que les fusions existantes : le store
  indexé (`IndexedStore`) met ses index à jour, `Handover.rewritten` envoie le `RESET` qui vide les
  near caches, aucun événement d'entrée n'est publié ; pour une map à écriture différée, la valeur
  gardée entre dans la file (`WriteBehind.enqueue`), datée de l'horloge du membre pour passer devant
  les entrées de file que les copies apportent. Une map chiffrée ne peut pas avoir de résolveur.
- Deux écritures concurrentes (sans lien de cause, par exemple de part et d'autre d'une coupure) sont
  ordonnées par leur HLC, donc à peu près par l'heure des machines : gardez-les synchronisées (NTP).
- **Expiration.** Le primaire fixe l'expiration d'une entrée en l'écrivant (`spi.Expiry`) : instant
  absolu = partie physique du HLC de l'écriture + TTL, et durée d'inactivité maximale. Elle voyage
  avec la version, donc primaire et copies jugent le TTL de la même façon. Une entrée expirée est
  invisible tout de suite ; elle devient la pierre tombale de sa propre version (une copie plus
  ancienne de la clé ne peut pas revenir) et le primaire prévient les copies (`Discard`). Une purge
  de fond retire le reste : à chaque passage, elle reprend où elle s'était arrêtée (partition, map,
  curseur du store) et examine au plus 10 000 entrées, 1 000 au plus par prise du verrou d'une
  partition (`PartitionStore.forEachVersion` par morceaux). Les passages sont espacés d'une seconde, et
  se rapprochent jusqu'à 10 ms quand les entrées à examiner sont nombreuses (`MapService.expiryPause`) ; un
  passage en retard examine jusqu'à dix fois plus d'entrées pour rattraper son allure :
  un tour des partitions vise 30 s quel que soit leur nombre, jusqu'à 30 millions par membre. Les entrées
  expirées en attente sont donc bornées par ce qui s'écrit en un tour. Si presque tout est écrit
  après le décompte, le tour dure jusqu'au double. `LegioNode.expiryLag` et la mesure
  `legio_expiry_lag_seconds` donnent la durée du tour. Un index des échéances éviterait ce parcours, mais coûterait
  de la mémoire pour chaque entrée, sur le tas même pour une map hors tas, et devrait suivre chaque écriture, la reprise
  du journal et les changements de primaire. La purge saute les maps qui respectent
  leur limite de taille et n’ont ni entrée à durée de vie ni marque de suppression
  (`expiringCount` et `removedCount` à 0). Une entrée expirée reste invisible pendant ce temps. Une entrée écrite ou déplacée par le store pendant un tour peut n'être vue qu'au tour
  suivant. L'inactivité est jugée par le primaire
  seul : il note les lectures qu'il sert (`PartitionStore.touch`) ; après une reprise, le nouveau
  primaire compte l'inactivité à partir du moment où il a pris la partition, donc une entrée
  inactive peut vivre jusqu'à `maxIdle` de plus, jamais de moins.
- **Éviction.** Taille maximale par map et par membre de données, tenue par partition
  (`maxSize` / partitions possédées). Le primaire évince à l'écriture, parmi 15 entrées tirées au
  hasard, celle que classe la politique (`LRU` par défaut, `LFU`) : approximatif, comme Redis et
  Hazelcast. Un membre qui prend de nouvelles partitions voit diminuer la part de chacune,
  y compris celles dont il était déjà primaire. La purge de fond ramène les maps concernées
  dans leur limite même sans écriture. Elle compte 15 entrées de son budget par éviction,
  laisse de la place aux expirations et prévient les copies de secours par `Discard` sans
  attendre d’accusé de réception. L’éviction retire la clé sans laisser
  de pierre tombale. Pour une map persistante, `DurablePartitionStore` inscrit `Forget` dans le
  journal de chaque copie qui exécute l’éviction. Si une copie isolée manque `Discard`, sa valeur
  peut revenir sur le primaire à la reconnexion. Dans `AntiEntropy.mergeEach`, l’absence de la
  clé sur le primaire (`old == null`) permet alors de reprendre la valeur de cette copie.
- Une suppression laisse une **pierre tombale** datée, gardée `tombstoneTtl` (10 min, mesuré sur la
  partie physique du HLC). Elle doit vivre plus longtemps que la plus longue coupure à réparer, sinon
  la clé supprimée peut revenir.

## 8. Pannes et réparations

| Situation | Ce qui se passe |
|---|---|
| Un nœud meurt | SWIM le déclare `DEAD` ; pour chacune de ses partitions, la copie suivante devient primaire (époque +1) ; une nouvelle copie est complétée par transfert |
| Un nœud revient | Reconnu par son identité (génération plus récente) ; ses copies passent `SYNCING`, tirent celles des autres propriétaires, puis `ACTIVE`. Les comparaisons périodiques reprennent sur les copies actives |
| Arrêt propre | Transfert de chaque copie aux propriétaires de la vue sans ce nœud (par morceaux, quelques partitions à la fois, chacun ne recevant que les plages Merkle où sa copie diffère : un propriétaire qui avait déjà tout ne reçoit presque rien), puis diffusion `LEFT` ; ces copies, gardées `LEAVING` par un receveur qui n'est pas encore propriétaire, ne sont jamais perdues. Dès le début du transfert, le nœud qui part refuse les `HandOff` (`Failure`) : le receveur garde sa copie `LEAVING` et la redonne quand sa vue ne compte plus ce nœud, au lieu de la lui rendre. Il ne prend plus d'écriture comme primaire (l'appelant redemande, puis s'adresse au nouveau propriétaire) ; les lectures restent servies. Ainsi une écriture acquittée survit au départ, même avec `backupCount=0` |
| Coupure réseau | Chaque côté déclare l'autre `DEAD` et continue avec ses propres primaires. Au retour, le push-pull vers les adresses de `Discovery` absentes de la vue remet les deux côtés en contact ; chacun réfute la mort que l'autre lui attribue (incarnation +1) et la vue grandit. Les nouveaux propriétaires et les primaires dont les copies changent tirent les copies (`SYNCING`) ; les anciens détenteurs passent `LEAVING` et transmettent jusqu'à accusé de chaque propriétaire ; chaque entrée se fusionne par « dernière écriture gagne » (HLC, suppressions comprises). Garanti : toute version écrite et acquittée d'un côté ou de l'autre survit, sauf si une version plus récente (HLC, puis écrivain) de la même clé existe. Une suppression d'une clé absente de ce côté n'écrit rien. Pendant la réconciliation, une lecture peut encore voir l'ancienne valeur. Une map protégée par `minClusterSize` ne sert ses opérations protégées que du côté qui voit assez de membres (ci-dessous) |
| Copie silencieusement divergente | **Anti-entropie** de fond : les copies comparent l'empreinte de chacune des 64 plages de chaque partition, tenue à jour par chaque écriture (`TrackedStore`, sous le store des blocs), et n'échangent que les plages différentes : rien n'est lu tant que les copies concordent. Une partition sur dix est lue et hachée en entier à chaque tour, valeurs comprises, des deux côtés (`Compare.verify`), pour ce qui a changé dans le stockage sans passer par le store, et pour remettre les empreintes justes. Le tour tourne sur un fil à lui, jamais deux à la fois |

Il n'y a plus de « fusion de clusters » : un cluster coupé en deux reste un seul cluster dont les
nœuds se sont perdus de vue un moment.

### Maps persistantes

Sur un membre de données qui déclare une map persistante, `spi.PersistenceProvider`
ouvre le `MapJournal` de `legio-persistence`. La chaîne de stockage devient
`IndexedStore` → `BlockPartitionStore` → `DurablePartitionStore` → `InMemoryPartitionStore`.
Le membre fournit le disque réel ou simulé (`spi.StorageDisk`), l’horloge et la sélection
des maps, la file `__legio.mapstore/<map>` suivant sa map. Il sérialise les écritures
par partition, les réplique et décide de la reprise à partir du bilan du journal.

- **Fichiers.** `<dossier>/<partition>/log-<g>` (journaux), `snapshot-<g>` (instantané couvrant
  les journaux jusqu'à `g`), `persistence.lock`, `alive`, `corrupt/`. En-tête de fichier : magie
  `LGWL` ou `LGSN`, format, partition, génération. Enregistrement : longueur, CRC32C, corps
  (`Put` map, clé, `Versioned` complet avec expiration ; `Forget` ; `DropMap` ; `End` d'instantané).
- **Écriture.** Appelé sous le verrou de partition, une partition à la fois. Un `Put` passe par
  `PartitionStore.putAfter` du store en dessous : il réserve d'abord la place (sous son propre
  verrou d'écriture pour le store hors tas), puis ajoute l'enregistrement au journal, puis publie
  la valeur. Un store plein refuse avant toute journalisation : une écriture refusée n'est jamais
  rejouée. `Forget` et `DropMap` ne demandent pas de place : ajout au journal, puis changement en
  mémoire. Un ajout qui échoue ne change rien en mémoire, lève une `UncheckedIOException` et ferme
  le journal (le suivant en ouvre un nouveau). `always` force le fichier à chaque changement,
  une fois à la fin d'un `inBatch` (migration, fusion, balayage d'expiration, `HandOff`), ou hors du verrou
  pour un `inGroup` (voir « `fsync` partagé »). Un ajout raté ferme le journal : le store force d'abord ce
  qui y est déjà écrit, et la fin du lot échoue si ce `fsync` a échoué ;
  `interval` laisse `syncDirty` forcer tous les journaux changés en parallèle à chaque période,
  puis les répertoires des journaux créés ; `none` ne force rien.
- **`fsync` partagé (`always`).** Une écriture, un groupe de `putAll` et leur copie sur un secours passent par
  `PartitionStore.inGroup` (`MapService.durably`) : sous le verrou de la partition, l'enregistrement est ajouté au
  journal et la valeur publiée ; le verrou est rendu ; l'appelant attend un `CompletableFuture`. Une tâche par
  partition (`shareSyncs`) force le journal hors de tout verrou ; les groupes finis pendant ce `fsync` partagent
  le suivant. Le primaire n'envoie rien aux secours et ne répond rien avant son propre `fsync` ; un secours
  n'acquitte qu'après le sien. Un `fsync` couvre tout ce qui précède dans le journal : une coupure garde
  un préfixe des changements. Ce qui force sous le verrou (changement seul, lot, rotation vers un
  instantané, abandon ou `clear` d'une partition, arrêt propre) satisfait aussi ceux qui attendent.
  **Lecteurs.** Une opération sur une clé qui ne change rien (`get`, `putIfAbsent` refusé, tentative renvoyée)
  attend le dernier changement non synchronisé de cette clé (`unsynced`) : sa réponse serait sinon reprise par une
  coupure. Les parcours, les requêtes, les compteurs et les écouteurs n'attendent pas. **Échec.** Tous ceux
  que couvre le `fsync`, et ceux d'après, reçoivent l'échec : `UnknownOutcomeException` pour une écriture,
  `Superseded` pour un `set` sans niveau, refus d'un secours. La valeur reste en mémoire (la défaire toucherait
  aussi les index, les compteurs et les blocs), la lecture de sa clé est refusée, et le marqueur `doubt`
  ramène l'ancienne valeur au redémarrage.
- **Pendant le `fsync` périodique.** Le système bloque les écritures d'un fichier pendant son
  `fsync` (macOS : `F_FULLFSYNC`). `syncDirty` marque donc chaque journal qu'il force (`forcing`) :
  un changement de cette partition va dans un tampon de la partition (`pending`, en mémoire), sans
  appel système, et `syncDirty` l'écrit dans le fichier dès la fin du `fsync`, sous le verrou de la
  partition. Hors de cette fenêtre, chaque changement est écrit aussitôt, comme en `none`. Un
  `syncDirty` à la fois (moniteur `syncing`) ; un instantané ou un abandon de partition écrit ou
  jette le tampon sous le même verrou ; `always` n'utilise jamais le tampon.
- **`fsync` raté.** Après un `fsync` qui échoue, le système a pu jeter ce qu'il tenait du fichier et
  un `fsync` suivant peut réussir sans rien écrire : le store n'est plus digne de confiance. Il note
  la cause (`failure()`, journalisée en `ERROR`) et refuse dès lors tout changement d'une map
  persistante (`UncheckedIOException`, `Refused` pour l'appelant) jusqu'au redémarrage du membre ;
  les lectures continuent sur la mémoire, qui ne contient que des changements acceptés, sauf ceux du
  lot ou des groupes dont le `fsync` a échoué : ils y restent jusqu'au redémarrage, sans avoir été confirmés. En
  `always`, les enregistrements écrits depuis le dernier `fsync` réussi n'ont pas été confirmés : le store
  écrit `doubt-<g>` (octets du journal `g` couverts par ce `fsync`, écrit à part, synchronisé,
  renommé) ; la relecture s'arrête à cet octet, met la suite de côté comme une partie abîmée,
  réécrit l'état relu en instantané puis efface le marqueur. Si le disque refuse aussi le marqueur,
  une erreur le dit : l'écriture non confirmée peut alors revenir. Choix : refuser tout le store plutôt
  que la seule partition, car un `fsync` raté signale un défaut du disque ou du système de
  fichiers, pas d'un fichier.
- **Instantané.** Au-delà de `max(persistenceLogBytes, taille du dernier instantané)`, le journal est
  fermé (forcé), une copie des entrées est prise sous le verrou, puis écrite hors verrou par le
  `Scheduler` : `.tmp`, `force`, renommage, répertoire synchronisé, journaux couverts supprimés.
  L'instantané est forcé et son répertoire synchronisé dans tous les modes, `none` compris, puisque
  les journaux qu'il remplace sont supprimés ensuite. Au plus `MAX_SNAPSHOTS` (2) instantanés
  s'écrivent à la fois pour tout le store : une partition qui dépasse le seuil pendant ce temps
  attend un de ses changements suivants. Les copies prises en mémoire et la rafale d'écritures
  restent ainsi bornées quand toutes les partitions grossissent ensemble.
- **`clear()`** d'une map persistante (`MapService.handleScan`) remplace chaque entrée vivante par
  une marque de suppression plus récente qu'elle (journalisée, purgée après `tombstoneTtl` comme
  celles de `remove`) au lieu de `DropMap` : un membre absent pendant le `clear()` qui revient
  dans le délai garde ses copies, et seules des marques empêchent leurs entrées de revenir. Coût :
  un enregistrement par entrée. Le journal laisse de côté les marques par partition des maps en mémoire :
  aucune de leurs entrées ne peut revenir du disque. Vider ou détruire une telle map n’attend donc pas
  le disque et n’échoue pas avec lui.
- **Partition abandonnée** (`clear` après migration) : le dossier est renommé `<p>.dropped`, la
  racine synchronisée, puis supprimé ; un dossier `.dropped` trouvé au démarrage est supprimé.
- **Relecture.** Pour chaque partition : l'instantané le plus récent lisible dont les journaux
  suivants se suivent, sinon les journaux depuis le premier. Une fin coupée termine un journal ; un
  enregistrement abîmé arrête la relecture de cette partition. Le fournisseur tente de déplacer
  le journal concerné et les suivants dans `corrupt/`, puis de supprimer chaque fichier dont
  le déplacement échoue. Il consigne le résultat de chaque tentative de mise à l’écart.
  Le membre signale les partitions touchées à partir de `MapJournal.Recovery.damaged()`.
  L’état relu devient un nouvel instantané. Le HLC du nœud avance au plus grand horodatage relu.
- **Reprise** (`internal.partition.Restart`, piloté par `PartitionService`). Le fichier `alive`
  est synchronisé sur disque dès la sortie de `recovering`, après la décision sur les anciennes
  copies et avant de servir la première écriture. Ensuite, le membre le met à jour au moins
  toutes les 10 s. Le fichier `baseline` liste les
  membres de données de la table installée (uuid, adresse, topologie ; un mort y reste
  `DEAD_GRACE` = 1 min, un départ propre en sort). Chaque membre publie un attribut réservé
  `legio.persistence` (`PersistenceAttribute`) : `recovering:<alive>`, puis `waiting:<alive>:<depuis>`,
  puis `running:<alive>:<depuis>[:lost]`.
    - Un membre `recovering` n'est placé nulle part tant qu'aucun membre n'est `running` (tous les
      nœuds, lite compris, l'écartent de la table d'après l'attribut) ; lui-même ne touche pas à ses
      copies (ni tirage, ni transfert, ni abandon), et refuse (`Failure`) les `Pull` et les `HandOff`
      des autres : ses copies relues ne doivent atteindre aucune autre copie avant qu'il décide de les
      garder, et une copie reçue serait jetée avec elles. Le tireur continue sans lui, l'expéditeur
      d'un `HandOff` réessaie. `Restart.start` jette avant de passer `running`, et le refus lit
      `recovering()` : une copie donnée ensuite est déjà triée. Dans un cluster qui tourne, il décide en
      rejoignant (sur le premier enregistrement `running` reçu, avant sa première vue) : il est donc
      placé d'emblée, comme avant.
    - Décision : un membre `running` dans la vue → le temps pendant lequel le cluster a tourné sans
      lui (`alive` et `depuis` publiés, borné par son propre `alive`) décide s'il garde ses copies
      (≤ `tombstoneTtl`, ou des partitions perdues attendent). Tous les membres de la ligne de base
      présents → il refuse ses copies si son `alive` a plus de `tombstoneTtl` de retard sur le plus
      récent des `alive` publiés, `recovering` comme `waiting`, puis passe `waiting`. Délai écoulé → `waiting` sans attendre.
    - Copies refusées (`Restart.heldByOthers`) : elles ne sont jamais servies. Le membre les supprime
      (`MapJournal.discard`) seulement si, dans la table de la ligne de base relue, chaque partition a une réplique
      sur un membre qui sert depuis au moins `DEAD_GRACE` avant le dernier `alive` de celui qui revient. Sinon
      il les déplace (`MapJournal.setAside`) dans `set-aside/<heure UTC>/`, avec `alive` et sans `baseline` : un membre
      démarré seul dessus les sert. Les dates publiées après un redémarrage ne prouvent rien, car
      un membre arrêté le premier a pu servir seul puis redémarrer. Limite : un membre isolé moins de
      `DEAD_GRACE` avant sa mort garde les autres dans sa ligne de base.
    - Ouverture : `PartitionService.serves(p, map)` refuse les maps persistantes tant que tous les
      membres de la ligne de base ne sont pas `waiting` ou `running` (ou le délai écoulé). À
      l'ouverture, chaque copie détenue repasse `SYNCING` et tire celles de tous les membres de
      données (`pullFromEveryMember`) : une copie gardée par un non-propriétaire n'attend pas son
      transfert. Les partitions perdues (toutes leurs copies, dans la table de la ligne de base, sur
      des absents) répondent `Refused` ; l'accord d'un opérateur est l'attribut
      `legio.persistence.accept` = empreinte des absents, que chaque membre applique en retirant les
      absents de sa ligne de base.
    - Pendant `tombstoneTtl` après l'ouverture, `MapService` ne purge pas les marques de suppression
      des maps persistantes.
- **Sauvegarde.** `internal.node.MapBackups` conserve l’exclusion mutuelle, les contrôles de
  reprise et la mise en pause. Le fournisseur `MapArchive` de [`legio-backup`](../legio-backup/README.fr.md)
  organise la copie et la restauration. `BackupFiles` et `ArchiveRecords` définissent le format
  indépendamment du journal local. Le membre qui
  la prend publie `PASSIVE`, puis attend `Membership.clusterStateAdopted()` : chaque membre de
  données publie cette révision de l'état, donc chaque primaire refuse les écritures (le contrôle
  se fait sous le verrou de partition ; une écriture refusée là répond `Refused`). Pour chaque
  partition (16 à la fois), `PartitionService.backupCopy` tire les copies de toutes les répliques
  de la table (transfert `Pull` d'époque 0, par morceaux, sans effet sur l'époque) et les fusionne comme une
  synchronisation. Seule la réponse du primaire est exigée. Le primaire doit être `ACTIVE` sans
  entrée manquante. Une migration déjà en cours peut encore remplir sa copie en mode `PASSIVE`.
  Un primaire distant indique son état dans chaque morceau (`Copy.completePrimary`). Un morceau
  sans cet indicateur ou provenant d’un primaire incomplet fait échouer la sauvegarde avant
  publication du manifeste. Les membres doivent tous être à jour.
  Fichiers : `partition-<n>` (magie
  `LGBK`, la date de la sauvegarde en guise de génération, enregistrements `Put` puis `End`),
  synchronisés en parallèle, puis `legio-backup.properties` (format, partitions, date, maps,
  entrées, octets) écrit à part, renommé et répertoire synchronisé : sans lui, la sauvegarde est
  incomplète. Le manifeste conserve le format 1 pour les listes de maps séparées par une virgule.
  Si un nom est vide ou contient une virgule, le format 2 le préserve avec une propriété par nom.
  L'état précédent du cluster est ensuite republié et attendu.
- **Restauration.** `PartitionService.restore` envoie un `HandOff` d'époque 0, par morceaux, à chaque réplique
  de la table (localement pour soi) et attend tous les `Ack` : la fusion `storeIfNewer` garde la version la
  plus récente, et la résolution de conflit de la map s'applique. Avant le premier envoi,
  `BackupFiles.verify` lit toutes les partitions et compare au manifeste les noms de maps, le nombre
  d'entrées et la taille totale. Cette première passe ne conserve qu'une partition à la fois.
  La seconde relit les fichiers et envoie jusqu'à 16 partitions à la fois. Une panne peut alors
  laisser une partie des changements visibles. L'erreur distingue les partitions confirmées et
  celles dont certaines répliques ont pu recevoir les données. Recommencer est sans danger. Une
  suppression faite depuis la sauvegarde ne tient que tant que sa marque est gardée
  (`tombstoneTtl`) : au-delà, l'entrée sauvegardée revient. Choix documenté plutôt qu'un mode
  « remplacer » : la restauration reste une fusion idempotente, et ramener exactement une
  sauvegarde se fait dans un cluster neuf.
- **Vérification.** `DurablePartitionStoreTest` fait échouer le disque à chacune de ses opérations
  (30 graines × chaque opération), coupe le courant (`SimDisk`) et vérifie : en `always`, l'état
  relu est celui d'une étape entre la dernière confirmée et celle en cours, un changement ou un groupe n'étant
  confirmé qu'une fois son `fsync` rendu ; en `interval`, chaque
  partition est à une étape entre le dernier `syncDirty` réussi et celle en cours. Contre-preuves :
  `none`, ou journaux effacés, perdent des écritures. `PersistenceSimulationTest` coupe le courant
  de tout un cluster de 3 nœuds pendant que des clients écrivent ; fait redémarrer
  d'abord le membre aux copies les plus anciennes d'un cluster de 4 pendant qu'un lecteur l'interroge
  (aucune lecture plus ancienne qu'une écriture confirmée, 200 graines ; contre-preuve sans
  attente) ; ne fait revenir qu'un membre sur trois (partitions perdues, accord de l'opérateur).
  `SharedSyncSimulationTest` donne une durée aux `fsync` et coupe le courant pendant que des clients écrivent et
  lisent les mêmes clés : ni une écriture confirmée ni une valeur lue ne disparaît.
  `RestartTest` couvre les décisions une à une. `DurablePartitionStoreTest` vérifie aussi qu'une
  écriture refusée par un `fsync` raté ne revient pas au redémarrage, que les écritures faites
  pendant un `fsync` périodique n'atteignent pas le fichier avant sa fin, que les instantanés de
  `none` survivent à une coupure et que deux instantanés au plus s'écrivent à la fois.
  `PersistentRemovalSimulationTest` fait revenir un membre absent plus de
  `tombstoneTtl`, dans un cluster qui tourne ou au redémarrage complet (n'importe quel ordre, ou en
  dernier), et redémarre un membre arrêté pendant un `clear()` : aucune entrée supprimée ne revient. `MapBackupTest` (vrais nœuds) : sauvegarde pendant
  qu'un client écrit clé après clé (la sauvegarde en contient un préfixe, au moins ce qui était
  confirmé avant), restauration dans un autre cluster, dans un cluster qui a écrit depuis, refus
  (nom, dossier non vide, fichier abîmé).

### Stockage hors tas

`legio-offheap` fournit `OffHeapPartitionStore`, un `PartitionStore` en mémoire native (API Foreign
Function & Memory), qui implémente `spi.OffHeapStore` (mémoire utilisée, réservée, limite ; `close`).
Deux façons de le brancher :

- **Par map** (`MapConfig.storage(OFF_HEAP)`, `LegioConfig.offHeapMaps` / `LEGIO_OFFHEAP_MAPS`). Le
  cœur déclare `uses spi.OffHeapStoreProvider` ; `internal.node.OffHeapStores` prend le fournisseur
  de `LegioConfig.offHeapStores`, sinon celui que `ServiceLoader` trouve (`legio-offheap` le déclare
  par `provides` et `META-INF/services`). Absent : le nœud refuse de démarrer avec un message qui
  dit quoi ajouter. `internal.store.SplitPartitionStore` met le store du tas et le
  store hors tas derrière un seul `PartitionStore` : une map va toujours au même (réponse du
  prédicat `LegioConfig::offHeap` gardée par nom), les appels sur toute une partition vont aux deux.
  Ordre : `IndexedStore` → `BlockPartitionStore` → `DurablePartitionStore` → `SplitPartitionStore`
  → tas | hors tas. Un membre lite n'en crée pas.
- **Pour tout le nœud** par `LegioConfig.partitionStore`, à la place du store du tas.

Le nœud possède le store qu'il a créé et le ferme à son arrêt quand il est `AutoCloseable`.

- **Mémoire pleine.** Le store lève `spi.StoreFullException` sans rien changer. `MapService.keep`
  écrit la version du primaire **avant** de publier l'événement : une écriture refusée ne publie
  rien et répond `Refused`. Une map qui a un `maxSize` évince alors dans la partition écrite (un
  huitième des entrées à la fois, comme `evict` les choisit) jusqu'à trouver la place ; les entrées
  évincées sont envoyées aux copies (`Discard`) même si l'écriture finit refusée. Pour que la limite
  soit rarement atteinte, chaque écriture d'une telle map évince deux entrées de sa partition dès
  que la mémoire réservée passe 7/8 de la limite (`MemberInfo.OffHeap` fourni par `Node`) : les
  écritures se répartissent sur les partitions, chacune rend un peu. Un membre de secours plein
  répond `Failure` à la copie (avertissement au plus une fois par minute) : le primaire la garde
  en indice et la renvoie ; une fusion ou un transfert de partition compte les entrées refusées
  et les laisse à l'anti-entropie. Avec un MapStore write-through, la base a déjà reçu l'écriture
  refusée.
- **Mesure.** `StorageReport` porte en champ ajouté (`Wire.appended`) la mémoire native du membre
  (`MemberInfo.OffHeap` : utilisée, réservée, limite ; `NONE` pour un membre de la génération
  d'avant ou sans map hors tas), reprise par `MemberInfo.Storage.offHeap`, `ClusterInfoText` de `legio-reports`
  (table `OFF-HEAP`), `/info`, la console web et `legio-metrics` (`legio_offheap_*_bytes`).

- **Paquetage.** Un module séparé (module JPMS `io.fginc.legio.offheap`, compilé comme les autres) plutôt
  que du code dans le cœur : la fonction est facultative et passe par une SPI (`OffHeapStoreProvider`),
  le cœur garde ses règles ArchUnit sans code natif, et une application ne prend le code FFM que si
  elle garde des maps hors tas.
- **Disposition.** Par partition et par map, une `Table` : un journal d'enregistrements dans des
  blocs natifs (4 Kio à 1 Mio, un bloc par entrée de plus de 256 Kio), et un index à adressage
  ouvert (sondage linéaire, retrait par décalage arrière, sans pierre tombale) lui aussi natif.
  Un enregistrement : capacité, longueurs, numéro d'auteur (`Names`), horodatage HLC, expiration,
  dernier accès, lectures, puis clé et valeur. Une nouvelle version réutilise l'enregistrement
  quand elle tient dedans (jusqu'à moitié plus petite), sinon elle s'ajoute au bout du journal. À la
  limite, une version plus petite (marqueur de retrait) prend toujours l'ancien enregistrement,
  rétréci à sa taille : le reste compte comme mort, et la compaction le récupère.
- **Libération.** Chaque bloc a sa propre arène partagée (`Arena.ofShared`). Fermer une arène
  partagée arrête un instant tous les fils Java (poignée de main) : un bloc libéré dont la taille est
  une puissance de deux d'au plus 1 Mio (tous les blocs sauf ceux d'une grande entrée, les index
  jusqu'à 64 Ki cases) va dans une liste libre du magasin, au plus un huitième de `maxBytes` et
  64 Mio, et la prochaine allocation de cette taille le reprend, remis à zéro. Seuls les autres
  blocs, ceux qui dépassent la liste, et la liste entière quand une allocation dépasserait la
  limite, ferment leur arène : tout accès ultérieur lève alors une exception. Un bloc de la liste
  ne protège plus contre un accès après libération. `reservedBytes` ne compte pas la liste libre ;
  la limite, si. Un bloc sans entrée vivante est libéré aussitôt ; quand la moitié des octets d'une table est morte, la
  compaction parcourt l'index et déplace les entrées des blocs à moitié morts au bout du journal,
  puis les libère. `removeMap`, `clear` (partition partie) et `close` libèrent tout de suite.
- **Limite.** `NativeMemory` compte les octets réservés (blocs et index) sous `maxBytes`. Faute de
  place : compaction complète de la table, bloc plus petit, puis `spi.StoreFullException`, l'entrée
  restant inchangée. Pour une map persistante, `putAfter` réserve la place (bloc, index agrandi)
  avant d'appeler le journal : le refus a lieu avant la journalisation. Si le journal échoue, la
  réservation est rendue (bloc neuf libéré, index ramené à sa taille) et l'entrée reste inchangée.
  La compaction peut emprunter au-delà de la limite le temps de vider les blocs qu'elle libère.
- **Fils.** Un `ReentrantReadWriteLock` par partition : Legio sérialise déjà les appels d'une
  partition, le verrou rend le store sûr pour tout appelant. Toute libération se fait sous le
  verrou d'écriture ; `forEach` copie sous le verrou de lecture et appelle l'action hors verrou.
  Pour une map persistante, l'ajout au journal se fait sous le verrou d'écriture du store, qui
  garde la place réservée jusqu'à la publication : la place est réservée, ou le refus décidé, avant que
  l'enregistrement entre dans le journal. En `persistenceSync=always`, le `fsync` d'une écriture se fait
  hors de ce verrou (`inGroup`) ; celui d'un changement fait hors d'un groupe ou d'un lot le garde.
- **Empreintes.** `forEachVersion` ne donne pas de SHA-256 : la réconciliation (Merkle) lit la
  valeur par `get`, comme pour le store sur le tas, pour les partitions qu'un tour lit en entier. `version`,
  appelée avant chaque écriture pour tenir l'empreinte de la plage, ne copie que l'en-tête de l'entrée.
- **Compteurs.** Chaque table tient le nombre d'entrées vivantes, leurs octets de clé et de valeur
  et le nombre d'entrées à durée de vie : `size()` d'une map sans durée de vie et le rapport de
  stockage (`info()`, `/metrics`) les lisent sans parcourir les entrées. Le store des blocs
  délègue son parcours de versions au `forEachVersion` du store sous-jacent et ne lit que les
  références des maps à blocs.
- **Tests.** Le contrat commun des stores est `io.fginc.legio.testing.PartitionStoreContract`, dans les
  « test fixtures » du cœur ; il passe sur le store du tas, le journal et le store hors tas. Les
  classes de test du cœur (simulation comprise) sont aussi exposées à `legio-offheap` par la
  configuration `testOutput` du cœur : `OffHeapSimulationTest` fait tourner le cluster simulé sur le
  store natif.

### Protection split brain

Une map peut exiger une taille de cluster minimale (`MapConfig.minClusterSize`, `quorumOn` :
écritures par défaut, lectures, ou les deux). `internal.data.Quorums` la tient :

- **Compte.** Les membres de données de la vue locale (`ClusterView.dataMembers()` : `ALIVE` et
  `SUSPECT`, membres lite exclus, soi compris), relus à chaque appel. C'est la vue sur laquelle la
  table des partitions est calculée : un membre compté est aussi un propriétaire possible. Pas de
  délai de grâce propre : un membre quitte la vue une fois déclaré `DEAD` après `suspicionTimeout`, et
  y revient dès qu'une nouvelle le montre vivant. Les réservations de baseline ne comptent pas (un
  absent réservé n'est pas vu), le gel `FROZEN` non plus (il garde la table, pas la vue).
- **Appelant.** `MapService` (opération mono-clé, lot), `MapQueries` (requêtes) et les parcours
  (`size`, `page`, `clear`) vérifient avant d'envoyer, puis à chaque tour de nouvelle tentative :
  `QuorumException`, rien n'est envoyé. `PASSIVE` passe avant.
- **Exécutant.** Le primaire vérifie sous le verrou de partition, juste avant d'appliquer, à
  l'endroit où il vérifie `PASSIVE` et son époque : l'opération mono-clé reçoit `Refused` (motif
  lisible, sans nouvel essai ; `Failure` pour un appelant qui ne lit pas `Refused`). Un lot
  (`BatchRequest`) ou une requête (`QueryRequest`) revient entier dans `retry`, une page
  (`PageRequest`) revient vide, un parcours (`Scan`) échoue : rien n'est appliqué ni lu, et l'appelant échoue en `QuorumException` dès que sa
  propre vue manque de membres, ou au bout de `operationTimeout`.
- **Jamais refusé.** `Backup`, `Discard`, migrations (`Pull`, `HandOff`), indices, anti-entropie,
  expiration : la protection porte sur les opérations de l'application, pas sur la convergence des
  copies. Les écouteurs restent inscrits et les statistiques répondent.
- **Stockage externe.** Sans quorum pour les écritures, `WriteBehind` saute la file de la map,
  arrêt propre compris : le côté majoritaire a pu stocker depuis des valeurs plus récentes des
  mêmes clés, qu'un vidage tardif écraserait. La file reste copiée et se vide au retour, après
  fusion (une entrée de file plus récente de l'autre côté l'emporte). Un primaire sans quorum
  n'appelle pas `load` pour une opération qu'il refuserait.
- **Garantie.** Une opération protégée n'est appliquée que par un membre qui voit, sous le verrou,
  au moins `minClusterSize` membres de données. Avec une majorité stricte, deux côtés d'une coupure
  ne l'ont jamais en même temps ; une fois la coupure constatée par le côté minoritaire, aucune
  écriture n'y est acquittée et le retour ne fusionne que les écritures du côté majoritaire
  (`QuorumSimulationTest`). **Fenêtre** : avant d'avoir déclaré l'autre côté mort (sondages, puis
  `suspicionTimeout`), un côté minoritaire compte encore les absents et accepte ; ces écritures se
  fusionnent au retour comme toute écriture (dernière écriture gagne).
- **Maps sans protection.** Les deux côtés écrivent ; au retour, transferts (`Pull`, `HandOff`)
  puis anti-entropie Merkle fusionnent clé par clé au plus grand HLC (section 7) : l'écriture
  concurrente de l'autre côté disparaît sans erreur. Pour une autre résolution, la map règle
  son `ConflictResolver` (section 7).
- **Exposition.** `LegioMap.hasQuorum()` (`Maps.hasQuorum`), `ClusterInfo.quorums()` (une
  `QuorumInfo` par nom ou motif configuré, rendu en tableau `QUORUM`), `GET /info`, carte de la
  console web, jauges sans libellé `legio_quorum_protected` / `legio_quorum_missing`, et un
  avertissement à chaque perte (`Quorums` écoute `viewChanged`).

## 9. Calcul distribué (jalon 4)

- **Soumission.** Sur un membre qui active le calcul, `ComputeService` publie les interfaces
  `ClusterExecutor` et `ClusterJobs`. `TaskExecutor` place la tâche, reçoit son résultat et
  la replace si besoin. Après l’entrée du membre dans le cluster, `Jobs` surveille le registre
  `__legio.service:compute/jobs` qui contient la génération, le plan restant, le propriétaire
  et les résultats. En maintenance, le service refuse les nouvelles soumissions et garde
  la possibilité de publier le résultat d’un travail admis. Le cœur applique cette règle
  aux écritures de contrôle de tous les services et bloque toute écriture en mode passif.
  Chaque membre de données équipé du calcul tient à jour la liste de ses inscriptions à placer et la parcourt
  toutes les 200 ms via le scheduler. Une inscription terminée, ou en attente d'une échéance future, n'y est pas :
  elle y revient quand un écouteur local la voit changer ou à son échéance. Le registre n'est donc pas relu à
  chaque passage. L'écouteur (`ServiceMaps.listenPrimary`) signale aussi les partitions dont le contenu a changé
  sans événement : le membre en devient primaire, y fusionne une autre copie ou la vide ; leurs clés sont alors
  relues. Par sécurité, une relecture complète a lieu toutes les 30 s.
  Avec `ComputeOptions.JOB_RETENTION`, le même passage retire les jobs terminés depuis assez longtemps. L'inscription porte
  l'heure de sa fin, et chaque job attend son retrait comme une tâche différée attend son heure : il n'y a pas de parcours en
  plus. Un passage en retire 50 au plus, par la même écriture conditionnelle que `remove`, et répartit les autres sur les
  passages suivants. Un lot durable n'est jamais retiré ainsi : sans son job, il repartirait ou passerait pour annulé.
  Un remplacement conditionnel réserve le travail. Un autre valide son résultat et l'étape
  suivante ensemble. Le changement de génération écarte les réponses tardives après suppression.
  La disparition du propriétaire rend l'étape à nouveau exécutable. L'inscription porte aussi la
  génération de son processus : redémarré sous la même identité, il reste dans la vue mais n'exécute
  plus rien, et sa réservation tombe. Pour une tâche périodique, la réservation
  consomme l'échéance. Un service qui perd sa partition reçoit une interruption et libère sa
  réservation à la sortie du code. Ces garanties sont celles des maps en mode AP.
- **Tâches différées et périodiques.** Cron, délai, fréquence fixe et délai fixe passent par ce même examen des
  clés primaires : il n'y a qu'un planificateur. Une tâche différée est un `JOB` dont l'échéance est future. Une
  tâche périodique est un `CRON` dont le champ `cron` garde le texte du `Schedule` (`@rate PT30S PT0S` par exemple), et
  dont le champ `result` garde les dix dernières exécutions (`Runs`). `Timing` calcule l'échéance suivante : depuis
  l'échéance précédente pour cron et la fréquence, ce qui rattrape les retards dans l'ordre, depuis la fin de
  l'exécution pour le délai. À la réconciliation de deux copies de la même inscription périodique, une annulation l'emporte.
- **Calcul détaché.** `submitDetached` écrit la même inscription, plus le soumetteur, les droits et
  l'empreinte SHA-256 de la définition (`JobDefinition.Encoded`). L'écriture demande `QUORUM` depuis un
  membre de données (au moins deux copies dès qu'il y a une copie de secours) et `AVAILABLE` depuis un
  membre lite. Rejouer la demande compare l'empreinte, puis réécrit l'entrée à l'identique au même niveau :
  un reçu confirme toujours les copies, même quand la première demande n'y était pas parvenue.
  `cancel` remplace l'entrée par un état terminal sans tâche, ce qui écarte tout résultat tardif.
  Le résultat final passe par `JobResults` sur son propre thread. Le producteur vérifie la relecture
  des octets et leur décodage. Pour une `ClusterJobs.MapOutput`, il contrôle aussi le nombre de
  lignes via `Maps.size`. Une écriture conditionnelle enregistre la valeur ou la référence (256 Kio
  au plus), l’échéance de lecture et `SUCCEEDED`. Chaque lecture contrôle à nouveau les droits,
  la date et, le cas échéant, la taille de la map. Le primaire remplace conditionnellement la valeur
  expirée par une inscription `EXPIRED` sans charge utile. Les métadonnées restent réservées
  jusqu’à `remove` afin que rejouer une soumission ne relance jamais un calcul expiré.
- **Un seul côté d'une coupure** (`internal/cluster/Majority`). Seul le côté qui voit **plus de la moitié
  des membres de référence** poursuit les calculs détachés. Rien d'autre ne dépend de cette règle : ni
  `submit` et `submitPlan`, ni tâches périodiques et services, ni datasets, streams et maps.
    - *Référence.* La liste des processus de données (identité et génération) sur lesquels le cluster compte,
      avec un numéro de version. Chaque membre de données publie la sienne dans l'attribut réservé
      `legio.cluster.reference` ; la version la plus haute l'emporte. Un membre en maintenance compte, un
      membre *lite* ne compte pas, mais il applique la règle à ce qu'il voit.
    - *Départs certains.* Un processus parti proprement (`LEFT`), redémarré (génération plus haute) ou
      remplacé à son adresse ne tourne plus : il sort du compte aussitôt. Un membre déclaré mort est peut-être
      seulement injoignable : il reste compté.
    - *Changement.* Sur le côté autorisé, le plus petit uuid propose comme référence les membres de données
      qu'il voit : les nouveaux entrent, les morts sortent. Cinq membres peuvent ainsi tomber un à un jusqu'à
      deux. Tant que plus de la moitié de l'ancienne référence n'a pas publié la proposition, un côté doit
      réunir la majorité des **deux** listes. Un membre soutient une seule proposition par version. Deux
      côtés ne peuvent donc pas s'appuyer l'un sur l'ancienne, l'autre sur la nouvelle. Si les voix se
      partagent, tous retiennent la même proposition une fois réunis.
    - *Premier démarrage.* Un processus qui ne connaît aucune référence se compte seul, puis adopte celle du
      cluster qu'il rejoint. Un cluster d'un membre et un redémarrage complet repartent ainsi sans attendre.
    - *États.* Majorité sans suspicion : autorisé. Majorité seulement avec des membres `SUSPECT`, ou
      propositions concurrentes : rien ne démarre ni ne se publie, rien n'est interrompu. Sinon : suspendu.
      L'étape en cours est interrompue, son résultat écarté, et `status` répond `SUSPENDED` avec les membres
      manquants. L'inscription reste telle quelle. Au retour, le propriétaire libère sa réservation et
      l'étape recommence.
    - *Écritures.* Réservations, étapes validées, publications, annulations et retraits d'un calcul détaché
      demandent `QUORUM` (`AVAILABLE` quand il reste trop peu de membres de données). Avec une copie de
      secours, un coordinateur isolé ne peut donc rien publier, même avant de se savoir isolé.
    - *Réconciliation.* La map des jobs a sa propre règle (`Maps.Precedence`), pour les seuls calculs
      détachés : un succès l'emporte, puis une annulation, puis la tentative la plus récente, puis l'étape la
      plus avancée, puis la dernière écriture. Entre deux soumissions du même identifiant, la plus récemment
      acceptée l'emporte.
    - *Hors garantie.* Pendant les premières secondes d'une coupure, avant les premières suspicions, les deux
      côtés peuvent exécuter la même étape ; un côté qui détient assez de copies peut même publier. La
      réconciliation n'en garde qu'un. La référence vit en mémoire : un membre redémarré pendant qu'il est
      isolé fonde son propre cluster, et une majorité de membres redémarrés pendant la coupure puis passés de
      l'autre côté peut laisser deux côtés actifs. Un job dont toutes les copies sont du côté suspendu est
      inconnu de l'autre côté, qui accepterait un nouveau job sous le même identifiant.
- **Réservation orpheline.** Pour tous les calculs nommés : jobs attachés ou détachés, tâches périodiques et services
  lancés par `ClusterJobs.service` (et non les services de membre). Après une coupure, une ancienne
  copie peut réapparaître et désigner un membre vivant qui n'exécute plus rien. Le membre qui détient
  l'inscription interroge ce propriétaire toutes les 5 s (`JobClaim`) et libère la réservation s'il ne
  la reconnaît pas. La question nomme la soumission, la tentative et le propriétaire : deux côtés d'une
  coupure peuvent faire la même tentative. Un silence ne libère rien. Un job reprend à l'étape en cours,
  un service redémarre, et une tâche périodique attend sa première échéance à venir, car les précédentes ont
  peut-être eu lieu.
- **Observabilité.** Les métadonnées de corrélation sont ajoutées en fin de `TaskRequest`.
  Un ancien appel sans métadonnées reste exécutable. Les messages 82 et 83 de `TaskMonitor`
  consultent le journal borné de l’exécuteur sans soumettre de tâche. Voir le
  [guide du suivi des tâches](guides/compute-history.fr.md#suivre-les-tâches-et-mesurer-leurs-ressources).
- **Protocole** (`ComputeMessages`). `TaskRequest` est accepté ou refusé tout de suite
  (`TaskAnswer`) ; la tâche tourne ensuite et son membre renvoie `TaskResult` à l'appelant.
  `TaskCancel` l'interrompt. Une tâche longue n'occupe donc aucun appel réseau en attente, et le
  délai d'appel (`callTimeout`) ne borne pas sa durée.
- **Placement.** `submit` distribue les tâches entre les exécuteurs disponibles et
  `broadcast` les contacte tous. `submitToMembers` passe par le même chemin que `broadcast` pour une
  collection ou pour les exécuteurs retenus par un `Predicate<MemberInfo>`, évalué une fois chez
  l'appelant. `submitToMember` cible un exécuteur et `submitToKeyOwner`
  exige que le primaire puisse exécuter la tâche. Le placement réessaie jusqu’à
  `operationTimeout`. L’option `liteMember` concerne uniquement le stockage.
- **Reprise.** Le service écoute `MembershipListener` : quand le membre d'une tâche quitte la vue, la
  tâche est replacée (sur un autre membre, ou sur le nouveau primaire de la clé), ou échoue si elle
  visait ce membre. Chaque placement a son propre identifiant, unique dans le processus de
  l'appelant, et les messages portent la génération de ce processus : la réponse tardive d'un ancien
  placement est ignorée, même par un appelant redémarré sous la même identité, qui recompte ses
  identifiants depuis 1. Exécution **au moins une fois**. Côté exécutant, une tâche dont l'appelant
  quitte la vue est interrompue ; celles d'un appelant redémarré aussi, mais pas celles de son
  nouveau processus.
- **Suivi.** L'exécutant garde le résultat d'une tâche finie et le renvoie, avec des pauses
  croissantes jusqu'à `callTimeout`, tant que l'appelant ne l'a pas acquitté, reste dans la vue et
  n'a pas redémarré. L'appelant demande où en sont ses placements (`TaskStatus`) quand l'exécutant
  ne s'est pas manifesté depuis `callTimeout` ; la réponse (`TaskStates`) porte les résultats déjà
  prêts. Un exécutant qui ne connaît plus la tâche, ou qui ne répond plus depuis `operationTimeout`
  tout en restant dans la vue (lien coupé), fait replacer la tâche, ou échouer avec
  `UnknownOutcomeException` une tâche qui visait ce membre : elle a pu s'exécuter. L'appelant
  n'attend donc jamais sans fin. Une tâche de groupe (`submitToMembers`) échoue aussi avec
  `UnknownOutcomeException` quand son membre part après l'avoir reçue, ou quand la réponse à une
  demande de placement s'est perdue. Une demande jamais partie ou refusée ne laisse aucun doute.
- **Map/reduce** (`aggregate`). Une sous-tâche par membre de données, pour les partitions dont il
  est primaire selon l'appelant. Le membre calcule une partition s'il en est primaire, et ne rend son
  résultat que s'il l'est encore après le calcul. L'appelant range les résultats par numéro de
  partition (le premier gagne) et replanifie les partitions manquantes sur leurs primaires actuels,
  jusqu'à en avoir exactement une par partition : ni partition comptée deux fois, ni partition
  oubliée. La réduction se fait chez l'appelant, dans l'ordre des partitions.
- **Exécution.** Un thread virtuel par tâche, jamais le thread du transport ; au plus
  `taskConcurrency` tâches à la fois par nœud (sémaphore). L'exécution passe par `TaskRuntime` :
  Java par défaut (classes résolues par le chargeur de classes du nœud, donc présentes sur son
  classpath) ; d'autres langages (Python via GraalPy ou workers CPython) dans des modules séparés.
- **Classes livrées** (`Applications`). Une application range ses fichiers `.class` dans la map
  interne `__legio.service-data:compute/apps` (`deploy`, immuable par identifiant), puis enveloppe ses tâches
  (`task`), traitements (`processor`) et mappers de map/reduce (`mapper`) : l'enveloppe porte le
  nom de l'application et les octets du code. Le membre qui l'exécute charge l'application une fois
  (chargeur enfant d'abord, parent = celui du cœur) et désérialise le code, puis lit les valeurs de
  la map et écrit le résultat avec ce chargeur comme chargeur de contexte : une classe de valeur
  peut venir avec l'application. Le filtre de désérialisation reconnaît la classe exacte
  du chargeur déclaré par `DeploymentTrust`. Les déploiements refusent le paquet `io.fginc.legio`
  et les arborescences `io.fginc.legio.api`, `io.fginc.legio.spi`, `io.fginc.legio.internal`, `io.fginc.legio.engine`,
  `io.fginc.legio.compute` et `java`. `legio-console` expédie ainsi ses tâches de
  calcul (`ComputeTasks` et `Order`, identifiant `legio-console-<empreinte SHA-256>`) avant chaque
  commande : un `legio-server` les exécute sans avoir les classes de la console.
- **Retrait des applications.** La valeur rangée est un record `Bundle` : les classes et la date de
  déploiement (horloge logique hybride du membre qui déploie). `undeploy` retire l'entrée et lâche le
  chargeur local ; `list` lit les bundles et en donne le résumé (`Application`) ; `retain(préfixe, n)`
  retire les versions d'un préfixe au-delà des n plus récentes (date HLC, puis identifiant). Les autres
  membres apprennent le retrait par les **événements de la map** (section 6, écouteurs) : un membre
  enregistre un écouteur sur `__legio.service-data:compute/apps` avant de garder son premier chargeur, et retire
  le chargeur de toute clé qui change ; une perte d'événements (`onLost`) vide tout le cache, que les
  tâches suivantes rechargent. Un compteur de changements couvre la course entre la lecture du
  bundle et la mise en cache : si un événement est arrivé entre les deux, le chargeur sert à cet
  appel mais n'est pas gardé. Une tâche en cours garde son chargeur jusqu'à sa fin ; une tâche qui
  démarre après le retrait lit la map, n'y trouve rien et échoue (« Application not deployed »).
  Aucune scrutation. La console retire ses anciennes versions quand elle en range une nouvelle
  (`retain("legio-console-", 1)`) ; `legio-server` expose `GET /applications` et
  `DELETE /applications/{id}` à l'opérateur, et `legio` les commandes `apps` et `undeploy`.

### Datasets (jalon 6)

`Datasets.on(legio)` donne des `Dataset<T>` et `KeyedDataset<K, V>` **paresseux** : une transformation
ajoute un nœud au plan logique (`DatasetPlan`), seule une action (`collect`, `count`, `reduce`,
`foreach`, `saveToMap`…) lance un job. Il n'y a **pas de driver** : le membre qui lance l'action
coordonne le job, et un autre membre le reprend s'il disparaît.

- **Plan en étages.** `StagePlanner` coupe le plan à chaque shuffle (`reduceByKey`, `groupByKey`,
  `partitionBy`, `distinct`, `repartition`, `join`) et produit un `JobPlan` : une liste d'étages
  (`Stage`) numérotés, chacun avec ses entrées (`MapInput`, `SliceInput`, `ShuffleInput`, `BroadcastInput`), sa sortie
  (`ShuffleOutput` ou `ResultOutput`, toujours la dernière) et un **pipeline opaque** : les opérations
  Java fusionnées de l'étage, sérialisées par `TaskCodec`. `legio-dataset` ne lit jamais ce
  pipeline ; il le passe au `DatasetRuntime` (Java : `JavaDatasetRuntime`). `explain()` affiche les étages.
  Une étape Dataset d'un workflow joint à chaque pipeline un `StageCode`, la référence de son code figé : chaque
  membre l'ouvre pour décoder et calculer l'étage avec ces classes, au lieu des siennes. Une étape d'export y met un
  puits qui ne porte que le nom de sa destination : le membre qui écrit l'ouvre, avec ses classes et ses mots de passe.
  Un workflow décrit en YAML ne fige qu'une classe témoin : ses étapes toutes faites viennent des membres. Son
  compilateur réunit les étapes légères dans un même plan et ne garde un résultat que s'il a demandé un échange entre
  membres ou si plusieurs étapes le lisent.
- **Tâches.** Le coordinateur envoie les partitions manquantes du premier étage incomplet, regroupées
  en tâches de calcul (`Compute.submit` sur un membre, section 9). `JavaTaskRuntime` appelle le contrat
  `MemberContext.BinaryTask`. Son implémentation `JavaDatasetRuntime.Task` appelle `DatasetEngine.execute`, qui rend un `TaskOutcome` par
  partition : `Done`, `NotServed` (ce membre n'est plus primaire d'une partition de map) ou
  `FetchFailed` (une sortie de shuffle lue n'existe plus).
- **Localité.** `Node` place les tâches avec `LocalityPlacement` : une partition lue dans une map sur
  son primaire ; une partition de shuffle sur le membre qui garde le plus d'octets de ses blocs
  (`TaskDone.sizes`), à égalité son primaire ; sans ces tailles (job repris), un shuffle `likeMaps`
  sur le primaire de la partition, le reste sur les membres les moins chargés. Un membre prend au
  plus deux fois sa part des partitions d'une manche ; les partitions aux plus gros enjeux choisissent
  d'abord. `DefaultPlacement` (répartition égale, sans regarder les données) reste la référence.
  Chaque membre compte les octets de shuffle écrits, lus en local et lus à distance
  (`DatasetEngine.stats()`, public par `Datasets.localStats()`).
- **Co-partitionnement.** `DatasetPlan.partitionedBy()` dit comment les entrées d'un plan sont déjà
  réparties par clé : `likeMaps` pour une map, le partitionnement d'un `Exchange` ou d'un `Join`,
  celui du parent après une opération qui garde les clés (`Op.keepsKeys()` : `mapValues`, `filter`),
  inconnu sinon. `StagePlanner` lit sur place, dans l'étage de la jointure, chaque côté déjà réparti
  comme elle (même partitionnement, même nombre de partitions) : la source `JoinedInPlace` ouvre les
  entrées de chaque côté (`Side` : source, opérations, nombre d'entrées) et joint par octets de clé.
  Deux maps se joignent ainsi en un étage sans shuffle, sur les primaires ; un `partitionBy` vers le
  partitionnement déjà en place ne fait rien. `JobPlan` et le moteur ne changent pas. Les clés d'un
  shuffle voyagent sous leur forme stockée (`StoredKeys`, avec le cadre d'affinité d'une
  `AffinityKey`) : `likeMaps` les place donc là où les maps les placent, et `fromMap` relit les clés
  à affinité.
- **Jointure par diffusion.** `broadcastJoin` écrit son petit côté dans un shuffle d'une seule partition,
  que l'étage du grand côté lit en entier dans chaque tâche (`BroadcastInput(shuffle, maxBytes)`). La
  première tâche d'un membre le lit et en fait une `BroadcastTable` : les octets des enregistrements et
  un index par clé, partagés par ses tâches, qui décodent les valeurs qu'elles trouvent. Le petit côté
  suit donc le lignage : perdu avec un membre, il est recalculé, et une tâche déplacée le relit. Le
  coordinateur compare `TaskDone.sizes` à `maxBytes` avant chaque manche de l'étage et fait échouer le job
  au-delà (`BroadcastTooLarge`) ; après une reprise, où ces tailles manquent, le petit côté est recalculé.
  Le soumetteur relance alors le plan avec des jointures ordinaires si `BroadcastLimit.fallback`, sauf vers
  un puits qui a pu recevoir des partitions. `ReleaseJob` et le balayage périodique libèrent les copies
  avec les sorties. Un tel étage n'est pas adapté, et sa localité ignore le petit côté.
- **Reprise par mandat.** Pour `countRecoverable` et `collectRecoverable`, Dataset
  écrit le plan au quorum sous une clé dérivée de l’identifiant et de son empreinte.
  Le registre valide sa référence, le premier état et le mandat dans une seule décision.
  Un exécuteur consulte l’index des jobs actifs chaque seconde. Le départ du responsable
  ou l’expiration de son bail autorise une tentative de reprise. Après vérification du plan,
  le candidat doit obtenir un nouveau mandat par remplacement conditionnel du dernier état.
  Chaque validation compare aussi la révision, y compris pour publier les références aux
  résultats répliqués au quorum. Un exécuteur vérifie les clés des maps réservées chaque
  minute et élimine les tentatives écartées par une décision définitive. Les références
  validées restent accessibles pour les soumissions répétées.
- **Suivi ordinaire.** L'état du job (`JobState` : propriétaire, bail, partitions faites, erreur) vit
  dans la map réservée `__legio.service:dataset/jobs`, écrit par remplacement conditionnel : quelques Kio,
  réécrits à chaque vague et à chaque renouvellement du bail. Le plan est écrit une fois, à la
  soumission, dans `__legio.service:dataset/plans` (même clé) ; le coordinateur qui reprend le job l'y relit.
  Une tâche de l'étage résultat écrit ses enregistrements dans `__legio.service:dataset/results` (`ResultStore`)
  par morceaux de 256 Kio (clé `job/partition/run/morceau`, écriture en quorum quand c'est possible,
  un run aléatoire par exécution pour qu'une tâche relancée ne mélange jamais ses morceaux à ceux
  d'une autre) ; sa réponse, puis l'état, ne portent que le run et le nombre de morceaux. Le
  soumetteur relit les morceaux à la fin ; une partition dont un morceau manque est recalculée. Les
  morceaux d'une réponse perdante sont effacés aussitôt, ceux du job une fois le résultat lu ; un
  balayage toutes les 10 s efface ceux qu'aucun job en cours ou fini ne compte plus.
  Le coordinateur renouvelle son bail (10 s) toutes les 2 s. Chaque membre de données parcourt ses
  clés primaires chaque seconde et reprend un job dont le propriétaire a quitté la vue ou dont le bail
  a expiré. Une écriture à l'issue inconnue est relue : faite si l'état écrit est là, retentée si
  l'ancien y est encore, perdue (un autre coordinateur a pris la main) sinon. Le soumetteur qui perd
  la main attend la fin du job dans son état. Un job fini reste dans la map 10 min pour le suivi, allégé
  par son soumetteur une fois le résultat lu (résultats et données annexes retirés), puis est effacé.
- **Shuffle et lignage.** Une tâche de map écrit ses enregistrements (clé, valeur en octets) dans le
  `ShuffleStore` de son membre, un bloc par partition de réduction, sous un `OutputId` (job, shuffle,
  partition de map, tentative). Les réducteurs lisent les blocs par plages : `FetchBlocks` demande,
  pour chaque sortie d'un membre, au plus `max` octets à partir d'un décalage, `Blocks` rend ces
  plages et la taille de chaque bloc. La première plage de chaque bloc vient d'une requête par membre,
  les suivantes bloc par bloc, à mesure que la fusion les consomme. La plage vaut la part de la tâche
  dans le budget (`shuffleMemory / taskConcurrency`) divisée par le nombre de blocs, de 4 Kio à 1 Mio ;
  un enregistrement plus grand est lu en entier. Un bloc perdu en cours de lecture (membre parti,
  fichier illisible) est noté par la tâche, qui rend `FetchFailed` quoi qu'ait fait le pipeline de
  l'erreur. Une
  sortie dont le membre quitte la vue, ou signalée par un `FetchFailed`, est retirée de l'état : le
  coordinateur la recalcule depuis le plan, puisque le premier étage incomplet est toujours rejoué
  d'abord. Les réductions déjà finies sont gardées : la sortie recalculée doit donc être la même,
  enregistrement pour enregistrement. Une tâche lit les entrées d'une partition de map dans l'ordre de
  leurs clés, le même sur chaque copie ; la répartition tourniquet (`repartition`, `union`), qui envoie
  chaque élément au seau de son rang, envoie ainsi chaque élément au même seau. Une tâche ne reçoit
  que les tranches de `fromCollection` de ses partitions. `ReleaseJob` libère les sorties d'un job fini ; un balayage toutes les 10 s libère celles
  des jobs qui ne tournent plus.
- **Shuffle trié, débordement sur disque.** `Node` prend un `SortedShuffleStore` : un écrivain garde
  ses enregistrements en mémoire ; quand le budget du nœud (`DatasetOptions.SHUFFLE_MEMORY` : tampons des écrivains
  et sorties gardées en mémoire) est dépassé, il trie son tampon (partition de réduction, puis clé en
  octets non signés) et l'écrit dans un fichier de lot. Au `commit`, une sortie qui tient reste en
  mémoire. Sinon, chaque tâche fusionne les lots consécutifs par groupes de 32 au plus, en plusieurs
  passes si nécessaire. Elle garde un tampon de 64 Kio et un enregistrement par lecteur, puis ferme
  les lecteurs et efface les lots du groupe. La dernière passe produit un fichier par sortie (un bloc
  par partition, index des décalages en mémoire). Chaque bloc est trié par clé, les clés égales dans
  l'ordre d'écriture. `records` fusionne les blocs par curseurs (`BlockRecords`, une plage de chaque bloc à
  la fois ; à clé égale, dans l'ordre donné) et rend un `SortedRecords` : `StagePipeline` combine alors une clé à la fois (`reduceByKey`, `groupByKey`,
  jointure par fusion) au lieu de tout regrouper dans une table. Un fichier illisible rend la sortie
  perdue : `read` répond `null`, le réducteur rend `FetchFailed` et le lignage la recalcule. Le
  pré-agrégat côté map de `reduceByKey` garde au plus 100 000 clés, puis envoie ce qu'il tient.
- **Exécution spéculative.** Une manche n'attend plus toutes ses tâches d'un bloc : le coordinateur
  prend les réponses au fil de l'eau. Quand `speculationQuantile` (75 %) de ses partitions sont
  faites, une tâche qui tourne depuis plus de `speculationMultiplier` (1,5) fois la durée médiane des
  tâches finies, et plus de `speculationMinDelay` (1 s), est relancée une fois sur le membre de données
  le moins chargé de la manche, sous une nouvelle tentative (`Speculation`, fonction pure ; les attentes
  passent par le `Scheduler`). La première réponse d'une partition gagne, comme toujours ; la manche
  finit quand tout ce qu'elle a envoyé est fait et annule ce qui tourne encore (interruption, la sortie
  en cours est abandonnée). Une sortie déjà validée par le perdant n'est jamais lue (sa tentative
  n'est pas dans l'état) : quand sa réponse arrive après celle du gagnant, le coordinateur la fait
  libérer aussitôt (`ReleaseOutput` au membre qui la garde) ; une tâche annulée avant de répondre garde
  la sienne jusqu'à `ReleaseJob`. Les `sideData` retenues sont celles du gagnant :
  les accumulateurs comptent une fois. Un étage qui lit une map n'est pas copié (seul le primaire sert).
- **Exécution adaptative.** Avant la première manche d'un étage qui ne lit que des shuffles, si la
  taille de chaque bloc de chaque sortie lue est connue (`TaskDone.sizes`), le coordinateur décide une
  `Adaptation` : les partitions sont rangées par membre qui garde le plus de leurs octets et
  regroupées dans l'ordre jusqu'à `targetPartitionBytes` (borné pour garder une tâche par membre et
  par cœur) ; les vides vont ensemble ; une partition de plus de `skewFactor` fois la médiane et de plus
  de `skewMinBytes` est coupée en morceaux par un hachage de la clé indépendant de celui du shuffle.
  Chaque groupe ou morceau est une *unité*, numérotée de 0 ; l'unité remplace le numéro de partition
  dans `done`, dans l'`OutputId` de ses sorties et dans `TaskOutcome`. La décision (groupe de chaque
  partition, morceaux de chaque groupe, en entiers variables : environ un octet par partition, ni
  taille ni membre) est ajoutée à la fin de `JobState` (`adaptations`, lu par `Wire.appended`) **avant**
  l'envoi de toute tâche de l'étage : un repreneur la suit ; un job repris avant elle, sans les tailles,
  tourne comme prévu. Une `TaskSpec` porte en fin de corps la description de ses unités ; la tâche
  lit les blocs de toutes les partitions de l'unité et les fusionne (`ShuffleStore.records`), et un
  morceau filtre ses clés (`Pieces`, qui garde l'ordre d'un `SortedRecords`). Toutes les valeurs d'une
  clé sont dans la même unité : réductions, groupes et jointures restent exacts. Une unité est placée
  comme sa première partition par la `TaskPlacement` du nœud ; les morceaux d'une partition vont aux
  membres suivants. `JobPlan`, son codage et les messages ne changent pas. Réglages :
  `AdaptiveExecution` dans `LegioConfig` (variables `LEGIO_DATASET_*`), lus par le seul coordinateur ;
  compteurs du coordinateur : `Datasets.adaptiveStats()`.
- **Garanties.** Chaque partition du résultat est comptée exactement une fois (la première réponse
  d'une partition gagne) ; les fonctions de l'application tournent **au moins une fois** (une
  partition peut être recalculée). Les écritures de `saveToMap` et `foreach` doivent donc être
  idempotentes. Le résultat d'un `collect` est rassemblé chez le soumetteur : il doit tenir dans son tas.
- **Sources et puits externes.** Le SPI public `DataSource<T, S>` liste des *splits* sérialisables
  (`splits()`, appelé une fois par le soumetteur) et lit une split sur un membre (`read(split,
  filter, task)`) ; `DataSink<T>` écrit une partition (`write(writeId, partition, elements, task)`),
  encadrée par `prepare` et `commit` sur le soumetteur. `Datasets.read` encadre chaque split
  (`SplitRecords` : marqueur, membres préférés, split sérialisée) dans une `SliceInput` d'un
  enregistrement par partition ; le pipeline la décode (`StagePipeline.Splits`). `LocalityPlacement`
  place une partition sur un membre que sa split préfère (uuid, `hôte:port` ou hôte) s'il est là.
  `DatasetRuntime.run` ne donne pas son numéro à une tâche : quand un puits ou un cache rangé
  (`Storing`) en a besoin, `StagePlanner` ajoute une dernière `SliceInput` qui porte le numéro de
  chaque partition et enveloppe la source dans `StagePipeline.Numbered`, qui le lit et le passe dans
  le `Context` de la tâche (`Context.partition`) ; un seul mécanisme sert aux deux, une seule tranche
  quand un étage range un cache et écrit dans un puits. Toutes les sources s'ouvrent avec ce
  `Context` (les côtés d'une jointure sur place et le lignage d'un cache compris) : une source externe
  peut donc être mise en cache, et un cache écrit dans un puits. `JobPlan`, le
  codec et le moteur ne changent pas ; l'état du job grossit des splits encadrées et d'une dizaine
  d'octets par partition. Une partition pouvant tourner deux fois, un puits l'écrit **une fois** :
  fichier temporaire caché renommé sans remplacement (CSV, Parquet), ligne marqueur
  `(write_id, part)` dans la même transaction (JDBC). `Dataset.write(id, sink)` relance un même export : il
  exige `DataSink.repeatable()`, dont les trois appels reprennent où l'exécution précédente s'est arrêtée
  (l'état est dans la destination : noms cachés et `_SUCCESS` pour les fichiers, table de suivi en JDBC).
  Deux exécutions doivent alors répartir les éléments de la même façon. Le job ne lit donc
  pas les caches, et `StagePlanner` numérote les étages qui ne lisent que des shuffles, ce qui les exclut de
  l'adaptation : regrouper ou couper leurs partitions changerait les rangs d'un tour de rôle et ce que voit
  `mapPartitions`. `Filter` (colonne comparée à une constante
  ou à `null`, `and`, `or`, `not`, logique à trois valeurs) est déclaratif : `Dataset.where` donne à la source les
  conjoints qu'elle `accepts` (élagage des row groups par min/max et nombre de `null` en Parquet ; en JDBC, un `WHERE`
  au moins aussi large, retesté par le membre car la base compare selon ses collations et ses types)
  et garde les autres en filtre ordinaire. Les modules `legio-dataset-csv`, `legio-dataset-jdbc` et
  `legio-dataset-parquet` (lecteur et écrivain Parquet maison : Thrift compact, RLE/bit-packing,
  dictionnaire, Snappy maison, gzip du JDK) ne dépendent que du cœur et de slf4j, plus FastCSV pour le CSV.
  CSV et Parquet partagent `legio-dataset-files` (`PartFiles` : nommage et validation des fichiers). Le lecteur Parquet
  décode à la demande, page par page : chaque colonne lue (celles de `ParquetSource.columns`, plus
  celles que lit le filtre, retirées des lignes après le test) tient une page décodée et son
  dictionnaire, quelle que soit la taille du row group ; les autres colonnes ne sont pas lues. Il
  traite le fichier comme une entrée non fiable : toute taille lue est bornée avant l'allocation (taille
  du fichier, taux maximal du codec, `ParquetLimits` : valeurs décodées tenues à la fois par toutes
  les colonnes lues, octets d'une page ; deux colonnes ne partagent pas les mêmes octets), le Thrift
  compact est lu sur 64 niveaux au plus ; un fichier fautif lève une
  `ParquetFormatException` (une exception de la tâche, qui fait échouer le job au lieu de passer
  la partition à un autre membre).

**Points d'extension.** Les étapes suivantes du jalon s'y branchent sans changer la conception :

| Besoin | Interface | Contrat |
|---|---|---|
| Localité des tâches | `TaskPlacement.assign(stage, partitions, view)` | Rend des `Assignment(member, partitions)`. `View` donne les membres de données, le primaire de chaque partition, les partitions faites par étage avec le membre qui garde chaque sortie et la taille de ses blocs (`TaskDone.sizes`, connue du seul coordinateur qui l'a reçue, vide après une reprise) et le parallélisme par membre. Un étage qui lit une map doit rester sur les primaires. `DefaultPlacement` est le défaut ; `Node` choisit l'implémentation. |
| Co-partitionnement | `JobPlan.Partitioning(likeMaps, partitions)` | `likeMaps` envoie un enregistrement dans la partition qu'a sa clé dans toute map (`partitionOf`), ce qui aligne un shuffle sur les maps. Le planificateur décide qu'un échange est inutile ; `JobPlan` et le moteur ne changent pas. |
| Shuffle trié, débordement sur disque | `ShuffleStore` (`writer`, `read` d'une plage de bloc, `records` sur des `BlockSource`, `release` d'un job ou d'une sortie, `jobs`) et `ShuffleStore.Writer` (`add`, `commit`, `abort`) | Une sortie n'est visible qu'après `commit`, qui rend la taille de chaque bloc ; `records` relit des blocs dans l'ordre donné, une plage de chacun à la fois. `Node` prend `SortedShuffleStore` (trié, déborde sur disque, `records` rend des `SortedRecords`) ; `MemoryShuffleStore` (ni tri ni disque) sert aux tests. |
| Accumulateurs | `DatasetRuntime.run(...)` rend des `sideData` | Octets libres par partition, gardés une fois par (étage, partition), ceux de la sortie retenue, rendus au soumetteur dans `JobResult.sideData`. Un accumulateur y fusionne ses valeurs, sans double compte à la reprise. |
| Variables broadcast | Pipeline opaque, décodé par `JavaDatasetRuntime` | Une valeur partagée est écrite une fois dans une map réservée et le pipeline n'en porte que l'identifiant ; le runtime la résout au décodage et la garde par membre. `internal.dataset` n'en sait rien. |
| Sources et puits externes | `DataSource` (`splits`, `read`, `accepts`, `describe`) et `DataSink` (`prepare`, `write`, `commit`), paquet `io.fginc.legio` | Sérialisables, voyagent dans le pipeline. Une split peut nommer ses membres préférés. `read` reçoit la part du filtre que `accepts` a prise, et doit l'appliquer ; un itérateur `AutoCloseable` est fermé à la fin de la partition. `write` peut être appelé plusieurs fois pour une partition et doit n'en garder qu'une ; `commit` tourne sur le soumetteur une fois toutes les partitions écrites. Un puits `repeatable()` accepte que toute la séquence recommence avec le même `writeId`. Les fixtures `DataSinkContract` de `legio-dataset-client` le vérifient. |

**Variables partagées.** `Broadcast` et `Accumulator` (paquet `io.fginc.legio`) sont sérialisables et
capturés par les fonctions. `JavaDatasetRuntime` décode chaque pipeline avec un `resolveObject` :
un `Broadcast` reçoit sa valeur du `BroadcastStore` du membre (map réservée
`__legio.service:dataset/broadcasts`, octets de sérialisation Java, lus une fois puis gardés en mémoire, les
64 derniers ; les tâches qui attendent la même valeur passent par le `Scheduler`), un `Accumulator`
devient une copie à zéro pour cette partition. Les copies modifiées reviennent en `sideData`
(identifiant, valeur sérialisée) ; `Datasets` les fusionne, à la fin de l'action, dans les
accumulateurs qu'il a créés (références faibles par identifiant). Aucun message nouveau.

**Suivi des jobs.** Le registre fournit les jobs avec reprise et leur mandat courant.
Pour les autres jobs, `Datasets.jobs()` (`DatasetJob`, en lecture seule) lit les états de
`__legio.service:dataset/jobs` sur tous les membres (`Maps.entries`) et en tire, par étage, les tâches faites
(les entrées de `done`, quelle que soit leur clé) sur le total (partitions de l'étage, ou unités de son
`Adaptation` s'il a été adapté), et combien chaque membre en a fait.
`JobState` porte en fin d'encodage le soumetteur et la date de soumission (`Wire.appended` : un état
sans eux montre son propriétaire et une date inconnue). Rien par tâche ni par partition de plus dans
l'état : la progression avance à chaque écriture de l'état par le coordinateur, à la fin de chaque
vague de tâches, et les tâches en cours ne sont pas montrées. Le soumetteur allège l'état fini qu'il
a lu (`withoutResults`) au lieu de l'effacer ; le coordinateur qui l'a repris le laisse tel quel. Le
balayage existant l'efface 10 min après sa fin. `legio-server` le sert en JSON (`DatasetsApi`,
opérateur seulement) et la console l'affiche (**Calculs**, onglet **Exécutions**). Aucun message nouveau.

**Cache.** `cache()` / `persist()` enveloppe le plan dans un nœud `DatasetPlan.Cached` (identifiant
unique) ; `JobPlan` et le moteur ne changent pas. Les partitions sont rangées par `DatasetCache`
(paquet `io.fginc.legio.dataset.api`) dans la map réservée `__legio.service:dataset/cache.<id>` : la partition `p` est faite de
morceaux d'éléments sérialisés (256 Kio au plus, pour garder les messages petits) et d'un manifeste
(exécution qui les a écrits, nombre de morceaux), sous des clés cadrées (`AffinityFrame`) pour tomber
dans la partition `p` du cluster ; d'où au plus autant de partitions que le cluster. Avant chaque
action, le soumetteur lit les manifestes : complets, `StagePlanner` lit le cache comme une
`MapInput` (tâche `p` sur le primaire de `p`, en mémoire, source `StagePipeline.Stored`) ; sinon il
planifie le lignage et ajoute à l'étage une `SliceInput` qui donne à chaque tâche son numéro de
partition (`StagePipeline.Numbered`, le mécanisme des puits externes, qui le met dans
`Context.partition`), la source `Storing` range les éléments au passage (morceaux puis manifeste, écrits en
`QUORUM`, en `ONE` si la majorité ne répond pas). Le `Writer` du pipeline ne porte que l'identifiant
du cache ; `JavaDatasetRuntime` le lie au décodage au `DatasetCache` du membre, comme un `Broadcast`.
Ranger n'échoue jamais un job : une écriture ratée laisse la partition sans manifeste. Une tâche qui
trouve une partition sans manifeste ou à un morceau manquant lève `CacheMissingException` ; le job
échoue et le soumetteur le relance en recalculant ce cache par lignage (et en le rangeant à nouveau).
Une exécution qui remplace un manifeste efface les morceaux de la précédente. `unpersist()` marque
le cache comme retiré dans `__legio.service:dataset/dropped` (un jour), puis vide la map ; le soumetteur cesse
de ranger ce cache. Une tâche qui rangeait encore une partition lit la marque après ses écritures et
efface ce qu'elle a écrit : rien ne reste, quel que soit l'ordre des deux.

Messages : `FetchBlocks` (100), `Blocks` (101), `ReleaseJob` (102), `ReleaseOutput` (103), dans
`DatasetMessages`.

### Streaming (jalon 6b)

Le membre active [`legio-stream`](../legio-stream/README.fr.md) avec `service(Streams.SERVICE)`.
`Streams` construit un `StreamPlan`. `JavaStreamRuntime` le découpe en opérateurs, liste
les splits de la source et ouvre une `StreamRuntime.Logic` par sous-tâche. Le moteur
place, déploie et reprend ces sous-tâches sur les membres qui annoncent `stream@1`
et tous les connecteurs du plan, puisque chaque participant désérialise le flux entier.
Il utilise le protocole de messagerie de `legio-compute` sans activer le service de calcul.
Les membres qui ne font que répliquer les octets ne reçoivent aucune barrière.

| Élément | Rôle |
|---|---|
| `StreamService` | Un par exécuteur Streaming, avec handlers des messages, sous-tâches locales, coordinateurs locaux, scan des jobs (1 s) et balayage des sous-tâches d'une génération finie (3 s). |
| `StreamCoordinator` | Un par job, sur le membre qui tient son bail. Liste les splits, place (`StreamPlacement`), envoie `Deploy`, suit les `Report`, redéploie, écrit l'état. |
| `KeptSplits` | Les splits du job tels que listés la première fois, par identifiant, sous `splits/<id>` dans `__legio.service:stream/jobs`, écrits avant que la première génération lise. À chaque génération, les splits sont listés à nouveau (un split nouveau est ajouté et gardé) mais un split déjà connu garde les octets de sa première liste : une source dont le départ dépend de l'instant (`TopicStreamSource.fromNewest()` lit la séquence suivante du topic en listant) repart au même endroit, même redéployée avant le premier checkpoint. |
| `StreamJobState` | État du job dans `__legio.service:stream/jobs` (clé = identifiant ; plan sérialisé sous `plan/<id>`, splits gardés sous `splits/<id>`) : nom, soumetteur, propriétaire et jeton, bail (10 s), statut, génération, redémarrages, parallélisme, placement (uuid par sous-tâche), splits par sous-tâche de source. Quelques centaines d'octets, encodage versionné ; toute écriture est un compare-and-set. |
| `Subtask` | Boucle d'une sous-tâche sur le `Scheduler` : lit ses splits ou ses entrées, appelle la `Logic`, envoie des lots. |
| `Events` | Contenu d'un lot : éléments (clé, temps, octets), watermark, inactivité, barrière, fin. |

**Avec votants CP.** `StreamRegistry` utilise le registre Raft `legio.engines` dans
l’espace réservé à `stream@1`. Le mandat, la génération, la référence aux splits et
le dernier checkpoint validé sont mis à jour ensemble par écriture conditionnelle.
Une reprise change le mandat et invalide le checkpoint incomplet. Les plans et les
splits restent dans des maps, sous des clés qui incluent l’empreinte du contenu.
Les snapshots restent dans `__legio.service:stream/snapshots`. La publication
d’une sortie transactionnelle doit correspondre à un checkpoint validé pour
la génération de la sous-tâche. Le registre exige une majorité de votants.

**Sans votants CP.** Le soumetteur écrit l’état dans une map puis devient coordinateur. Le coordinateur renouvelle
son bail chaque seconde (CAS sur le jeton) ; un exécuteur Streaming qui voit un bail expiré le prend
(CAS) et redéploie le job en nouvelle génération. Un bail n'est expiré que si sa date est passée **et**
que ce membre a vu l'état rester le même pendant tout un bail, sur sa propre horloge, sans trou de
plus de 5 s entre deux lectures (une pause recommence l'observation) : un primaire qui revient d'une
pause ou d'une coupure sert sa copie en retard jusqu'à la comparaison des copies, et ne doit pas y
prendre pour expiré le bail d'un coordinateur qui l'a renouvelé ailleurs entre-temps. Une écriture perdue (`Lost`) arrête le coordinateur
sans rien envoyer. Les messages portent `(job, génération)` : une sous-tâche ou un lot d'une
génération ancienne est ignoré et arrêté par `Stop` ou par le balayage. Une sous-tâche qui échoue
envoie `Report(error)` ; le coordinateur redéploie après 1 s, et au-delà de 5 échecs du code
applicatif sans minute stable entre eux, marque le job `FAILED`. Un membre de sous-tâche qui quitte
la vue déclenche aussi un redéploiement (sans compter comme échec).

**Placement** (`StreamPlacement`, pur et testé seul). Un split garde sa sous-tâche de source d'un
déploiement à l'autre (positions de checkpoint). Une sous-tâche de source va sur le membre que ses
splits préfèrent (`StreamRuntime.Split.preferred` : uuid, `host:port` ou hôte) s'il est là, sinon sur
son membre précédent, sinon sur le moins chargé ; un nouveau split va à une sous-tâche sur un membre
qu'il préfère, sinon à celle qui en a le moins. Une sous-tâche à clé garde son membre tant qu'il
reste, sinon va sur le moins chargé.

**Échanges et contre-pression.** Une sous-tâche envoie à chaque sous-tâche aval un canal
`(opérateur, index, from)` ; un élément va à la sous-tâche `hash(clé sérialisée) mod parallélisme`.
Les lots (256 éléments ou 32 Kio) portent un numéro de séquence (réordonnés à la réception) et ne
partent que contre un crédit : 8 lots d'avance par canal, rendus par `Credit` quand le récepteur les
a traités. Sans crédit, l'émetteur cesse de lire (temps compté dans `backpressureMs`). Un envoi vers
le membre local ne passe pas par le transport.

**Livraison** (`StreamService.sendUntilHeard`). `Batch`, `Credit`, `Report` et `Stop` sont des
requêtes : sans réponse (perte, connexion fermée avec l'envoi en vol, membre qui s'arrête), elles
repartent après 200 ms tant que l'émetteur en a besoin (sous-tâche non arrêtée, génération non
close) et que le destinataire est dans la vue ; s'il part, le coordinateur redéploie. Le récepteur
ignore un lot déjà reçu (séquence), un `Credit` porte le nombre cumulé de lots traités (un crédit
perdu est rattrapé par le suivant ; un seul en vol par entrée), le coordinateur ignore un `Report`
en double. Un message qui ne peut jamais partir (`MessageTooLarge`, refus du récepteur) fait
échouer la sous-tâche avec ce motif.

**Temps.** Une sous-tâche de source tient par split le plus grand temps lu ; son watermark est
`max − désordre − 1`, le plus petit sur ses splits actifs. Un split dont les lectures ne rendent
rien depuis `idleTimeout` est inactif et ignoré : le temps passé à émettre ou à attendre des crédits
ne compte pas, sinon une source seulement ralentie passerait inactive et ses éléments suivants
arriveraient en retard. Si tous les splits sont inactifs, la sous-tâche monte au plus haut de leurs
watermarks puis envoie `IDLE`. En aval, le watermark est le plus petit de ses entrées non inactives
et non finies ; si toutes sont inactives, il monte au plus haut des leurs, puis `IDLE` part en aval. `WindowOperator` range les
fenêtres par clé et par fin, tire à `fin − 1 ≤ watermark` et oublie la fenêtre à
`fin − 1 + allowedLateness` ; les sessions fusionnent à l'ajout, et un élément n'est en retard que
si la session fusionnée est déjà oubliée. Le snapshot d'un `WindowOperator` porte le temps atteint
(watermark), rétabli au `restore` en temps d'événement. `ProcessOperator` tient les états
par clé et les minuteries (temps d'événement ou horloge du membre).

**Checkpoints.** La source injecte des barrières (`Checkpoints`, fourni par `Node`) ; une sous-tâche
aligne ses entrées, prend son `snapshot` (positions, maxima, fenêtres, états, transactions de sink
préparées) et le confie à `Checkpoints` ; à la complétion, les sinks committent ce qui a été préparé
jusque-là et les sources reçoivent leurs positions (`committed`). Une génération redéployée repart de
la dernière complétion (`restore`). `NoCheckpoints` (défaut) : pas de barrière, les sinks font
`prepare` puis `commit` chaque seconde et à la fin, une reprise relit les sources depuis le début.

`StreamMessages` définit `Deploy` (130), `Stop` (131), `Batch` (132), `Credit` (133),
`Report` (134) et `Inspect` (135). Si le membre qui surveille les baux dans la map
ne possède pas les connecteurs du flux, il envoie `Inspect` à un exécuteur compatible.
Celui-ci vérifie à nouveau le bail avant toute reprise. Le registre CP permet à
chaque exécuteur de consulter les baux directement. Map réservée : `__legio.service:stream/jobs` (`Legio.map` refuse le préfixe
`__legio.service:stream/`).

**Checkpoints distribués (exactement une fois).** `CheckpointService` implémente `Checkpoints` sur
chaque exécuteur Streaming. Prendre des checkpoints est un réglage du job :
`StreamJobState` garde l'intervalle et le délai du membre qui l'a soumis, `Deploy.checkpointing` le
transmet, et une sous-tâche d'un job sans checkpoints utilise `NoCheckpoints` quel que soit son
membre. `Checkpoints.begin(job, sous-tâches, intervalle, délai)` reçoit ces valeurs.

| Élément | Rôle |
|---|---|
| `CheckpointRecord` | Par job, dans le registre CP ou, sans votants, dans `__legio.service:stream/checkpoints`. Membre qui déclenche, version, sous-tâches attendues, dernier numéro utilisé, checkpoint en cours et sa date, dernier complet, génération attendue et génération qui a complété le dernier. Quelques dizaines d'octets plus 8 par sous-tâche ; toute écriture est un compare-and-set et monte la version. |
| `Trigger` | Sur le membre qui déclenche : un pas tous les `interval / 4` (20–250 ms) et à chaque acquittement : complète, abandonne (délai), déclenche, diffuse `Status`. |
| `JobView` | Sur chaque membre : le dernier `Status` reçu (le plus haut en version), d'où `barrier()` répond sans réseau, et les écouteurs `onComplete`. |

- **Déclenchement.** Le coordinateur du job (`StreamCoordinator.deploy`) appelle `Checkpoints.begin(job,
  sous-tâches, …)` à chaque génération, avant que les sous-tâches ne restaurent : CAS du record à son
  nom, checkpoint en cours abandonné, numérotation continuée (`lastTriggered`), jamais réutilisée.
  `begin` rend le point de départ (dernier complet, génération qui l'a écrit) que `Deploy` porte à
  toutes les sous-tâches : elles restaurent exactement ce checkpoint (`restore(id, start)`), même si
  l'une d'elles lirait une copie en retard du record. L'ancien déclencheur perd son prochain CAS et
  s'arrête. À chaque tick, après avoir renouvelé son bail, le coordinateur vérifie que son membre
  déclenche toujours (`triggering`) et rappelle `begin` sinon. `end(job)` (fin, échec, annulation)
  arrête le déclencheur, retire le record par compare-and-set, diffuse `Ended` et rend le dernier
  checkpoint complet ; `Stop(job, MAX, committed)` le porte aux sous-tâches, qui committent ce
  qu'elles avaient acquitté jusque-là avant d'abandonner le reste.
- **Un checkpoint.** `Status(job, propriétaire, version, en cours, dernier complet, génération)` part vers les
  exécuteurs Streaming à chaque changement et chaque seconde ; la version du record ordonne les statuts, quel
  que soit l'émetteur. La sous-tâche écrit son état dans le `SnapshotWriter` que rend `Checkpoints.snapshot` :
  il le coupe en morceaux de 256 Kio, rangés au fur et à mesure (huit à la fois sur des tâches du
  `Scheduler`, un huitième du tas en attente au plus, au-delà la sous-tâche attend) sous
  `cp:opérateur:index:morceau:génération:job` dans `__legio.service:stream/snapshots`. Le premier octet
  d'un morceau dit s'il est le dernier, et seul `SnapshotWriter.acknowledge` écrit le dernier : un état
  coupé en route n'est jamais acquitté, et un morceau manquant à la relecture (`SnapshotReader`, un
  morceau en mémoire à la fois) est une erreur, jamais une fin. Une fois tous les morceaux rangés,
  `Acknowledged` part au déclencheur. Quand toutes les sous-tâches
  de `begin` ont acquitté le checkpoint en cours : CAS `lastComplete`, `Status` diffusé, écouteurs
  appelés dans l'ordre sur un fil du `Scheduler` (un numéro sauté = abandonné ou dépassé : un sink
  committe tout ce qu'il a préparé jusqu'au numéro annoncé), états du complet précédent effacés.
- **Ménage.** Les exécuteurs Streaming parcourent les clés des états toutes les 10 s et effacent
  celles qu'aucun record ne garde plus (`CheckpointRecord.obsolete` : ni le dernier complet, ni le
  checkpoint en cours, ou job fini).
- **Record relu en retard sans votants CP.** Quand le compare-and-set du déclencheur échoue, il relit le record :
  si c'est son propre record ou une version plus ancienne (même propriétaire, version au plus la sienne),
  c'est une copie pas encore à jour (un primaire revenu d'une pause sert sa copie jusqu'à la
  comparaison des copies) ; il réessaie au tick suivant au lieu de céder le déclenchement, que
  personne ne reprendrait tant que le job tourne. Un record d'un autre propriétaire le fait céder.
- **Clôture des générations.** Une sous-tâche arrêtée (`Stop`, ou `Deploy` d'une génération plus
  récente sur son membre) ne s'aligne plus et n'acquitte plus. Un `Stop` perdu vers un membre encore
  vivant (pause, coupure) laisse une sous-tâche ancienne tourner jusqu'au balayage des générations
  (3 s) ; `SubtaskId` porte la génération du déploiement et elle est vérifiée à chaque étape :
  `barrier()` ne donne rien à une source d'une autre génération que celle du dernier `Status` ;
  `acknowledge` d'une génération dépassée est jeté sur place, et le déclencheur ne compte que les
  acquittements (`Acknowledged.generation`) de la génération de `begin` ; les états sont rangés sous
  la génération qui les écrit et `restore` lit ceux de la génération qui a complété le checkpoint
  (`completeGeneration`), quelle que soit celle qui demande ; une sous-tâche ne committe à la
  complétion d'un checkpoint que si elle l'a acquitté elle-même.
- **Fin d'une sous-tâche.** Avec checkpoints, une sous-tâche dont les splits ou les entrées sont tous
  finis tire ses dernières fenêtres, envoie la fin en aval, puis ne committe rien hors checkpoint :
  elle reste (`Subtask.linger`) et acquitte chaque checkpoint avec son état final. Le premier qu'elle
  acquitte ainsi est son checkpoint final : ses sinks y préparent ce qu'ils ont écrit en dernier, et le
  committent à sa complétion. Un checkpoint déjà acquitté par une barrière reçue avant la fin ne l'est
  pas une seconde fois (sa transaction préparée serait remplacée). C'est seulement une fois ce
  checkpoint final (ou un suivant) complet que la sous-tâche envoie `Report` : le coordinateur n'écrit
  `FINISHED` qu'après le checkpoint final de chaque sous-tâche. Une reprise avant cela repart du
  dernier complet, relit la fin et la prépare de nouveau, sans qu'aucune partie n'ait été committée.
  Sans checkpoints, la fin fait `prepare` puis `commit` comme avant.

Messages : `Status` (140), `Acknowledged` (141), `Ended` (142), dans `CheckpointMessages`. Maps
réservées : `__legio.service:stream/checkpoints`, `__legio.service:stream/snapshots`.

### Streaming (jalon 6b) : sources et destinations

Les connecteurs n'utilisent que le SPI figé `StreamSource` / `StreamSink` et l'API publique ; aucun
message, aucune map réservée nouvelle. Une source rend des splits stables (même id à chaque appel)
et un lecteur qui donne sa position en octets entre deux `poll` ; une destination prépare puis valide
en deux phases, `commit` et `abort` idempotents et rejouables depuis les seuls octets préparés.

- **Topic Legio** (`TopicStreamSource`, `TopicStreamSink`, paquet `io.fginc.legio`). Le topic est une seule
  entrée de map répliquée (`BufferEntry`) : une split, position = séquence du prochain message (8
  octets). La lecture passe par `ReliableTopic.read(from, max)`, opération `BufferRead` exécutée sur
  le primaire, qui ne renvoie que les messages demandés (aucun curseur d'abonné déplacé) ; un lecteur
  sans message redemande toutes les 20 ms par le `Scheduler`, dans la limite de son `maxWait`. Un
  lecteur dépassé par la capacité saute au plus ancien message gardé et journalise combien il en a
  perdu, plutôt que d'échouer en boucle. Une publication est une opération `BufferAppend` sur le
  primaire (plusieurs messages d'un coup avec `publishAll`) ; le primaire réécrit encore toute l'entrée
  et la réplique. La destination publie par lots de 256 et à chaque `prepare` : au moins une fois.
  `BufferRead` et `BufferAppend` (codes 14 et 15 de `BufferCommands`) servent aussi `LegioQueue.offer`,
  `size` et `peek`. `BufferPoll` (code 16) retire la tête d'une file sur le primaire
  (`LegioQueue.poll`), en coupant les octets stockés sans décoder les autres éléments ; seul cet
  élément revient au client. `BufferDrain` (code 22) en retire plusieurs de la même façon pour un lot. Le curseur d'un abonné de topic est une entrée à lui (8 octets) de la
  map réservée `__legio.service-data:collections/topics-cursors`, de clé « longueur du nom, nom du topic, nom de l'abonné » :
  `Subscription.poll` lit le curseur, lit le message à cette séquence (`BufferRead`), puis avance
  le curseur par comparaison et échange ; le topic n'est jamais réécrit par une lecture.
  `TopicDelivery` sert `addMessageListener` : une tâche de l'ordonnanceur par inscription lit jusqu'à 32 messages,
  appelle l'écouteur, puis avance le curseur nommé d'un message, par comparaison et échange, après chaque rappel.
  Si le curseur a bougé, la livraison repart de sa nouvelle position. S'il a disparu avec ses copies, elle le recrée où elle
  en est, au premier message lu. Un topic vide ne prouve pas qu'il est reparti de zéro : un membre coupé de toutes les copies
  en voit un aussi. La livraison, comme `LocalEvents`, garde donc sa position jusqu'au premier message. L'écart entre la position et la première séquence rendue donne le nombre exact de messages écrasés. Rien n'est
  poussé par le primaire : la pause entre deux lectures vides double de 100 ms à 2 s, comme pour `LocalEvents`.
  `OrderedCalls` (dans `legio-api`) sert `publishAsync` sur un membre et dans Nuntius : une seule publication à la fois par vue,
  1 024 messages en attente au plus, et les `CompletableFuture` se terminent sur un autre thread que celui qui publie.
- **Fichiers** (`FileStreamSource`, `FileStreamSink`, paquet `io.fginc.legio`), par `java.nio.file` : une URI
  `legio:` (fichiers Legio, qui apparaissent entiers à la fermeture et que tous les membres voient) ou
  un disque partagé. La source répartit les fichiers visibles sur n splits par hachage du nom ;
  position = fichier en cours, offset d'octet de la ligne suivante, noms des fichiers finis encore
  présents (ceux qui ont disparu en sortent à chaque listage). La destination écrit par sous-tâche un
  fichier caché `.inprogress` (roulé à `rollBytes`) ; `prepare` le ferme (forcé sur disque, répliqué
  pour Legio) et le renomme `.<longueur du préfixe>-<final>.pending`. La longueur placée en tête
  des noms cachés distingue les préfixes qui se chevauchent. `commit` publie `<final>` par
  `ATOMIC_MOVE`. Si le fichier préparé manque, la cible doit déjà exister. `abort` supprime le
  fichier préparé. L'ouverture d'un écrivain supprime les `.inprogress` que sa
  sous-tâche a laissés, et `recover` (appelé une fois après la reprise et les commits du checkpoint
  restauré) ses `.pending`. À la fin du job, le moteur publie les sorties validées avant d’appeler
  `abort` pour les autres. Si le balayage précède `Stop`, le registre CP conserve la décision finale.
  Sans registre, le membre publie les checkpoints qu’il sait complets et garde les autres fichiers
  en attente. Il conserve aussi les fichiers en attente si le dernier `commit` échoue ou si une
  autre génération doit reprendre le job.
- **Kafka** (module `legio-stream-kafka`, seule dépendance en plus : `kafka-clients`). Une split par
  partition, un consommateur assigné par lecteur, position = offset suivant ; `committed` engage les
  offsets d'un checkpoint complet dans le groupe s'il y en a un. La destination est un producteur
  idempotent (`acks=all`) ; `prepare` attend les accusés (`flush`) et échoue si un envoi a échoué. Elle
  n'est pas transactionnelle : kafka-clients ne laisse pas un nouveau producteur finir une transaction
  préparée avant un arrêt. kafka-clients n'ayant pas de nom de module, `compileJava` et `javadoc` du
  module passent tout le classpath en module path.

## 10. Tests

- **Simulation déterministe** : tout le cluster tourne dans une JVM, en temps virtuel, sur une seule
  boucle d'événements ; une graine rejoue un scénario pas à pas (pannes, redémarrages, coupures,
  latences, pertes, pauses, dérive des horloges). Détail ci-dessous.
- **Vérification des historiques**. Les bancs de [pannes](../legio-chaos/README.fr.md) et de
  [charge](../legio-stress/README.fr.md) utilisent `History` avec un seul rédacteur séquentiel par clé.
  Après convergence, ils recherchent notamment les écritures acquittées perdues et les régressions
  de lecture. Une écriture sans accusé peut avoir été appliquée.
- **Tests réels** : quelques scénarios sur vraies sockets (`LegioClusterTest`, dont le multicast)
  et un test Docker Compose valident la vraie pile réseau. Les coupures y passent par un décorateur
  de `Transport` des sources de test (`LinkCutter`) : le code principal n'a aucun crochet de test.
- **Test d'architecture** (ArchUnit) : vérifie les règles de dépendance de la section 2 sur les
  classes compilées de chaque module.
- **Démos** (`legio-examples`) : chaque démo démarre ses nœuds sur de vraies sockets, vérifie ce
  qu'elle montre et s'arrête ; `DemosTest` les exécute toutes, donc une API qui change casse le build.

### Simulation

Ce qu'un nœud prend de sa machine passe par des interfaces ; la simulation les remplace toutes :

| Interface | Réel | Simulation |
|---|---|---|
| `spi.Clock` (`LegioConfig.clock`) | `SystemClock` | temps virtuel, décalage par nœud au choix |
| `spi.TransportFactory` (`LegioConfig.transportFactory`) | TCP | `SimNetwork` : latence, pertes, coupures |
| `spi.Discovery` (`LegioConfig.discovery`) | multicast, seeds | les adresses à l'écoute du réseau simulé |
| `internal.time.Scheduler` (`Machine`) | `ThreadScheduler` : threads, temps réel | `SimScheduler` : temps virtuel, une tâche à la fois |
| hasard, identifiants (`Machine.random`) | `SecureRandom` | tiré de la graine |
| disque des maps persistantes (`Machine.disk`, `spi.StorageDisk`) | `FileDisk` : NIO | `SimDisk` : en mémoire, coupure de courant qui garde une partie choisie par la graine de ce qui n'était pas synchronisé |

- **Le testkit** vit dans les sources de test de `legio-core` (paquet `io.fginc.legio.sim`) : `Simulation`
  (démarre, arrête, coupe, fait avancer le temps ; `Builder.node(hôte, réglages)` donne à un nœud une
  configuration différente des autres), `SimNode`, `SimNetwork`, `SimScheduler`, `Seeds`.
  Il utilise des points d'entrée internes (`Node`, `Machine`, `Scheduler`) qui peuvent changer à
  chaque version : il n'est pas publié. Un module `legio-testkit` pour les applications viendra quand
  ces interfaces seront stables.
- **Une boucle, une tâche à la fois.** Le temps n'avance que quand toutes les tâches attendent ;
  la boucle saute alors au prochain événement. Parmi les tâches prêtes au même instant, la graine
  choisit. Une minute simulée prend le temps de calcul de ses étapes.
- **Threads comme coroutines.** Le code 0.1 bloque (appels à d'autres nœuds, migrations) ; chaque
  tâche a donc son thread, mais un seul tourne à la fois et il ne rend la main que dans les attentes
  du `Scheduler`. Règles pour le code des nœuds (Javadoc de `Scheduler`) : n'attendre que par lui,
  jamais en tenant un verrou, jamais dans un callback. Une attente hors du `Scheduler` bloque la
  boucle, qui échoue au bout de 30 s réelles avec la pile de la tâche fautive.
- **Graines.** Les scénarios qui utilisent `Seeds.check` (ou `Seeds.seeds()` quand ils font leur
  propre boucle) tournent par défaut sur les graines 1 à 5. La campagne complète joue les graines 1 à 1 000 et
  1 000 graines nouvelles tirées de la date. Pour ces scénarios, `-Dlegio.sim.seeds=N` en lance N à partir de `-Dlegio.sim.firstSeed=F` (1 par défaut)
  et `-Dlegio.sim.seed=S` rejoue la graine S. Les [cas à graines fixes ou à nombre d'essais
  limité](../legio-core/README.fr.md#lire-les-résultats-de-simulation) restent distincts. Un échec donne sa
  graine, les dernières étapes de la boucle et les derniers journaux des nœuds.
- **Ce qui est déterministe** : tout ce qui tourne dans la simulation, y compris SWIM (sondages,
  suspicions, diffusion) et les migrations, tant que la règle d'attente est tenue. Un test rejoue deux scénarios et
  compare l'empreinte de toutes leurs étapes (instant, tâche, message et contenu).
- **Ce qui ne l'est pas** : le transport TCP, la découverte multicast et seeds (vrais sockets, vrai
  temps, hors simulation) ; et toute source cachée de non-déterminisme qui n'altère pas l'empreinte
  des étapes (elle ne couvre pas l'état interne des nœuds). Les threads-coroutines sont un pont :
  SWIM (étape 4) et les étapes suivantes s'écrivent sans attente bloquante (`repeat`, `schedule`,
  futures et callbacks), et tournent alors sur la boucle sans thread.

Constats de la simulation sur la 0.1, laissés aux étapes qui réécrivent ces parties :

- Une liste de membres (`MembersUpdate`) perdue n'était jamais renvoyée. Réglé à l'étape 4 : la
  diffusion SWIM et le push-pull répètent chaque nouvelle, et le scénario avec pertes perd des
  messages dès le premier.
- Chaque nœud calcule ses migrations d'après sa propre suite de vues : après le retour d'une
  coupure 2|3 avec des écritures des deux côtés, un receveur pouvait écarter une copie que
  l'émetteur avait déjà abandonnée, et des écritures se perdaient. Réglé à l'étape 5 (copies
  `LEAVING` gardées jusqu'à l'accusé de chaque propriétaire, copies `SYNCING` qui tirent) : le
  scénario `PartitionEpochSimulationTest` (5 nœuds, 100 clés de chaque côté, mises à jour,
  suppressions, mêmes clés écrites des deux côtés) perdait des écritures sur 175 graines sur 200
  avant, 0 sur 200 après.
- Les copies de migration partaient une partition après l'autre, et une nouvelle copie servait ce
  qu'elle avait après `callTimeout / 2`. Depuis l'étape 5, un primaire `SYNCING` ne sert pas : les
  opérations attendent la fin de sa synchronisation, puis réessaient. Latence par défaut de la
  simulation : 0,1 à 2 ms, celle d'un réseau local.
- Une sauvegarde muette retardait un appel sans niveau explicite pendant `callTimeout`, et
  l'appelant, parti le premier, renvoyait une opération déjà appliquée. Le primaire n'attend plus
  ses sauvegardes que `callTimeout / 2`, et l'appelant ne renvoie après une réponse perdue que les
  lectures et `set` : `MapRetrySimulationTest` (sauvegarde figée, puis changement de primaire entre
  deux tentatives) donnait `merge(+1)` sur 10 égal à 13, `putIfAbsent` rendant sa propre valeur ; il
  passe sur 50 graines. La vue `withConsistency` contacte les sauvegardes en parallèle et rend la
  main dès le seuil atteint. Un échec de transport sur une écriture non répétable laisse son
  résultat indéterminé.

## 11. Filestore (jalon 3)

[`legio-files`](../legio-files/README.fr.md) prend en charge les chemins, les versions et la
publication des contenus. Un membre de stockage peut répliquer et migrer les entrées
sans le module. Il conserve son `BlockStore`, le suivi des capacités et des copies.
L’adresse `__legio.binary:<service>/<portée>/<nom>` sélectionne une politique de chiffrement
par portée. Seul le nom réservé `@blocks` désigne des blocs. Le catalogue et les noms
des autres maps sont choisis par le service.

`LegioFiles.on(legio, "docs")` est une arborescence de fichiers rangée dans sept maps ordinaires
(`__legio.binary:files/docs/meta`, `…/dirs`, `…/moves`, `…/contents`, `…/manifests`, `…/refs`,
`…/@blocks`) : elle hérite du
partitionnement, des copies de secours et des reprises après panne sans code propre au réseau.

Chaque fichier et chaque répertoire est un **nœud** à identifiant aléatoire ; la racine s'appelle
`root`. Les noms ne sont jamais des clés : ils vivent dans les valeurs.

- **meta** : nœud → taille, dates, et pour un fichier l'identifiant de son contenu et le nombre de
  blocs ; `touched`, date de création ou du dernier déplacement, sert au nettoyage.
- **dirs** : répertoire → ses enfants, nom → nœud (`DirectoryRecord`). C'est l'**index** du répertoire :
  le lister, c'est lire cette entrée ; y créer, supprimer ou renommer, c'est un compare-and-set sur
  elle, donc deux écrivains du même répertoire ne perdent jamais le nom de l'autre.
- **moves** : déplacement en cours → `PREPARED`, `COMMITTED` ou `ABORTED`, et les deux noms touchés
  (`MoveRecord`) ; plus le verrou des déplacements de répertoires (clé `lock`, bail de 30 s).
- **manifests** : `<contenu>:<n>` → clé du bloc `n` du contenu dans **blocks**.
- **refs** : empreinte d'un bloc → `BlockRef` : génération courante, octets stockés ou non,
  générations mortes à supprimer, contenus qui l'utilisent (avec leur date d'arrivée).
- **blocks** : `<empreinte>:<génération>` → au plus 4 Mio. Les flux n'ont qu'un bloc en mémoire. Les
  octets vont dans le `BlockStore` du nœud (mémoire ou disque, voir plus bas), la map garde une
  référence.
- **contents** : contenu → état (`WRITING`, `LIVE`, `RETIRED`), nœuds qui le désignent, baux des
  lecteurs.

**Chemins.** Un chemin se résout depuis la racine, un index par niveau (`Namespace`). Pas de cache :
un nom lu est toujours celui du moment.

**Invariant des noms.** Un nœud existe exactement quand l'index de son parent le nomme. Créer écrit
le nœud, puis ajoute le nom ; supprimer retire le nom, puis le nœud ; un répertoire est d'abord
**fermé** (vide, plus aucun enfant accepté) puis retiré. Lister ne montre donc jamais un nom qui ne
se résout pas, et une panne entre deux étapes ne laisse qu'un nœud que personne n'atteint.

**Écriture atomique.** Un écrivain range ses blocs sous un identifiant de contenu neuf, passe le
contenu `LIVE`, puis remplace l'entrée du chemin en une opération atomique (`ReplaceIf` sur le
primaire) : le fichier montre l'ancien contenu ou le nouveau, jamais un mélange. Deux écrivains du
même chemin réussissent tous les deux ; le dernier échange gagne et l'autre contenu est libéré.

**Copies confirmées.** Blocs, manifestes, contenu et noms d'un envoi s'écrivent en `AVAILABLE`
(`TreeMaps.confirmed`) : l'envoi ne réussit que si chacun est sur toutes les copies possibles, ou
sur `LEGIO_FILES_MIN_COPIES` copies s'il est réglé (`MapService.availableCopies`, pour les maps
`__legio.binary:files/<arbre>/…`). Le primaire attend quand même chaque copie, au plus `callTimeout / 2`, avant de se
contenter de ce nombre. Une écriture non confirmée peut être appliquée sur le primaire : l'écrivain
la défait (bloc libéré, ancienne entrée ou ancien nom remis), et le nouveau contenu a pu être visible
entre-temps. Si une panne empêche aussi de savoir lequel des deux est en place
(`UnsettledException`), l'envoi échoue sans libérer le contenu, qu'un chemin désigne peut-être
encore. Les déplacements et les suppressions gardent la réplication par défaut.

**Copies manquantes.** Une copie `ACTIVE` peut ne pas avoir un bloc : place refusée, écriture de
secours jamais arrivée. Toutes les 2 s, `BlockCopies` compare sur chaque primaire son nombre de blocs
par partition à celui de chaque copie de secours (`BlockCountsQuery`). Le store tient ces nombres :
aucun bloc n'est lu, et un nœud sans bloc n'envoie rien. Le primaire compte les siens avant de
demander, et ne retient que le plus petit écart de deux tours de suite : un envoi ou une suppression en
cours n'alerte pas. Une copie muette n'est pas comptée (sa partition est déjà à risque) ; avec trop peu
de membres, tous les blocs le sont. Le total part dans `StorageReport`, et `ClusterInfoCollector` passe
à `AT_RISK` s'il n'est pas nul. Des nombres sont comparés, pas des empreintes : un bloc en trop sur une
copie en cache un qui manque dans la même partition, et des blocs différents absents de deux copies ne
comptent qu'une fois. Le nombre est donc un minimum.

**Lecteurs épinglés.** Un lecteur prend un bail (2 min, renouvelé à chaque bloc lu) sur un contenu
`LIVE` avant le premier bloc. Un contenu dont plus aucun chemin ne parle passe `RETIRED` ; ses blocs
partent dès qu'aucun bail n'est valide, au plus tard à la fermeture du dernier lecteur. Les mises à
jour d'un enregistrement de contenu sont des ensembles (chemins, lecteurs) : une opération rejouée
après une réponse perdue ne change rien.

**Déplacements atomiques.** Dans un même répertoire, un renommage est un compare-and-set sur son
index. Entre deux répertoires : (1) un `MoveRecord` `PREPARED` est créé, le nœud déplacé est
« touché » ; (2) le nom source est marqué « part » et le nom cible « arrive » (avec ce qu'il
remplace) ; (3) un compare-and-set `PREPARED` → `COMMITTED` sur le record **est** le déplacement ;
(4) les marques sont effacées, le record supprimé. Un lecteur qui croise une marque lit le record :
avant le point (3) il voit la source, après, la cible, jamais les deux ni aucun. Un record absent
avec une marque présente signifie « jamais validé » (un record ne part qu'après ses marques). Seuls
des noms changent : un répertoire déplacé garde son identifiant, tout ce qu'il contient suit sans être
réécrit, aucun bloc n'est copié. Une opération qui trouve un déplacement sur son chemin le termine
s'il est validé, l'annule sinon, puis recommence. Les déplacements de **répertoires** entre deux
répertoires prennent le verrou de l'arborescence et vérifient, verrou tenu, que la cible n'est pas
sous la source : deux déplacements croisés ne peuvent pas mettre deux répertoires l'un dans l'autre.
Le détenteur du verrou est l’identifiant du déplacement préparé avant la prise du verrou.
Avant de libérer un bail expiré, le successeur termine le déplacement validé ou annule celui
qui attendait encore sa validation. Un ancien détenteur qui reprend après une pause ne peut
donc plus valider son déplacement sur la base d’une vérification périmée.

**Réponses perdues.** Un compare-and-set dont le primaire meurt après l'avoir appliqué est rejoué par
la couche de données sur le nouveau primaire, où il échoue contre sa propre écriture. Les boucles de
`TreeMaps` et de `Namespace` relisent alors l'entrée : si elle vaut exactement ce qu'elles écrivaient,
l'écriture est faite.

**Déduplication.** Un bloc est nommé par le SHA-256 de ses octets (`FileTreeConfig.deduplicated`,
vrai par défaut pour une arborescence en clair) : fichiers, versions et positions qui portent les
mêmes octets partagent un seul bloc stocké, dans une même arborescence seulement. Sans
déduplication, le module ajoute au SHA-256 des octets celui de `<contenu>:<n>`.
Chaque position reste distincte et le lecteur peut vérifier le contenu dans les deux modes.
Écrire le bloc `n` d'un contenu : (1) ajouter le contenu aux
détenteurs de `refs[h]` (compare-and-set ; l'enregistrement est créé s'il manque) ; (2) si la
génération courante `g` n'est pas encore stockée, écrire `h:g` dans **blocks** puis marquer `g`
stockée — sinon ne rien envoyer ; (3) écrire `<contenu>:<n>` → `h:g` dans **manifests**. Deux
écrivains du même bloc peuvent l'écrire tous les deux : mêmes octets, même clé. Libérer un contenu :
pour chaque entrée de son manifeste (de la dernière à la première), retirer le contenu des
détenteurs, puis l'entrée. Quand le dernier détenteur part, la génération `g` est **retirée dans le
même compare-and-set** : `g` passe dans la liste des générations mortes et la génération courante
devient `g+1`, non stockée. Un écrivain qui arrive ensuite écrit `h:g+1` : la suppression de `h:g`
(sur toutes les copies, `ALL`) ne peut donc jamais emporter des octets dont un nouveau détenteur
dépend, quel que soit l'entrelacement. L'enregistrement part quand il n'a plus ni détenteur ni
génération morte. Les mises à jour sont des ensembles : rejouées après une réponse perdue, elles ne
changent rien.

**Statistiques.** `FileTree.stats()` lit **refs** sur tous les membres (`Maps.entries`, comme le
`sweep()`) et compte **manifests** (`Maps.size`) : positions de blocs, blocs stockés (génération
courante marquée stockée), partagés (plus d'un détenteur), générations mortes. Rien de nouveau sur
le réseau. Ce que chaque membre garde vient du rapport de stockage déjà demandé par
`clusterInfo()` (`StorageReport`, par map) : `ClusterInfoCollector` additionne les maps
`…/@blocks` de chaque membre dans `MemberInfo.Storage.blocks()` et `blockBytes()`, sans changer
aucun message. Les statistiques d'une arborescence n'ont pas de version locale : les références
d'un bloc vivent sur le primaire de son empreinte, une part par membre n'aurait pas de sens.

**Nettoyage.** Suppression, remplacement et abandon libèrent les blocs tout de suite, chaque bloc
sur toutes ses copies à la fois (`ALL` : le primaire reprend d'abord le bloc d'une copie s'il a
perdu le sien) ; si une copie ne répond pas, la génération reste morte dans son `BlockRef` et un
`sweep()` suivant la supprime, si bien qu'aucune copie ne survit à la suppression. Le `sweep()`
parcourt aussi **refs** et **manifests** : détenteur arrivé depuis plus de `staleAfter` dont le
contenu n'existe plus (un écrivain mort entre l'étape (1) et son manifeste), entrée de manifeste
d'un contenu disparu, générations mortes laissées par un supprimeur mort. Ce qu'une panne
laisse est repris par `sweep()`, à lancer de temps en temps : déplacements immobiles depuis
`staleAfter` terminés ou annulés, verrou expiré retiré, répertoires fermés par une suppression morte
rouverts, nœuds que plus aucun nom n'atteint (et non touchés depuis `staleAfter`) supprimés,
puis, comme avant, écrivains morts, contenus que plus aucun nœud ne désigne, lecteurs morts. Les nœuds
candidats viennent d'un balayage des maps ; ils sont confirmés par un parcours de l'arbre depuis la
racine, index par index, verrou tenu : un balayage peut manquer une partition qui change de
primaire, un parcours non.

**Limites.** Chaque création ou suppression réécrit l'index entier de son répertoire, et chaque
résolution lit l'index de chaque répertoire traversé : coût proportionnel à la taille des
répertoires traversés. Sur 3 nœuds locaux, 100 000 fichiers en 1 000 répertoires : listage de 100
fichiers 0,47 ms (47 ms avant, en parcourant `meta`), `attributes` à profondeur 2 0,34 ms (0,08 ms
avant, une lecture par chemin), création 4 100 fichiers/s (10 100 avant). Au-delà de quelques
dizaines de milliers d'entrées par répertoire, des sous-répertoires valent mieux.

**Blocs sur disque.** `internal.store.BlockPartitionStore` enveloppe le `PartitionStore` du nœud :
pour les maps `__legio.binary:<service>/<portée>/@blocks`, l'entrée garde sa version (horodatage, auteur) et une
référence de 37 octets (étiquette, longueur, SHA-256) ; les octets vont dans le `spi.BlockStore`,
sous un identifiant tiré du nom de map et de la clé, avec un en-tête qui répète map, clé, version
et empreinte. Le reste du nœud voit des entrées ordinaires : `get` et les parcours relisent les
octets, réplication, migration, transfert (`HandOff`) et `SYNCING` n'ont pas de code propre aux
blocs, et un bloc suit sa partition. Seuls les parcours qui jugent des versions
(`forEachVersion` : expiration, statistiques, comparaison des copies) ne relisent rien.

- `MemoryBlockStore` (défaut) : le tas, au plus la moitié par défaut. `DiskBlockStore` de `legio-persistence` (`LEGIO_FILES_STORE=disk`) :
  `<data dir>/blocks/<partition>/<id>`, format `LGBK | version | en-tête | données | CRC-32C`,
  écrit dans `<id>.tmp`, synchronisé, renommé, répertoire synchronisé ; dossier verrouillé ;
  limite de taille ; fichier `alive` daté toutes les 10 s.
- **Écriture refusée** (disque plein, limite) : le magasin lève une `IOException`, le primaire
  répond `Refused`, l'appelant échoue sans réessayer ailleurs, l'écrivain abandonne son contenu. Une
  copie de secours qui refuse fait échouer un envoi de fichier (`AVAILABLE`) ; sans niveau explicite,
  elle compte comme une copie injoignable (indice) ; une copie entrante
  (`SYNCING`) saute l'entrée, que la comparaison des copies retentera.
  `Refused` (type 68) ne va qu'à un appelant qui le lit (`MapRequest.readsRefused`) ; un autre
  appelant reçoit `Failure` avec la même raison et la traite comme une panne du primaire (il
  réessaie jusqu'à `operationTimeout`, puis échoue en citant le refus). Dans un lot (`BatchRequest`), une clé refusée compte comme
  `UNAVAILABLE`.
- **Bloc illisible** (CRC faux, fichier tronqué ou absent) : le magasin range le fichier dans
  `corrupt/`, `BlockPartitionStore` le signale et oublie l'entrée, comme jamais stockée. La lecture
  d'un fichier relit alors le bloc en `ALL` puis `QUORUM` (réparation à la lecture) ; la
  comparaison périodique des copies le recopie aussi, puisque l'entrée manque. `BlockScrub` relit
  en tâche de fond `LEGIO_FILES_SCRUB_RATE` octets par seconde, un verrou de partition par bloc,
  pour trouver les copies que personne ne lit.
- **Redémarrage** : `recover` relit les en-têtes (sans les données) et recrée les entrées avant que
  le nœud ne rejoigne le cluster. Le nœud jette ses blocs s'il est resté arrêté plus de
  `tombstoneTtl` d'après le fichier `alive` : les autres membres ont pu purger les marques de
  suppression qui l'emporteraient sur eux. `discardBlocks` ne vide que le magasin de blocs et les
  maps de blocs : le journal des maps persistantes, relu juste avant, n'est pas touché.
- **Reprise des fichiers en V1.** Les maps internes de l’arborescence (`meta`, `dirs`, `moves`,
  `contents`) restent en mémoire, même avec `persistentMaps("*")`. Lors du redémarrage d’un membre,
  les copies de ces métadonnées restées sur les autres membres permettent de retrouver les fichiers.
  Après un arrêt complet, les blocs peuvent encore être présents sur disque sans que le cluster
  puisse les rattacher à leurs chemins. `LegioFilesOnDiskTest` vérifie séparément la reprise des
  maps applicatives, la présence des blocs et l’accès au fichier sur deux membres redémarrés.
- **Limites** : une migration (`Pull`, `HandOff`) transfère la copie d'une partition par morceaux
  de 1 Mio (voir « Transferts découpés ») ; une sauvegarde (`backupCopy`) et sa restauration tiennent encore
  la partition entière en mémoire : il faut alors un tas qui contienne la plus grosse partition
  (fichiers / 271 × copies).
  Un nœud redémarré reçoit quand même les copies complètes des autres (sans les réécrire sur disque).

**`java.nio.file`.** `LegioFileSystemProvider` (schéma `legio:`) est déclaré dans `module-info` et
`META-INF/services` de `legio-files`. Chaque membre activant `LegioFiles.SERVICE` attache son système de fichiers à l’instance installée
par le JDK, sous le nom de son cluster ; l'arrêt le détache, un nœud arrêté est oublié à la lecture
suivante. `legio://<cluster>/<arbre>/<chemin>` nomme le cluster ; `legio:/<arbre>/<chemin>` désigne le
seul cluster avec un système de fichiers ouvert dans la JVM. Si le JDK ne charge pas le fournisseur (chargeur de classes
enfant), `LegioFiles.on(legio, "docs").path("a.pdf")` et `LegioFiles.fileSystem(legio)` marchent quand même.

## 12. Chiffrement côté client

Une map (`MapConfig.encrypted`) ou une arborescence (`FileTreeConfig.encrypted`) chiffrée l'est de
bout en bout : seule la JVM qui lit ou écrit a les clés (`spi.KeyProvider`) ; les nœuds stockent,
copient et transfèrent des octets scellés comme les autres, sans rien savoir du chiffrement.

- **Où.** `internal.crypto.EncryptedMaps` est un `Maps` que `Node` place devant celui de `data`
  quand la configuration a un `KeyProvider`. `LegioMap` et l’adaptateur de `legio-files` passent par lui sans le
  savoir. Il demande une fois par map sa `Protection` (`NONE`, `VALUES`, `KEYS_AND_VALUES`), donnée
  par `MapConfig`, ou par le `FileTreeConfig` de l'arborescence pour ses sept maps. Dans une
  arborescence chiffrée, les clés sont des identifiants aléatoires (nœuds, contenus, déplacements)
  protégés par HMAC ; noms et chemins ne sont que dans des valeurs scellées (index, `MoveRecord`).
- **Sources de clés.** `spi.KeyProvider.Sources` délègue à `legio-crypto` la lecture de
  l’environnement et des magasins PKCS12 applicatifs ainsi que la construction des clés.
  Le transport TLS utilise ses propres magasins.
- **Fournisseur.** `spi.ValueCipherProvider` charge `legio-crypto` dès que la JVM déclare
  un fournisseur de clés. `Codec.entries` associe à chaque map chiffrée son format de
  données et d’événements. `Binding` réutilise la même clé stockée pendant une opération.
  Le cœur fournit le cadrage d’affinité du sérialiseur et la source d’aléa du nœud.
  Il conserve les appels à `Maps.readPrimary` et les mutations conditionnelles, car
  ils doivent viser le primaire, respecter le niveau de cohérence et conserver le TTL
  sans exposer la couche de données au module. Un membre de stockage sans clés ne charge
  aucun moteur de chiffrement.
- **Format** (`MapCipher`) : `version (62) | drapeaux | longueur de l'identifiant | identifiant de
  clé | nonce (12 octets aléatoires) | chiffré AES-256-GCM | tag (16 octets)`. Drapeau 1 : la clé
  stockée est un HMAC ; un lecteur sans les clés (console web) l'affiche alors en hexadécimal sans
  tenter de la décoder. Données associées : en-tête, nom
  de la map, clé stockée ; une valeur déplacée vers une autre clé ou une autre map, ou un en-tête
  modifié, ne s'ouvre pas. 62 est un identifiant de type que `DefaultSerializer` réserve et refuse
  avec un message clair : une JVM sans le réglage qui lit une valeur chiffrée est prévenue.
- **Clés de map** : HMAC-SHA256(longueur et nom de la map, clé), 32 octets, déterministe ; la clé
  d'origine est dans le clair scellé (`longueur varint | clé | valeur`). `entries` rend les vraies
  clés ; `localKeys` est refusé (le nœud n'a que des HMAC). Une clé d'affinité garde un en-tête
  (section 5) devant son HMAC, avec pour hachage les 4 premiers octets de HMAC(-1 | hachage clair) :
  le même dans toutes les maps, donc des clés d'affinités égales restent ensemble entre maps
  chiffrées, sans que les membres voient l'affinité ni son hachage clair (ils voient seulement quelles
  entrées la partagent). Une longueur de nom négative sépare cette entrée de celles des clés.
- **Opérations.** Lectures et écritures simples scellent et ouvrent autour de la même
  `MapOperation`. `ReplaceIf` et `RemoveIf` comparent des valeurs en clair, ce que le primaire ne peut
  pas faire : `EncryptedMaps` lit la valeur (`Get`), l'ouvre, compare, puis envoie `ReplaceIf` /
  `RemoveIf` avec **les octets scellés lus** comme valeur attendue ; si une autre écriture est passée
  entre-temps, il relit. Un `false` n'est rendu qu'après une lecture qui a vu la clé absente ou une
  autre valeur : même atomicité que les versions en clair, un aller-retour de plus.
- **Calcul.** Les nœuds n'ayant pas la clé, `ClusterExecutor.aggregate`, `submitToKeyOwner` et
  `TaskContext.map` refusent une map chiffrée (`Node.encrypted`), avant tout envoi ; de même les
  traitements sur le primaire (`executeOnKey` et ses variantes, refusés par `EncryptedMaps`) et
  les requêtes (`Maps.query`, refusé par `EncryptedMaps` ; `MapConfig` refuse un index sur une map
  chiffrée).
- **Écouteurs.** Les événements arrivent scellés dans la JVM de l’écouteur.
  Quand `Entries.protectsKeys()` est vrai, `EncryptedMaps.subscribe` demande les valeurs
  même pour un abonnement aux clés seules. `legio-crypto` retrouve la clé dans la nouvelle
  valeur ou dans l’ancienne après une suppression. Le module restitue uniquement les
  données demandées par l’écouteur.
- **Nonces** : tirés du hasard de la `Machine` (`SecureRandom` en vrai, la graine en simulation, qui
  reste donc déterministe).
- **Rotation** : chaque valeur porte l'identifiant de sa clé ; la clé courante sert aux écritures.
  La clé HMAC ne tourne pas (elle fixe les clés stockées).

Plus tard : chiffrement au repos par les nœuds (option B, avec la persistance), rechiffrement de fond
des valeurs d'une ancienne clé, rotation de la clé HMAC (réécriture de toutes les clés).

## 13. Structures distribuées (jalon 2b)

[`legio-collections`](../legio-collections/README.fr.md) fournit `MemberStructures` via
`ServiceLoader`. Le fournisseur branche `Replicas` sur le canal `PeerReplication`
du membre. Le canal transporte les octets et vérifie l’admission. Le module
choisit la fusion, le découpage en lots et les réparations. Le premier accès
à une structure à copie locale ou le premier lot reçu lance la synchronisation.
Les maps partitionnées, files et topics ne lancent aucun échange périodique
de ce type.

`Replicas` envoie les modifications aux autres membres, y compris les membres légers
(message 58). La fusion est idempotente et indépendante de l’ordre d’arrivée.

Une incarnation est ici un processus : l’UUID du membre suivi d’un nombre tiré au hasard à
chaque démarrage. Un membre redémarré sous le même identifiant (`node.id`) écrit donc à côté de
ce qu’ont écrit ses processus précédents, jamais par-dessus, quelle que soit son horloge.

- Une clé de map garde la dernière version selon l’horloge hybride puis l’incarnation.
- Un compteur conserve le total signé de chaque incarnation. Seule cette incarnation
  modifie sa contribution. La somme prend la version la plus récente de chacune ; le total
  d’un processus arrêté reste compté.
- Un ensemble conserve le dernier ajout par élément et incarnation. Un retrait invalide
  les versions observées et gagne à version égale. Un ajout concurrent reste visible.

**Durée de vie d'une entrée de map** (`Registers`). L'écriture porte une échéance absolue, la partie
physique de son HLC plus le TTL, comme pour une map partitionnée. Elle fait partie de la version et
chaque membre la compare à sa propre horloge. L'expiration n'est pas une écriture : la valeur devient
la marque de sa propre version, sans changer de date, donc toute réécriture plus récente gagne et
toute version plus ancienne perd. Chaque version à échéance et chaque suppression porte aussi `hiddenUntil`, la
plus lointaine échéance des versions qu'elle a remplacées, infinie dès que l'une d'elles n'en avait pas.
La fusion garde la plus grande version et le plus grand `hiddenUntil`, y compris quand la version reçue perd :
le résultat ne dépend pas de l'ordre d'arrivée. Une version dont l'échéance est passée ne peut plus se montrer
nulle part ; sa marque ne sert plus que contre les versions qu'elle cache. Elle part donc 10 minutes
après `hiddenUntil` et sa propre échéance, et reste pour toujours si une valeur permanente a existé dessous.
Ce délai est une constante et non `tombstoneTtl`, car les membres doivent compter les mêmes marques.

Une purge par seconde, lancée par la première échéance écrite ou reçue, prend les entrées échues dans un index trié par
date, 1 000 par prise du verrou. Chaque expiration y passe une seule fois par membre, avec la dernière valeur visible.
Les empreintes échangées ne distinguent pas une valeur échue de sa marque. Elles excluent les marques périmées à
l'heure de l'émetteur, transmise avec elles, et chaque membre garde ces marques une minute de plus : des horloges ou des
purges décalées ne provoquent aucun renvoi.

**Écouteurs** (`Registers.Changes`, `LocalListener`). Une écriture, une fusion et une expiration comparent ce que la clé
montre avant et après, sous le verrou de la structure, et n'annoncent que les différences d'octets. Une valeur échue et
pas encore purgée est d'abord annoncée expirée. Chaque écouteur a une file de 10 000 changements et 64 Mio, remplie sous le verrou
donc dans l'ordre de la copie, et une tâche qui la vide. Le décodage et le prédicat tournent dans cette tâche. File pleine, il
compte ce qui est écarté jusqu'à l'avoir vidée, puis reçoit `lost` : la perte est toujours à sa place dans la suite. Aucun message n'est ajouté.

Une file est une entrée de map : son écouteur (`QueueEvents`) s'abonne à cette clé dans le [flux des événements de map](#événements-de-map-écouteurs)
par `ServiceMaps.listenData` et compare les séquences des éléments avant et après. `EntryCommand.change` réduit
ce que le primaire envoie aux seuls éléments concernés. Un primaire de la génération précédente envoie la file entière,
que l'abonné compare de la même façon.

Chaque structure nommée a son propre verrou et son index (clé, puis incarnation) : une
opération coûte ce que contient sa structure, jamais ce que contiennent les autres. Chaque
structure tient aussi une empreinte de 64 bits par 64e de ses clés, la somme des empreintes de
ses versions, mise à jour à chaque écriture. À chaque `syncInterval`, un membre envoie aux
autres ces empreintes (message 179), triées par nom puis par part : chaque message couvre une
plage de parts, et une part de la plage qu’il ne cite pas est vide chez l’émetteur. Le
destinataire pousse à l’émetteur son contenu des parts qu’il tient autrement, y compris celles
que l’émetteur n’a pas, puis répond par la liste des parts citées qui diffèrent ; l’émetteur lui
pousse à son tour son contenu de ces parts. Une modification perdue revient donc dès que l’un des deux
membres envoie ses empreintes, quel qu’il soit. Un cluster d’accord n’échange que des
empreintes ; un nouveau membre reçoit tout au premier échange. En
partant, un membre pousse encore tout son état et attend chaque accusé.

Le primaire décode la commande via le fournisseur local `EntryCommand.Provider`.
Il vérifie l’espace de données du service puis applique la commande sous verrou.
Le cœur conserve l’admission, la version, la réplication des partitions et la
décision de rejouer une lecture. Une commande de lecture ne peut pas produire
d’écriture. Le module interprète la capacité, les séquences et les écrasements.

`ReplicatedBuffer` encode chaque file ou topic dans une entrée des maps réservées
`__legio.service-data:collections/queues` et `__legio.service-data:collections/topics`, et les curseurs des abonnés dans `__legio.service-data:collections/topics-cursors`.
Ajout, lecture et retrait de la tête s'exécutent sur le primaire (`BufferAppend`, `BufferRead`,
`BufferPoll`, `BufferDrain`) : seuls les éléments concernés voyagent entre client et primaire. Un ajout ou un
retrait réécrit encore toute l'entrée sur le primaire et la réplique à ses sauvegardes, une fois par opération et
non par élément ; avancer un curseur n'écrit que ses 8 octets. Les retraits plus rares (un élément au milieu par l'itérateur) relisent
l'entrée et la remplacent si elle n'a pas changé ; après un conflit, le client relit. Après une
réponse perdue, il signale un résultat incertain pour éviter de rejouer le retrait. Une partition réseau peut créer deux primaires comme pour les autres maps.

`LegioQueue.drainTo` et `clear` retirent par lots de 128 éléments et 1 Mio au plus (`BufferDrain`), `addAll` ajoute par lots de la même taille
(`BufferAppend`). La limite borne ce qu'une réponse perdue emporte et le temps passé sous le verrou de partition. La réponse porte les bornes de la file après le
retrait, ce qui évite un dernier appel sur une file vide. Un lot n'est jamais rejoué. Une vue typée lit d'abord la tête sans la retirer (`peek`, une lecture, rejouable), vérifie les
éléments, puis retire ceux dont les séquences se suivent à partir de la première vérifiée : ni un autre lecteur ni un retrait au milieu ne peuvent lui faire prendre un
élément qu'elle n'a pas vu. `BufferPoll` et `BufferDrain` coupent l'entrée avec la même méthode, `BufferEntry.take`. Un primaire de la version précédente ne connaît pas le code 22 :
il répond par une erreur sans rien retirer, et l'appelant reçoit une `UnknownOutcomeException`.

`MultiMap` range les valeurs d’une clé dans une entrée de la map réservée
`__legio.service-data:collections/multimaps`, commune à toutes les multimaps. La clé de l’entrée est la longueur du nom
de la multimap, ce nom, puis la clé. Sa valeur est le nombre de valeurs, puis la longueur et les octets
UTF-8 de chacune, dans leur ordre d’ajout. Les commandes `Add`, `Remove`, `RemoveAll`, `Values` et `Count`
(types 17 à 21) s’exécutent sur le primaire et comparent des octets : le module ne désérialise aucun objet.
Une commande peut supprimer son entrée avec `EntryCommand.Outcome.removal` : retirer la dernière valeur laisse la même marque
de suppression que le retrait d’une clé de map. `Add` et `Remove` parcourent toute l’entrée, la réécrivent et la répliquent.

`RingBuffer` réutilise l’entrée d’un topic (`BufferEntry` : capacité, prochaine séquence, éléments avec la leur) dans la map réservée
`__legio.service-data:collections/rings`, précédée de deux champs. Le terme désigne le primaire du dernier ajout : l’UUID du
membre et l’epoch de la partition, donnés à la commande par `EntryCommand.Primary`. Le bord est la position qui suit le dernier élément écrasé.
`RingCommands.Add` (type 30) continue la numérotation tant que le terme est le même. Sinon la séquence repart de l’horloge
hybride, à un décalage tiré du terme, si elle est plus grande : un primaire en retard ou reparti de rien ne redonne
aucun numéro. `RingCommands.Read` (type 31) accepte la séquence d’un élément, la position qui suit un élément et le bord. Toute autre position
est un trou, que l’appelant reçoit en `SequenceGoneException`. Une série s’arrête aussi après le dernier des 65 536 numéros d’une
milliseconde, ce qui garde les numéros derrière l’horloge. Le décalage peut la faire partir près de ce dernier numéro : elle ne compte alors que
quelques éléments, et la suivante aussi tant que le terme est le même. L’attente d’une lecture relit le primaire toutes les 10 à 200 ms.
Un topic garde sa propre règle : après la perte de toutes les copies, ses séquences repartent de zéro.

`SharedList` range chaque liste dans une entrée de la map réservée `__legio.service-data:collections/lists` : l’ordre, le terme de
la dernière écriture, le nombre d’éléments, puis la longueur et les octets UTF-8 de chacun. `ListCommands.Insert`, `Set`, `Remove`
et `Read` (types 40 à 43) s’exécutent sur le primaire. Une écriture recopie les octets autour de l’élément concerné, sans décoder
les autres. L’ordre est un nombre qui nomme une disposition des éléments. Il est tiré de l’horloge hybride et du terme, et change à
la création, à une insertion avant la fin, à un retrait et à la première écriture d’un autre terme. Un ajout à la fin et un
remplacement le gardent. Le curseur d’un parcours porte l’indice suivant et l’ordre : `Read` refuse une page si l’ordre a changé,
ou si la liste est devenue plus courte que l’indice, ce qui arrive quand un primaire en retard n’a encore rien écrit.

La console passe le relevé du cluster à `CollectionCounts.from`. Le module compte
les entrées des deux maps de stockage et exclut les curseurs. L’affichage ne
dépend donc pas des noms internes des maps.

`nextId()` concatène en hexadécimal l’horloge hybride et l’UUID de l’incarnation du membre.

## 14. Sécurité du transport

Le trafic entre nœuds se protège **sous** le `Transport`, jamais dans les couches : `Messenger` et
les messages ne savent pas si les octets passent en TLS. La simulation n'a pas de réseau à protéger
et ignore la sécurité ; elle rejoue les mêmes scénarios qu'avant.

- **Contrat.** `spi.TransportSecurity(SSLContext tls, boolean verifyHostname, SecretKey
  clusterSecret)` arrive à chaque `TransportFactory` dans `Settings.security()` (`NONE` par défaut).
  Un transport qui ne sait pas l'appliquer doit refuser de s'ouvrir, jamais l'ignorer. `Node` la
  construit depuis `LegioConfig.tls()` (`TlsConfig` : magasins PKCS12 ou fichiers PEM, vérification `ca` ou
  `hostname`) et `LegioConfig.clusterSecret()` (clé HMAC-SHA256).
- **Certificats renouvelés en marche** (`internal.net.LiveTls`, `internal.node.NodeTls`). Le `SSLContext`
  du contrat est une façade : chaque fabrique de sockets ou moteur demandé vient du contexte JSSE du moment, qu'un
  rechargement remplace d'un bloc (clé, chaîne, autorités). Le nouveau contexte commence sans session TLS : rien de ce
  que l'ancien avait accepté n'est repris. La façade sert sans changement `PeerHandshake`, un `TransportFactory`
  personnalisé et `HttpsServer` (`LegioNode.followTls`).
    - `TlsConfig.load` lit tous les fichiers deux fois de suite et n'accepte que deux lectures identiques : jamais un
      mélange de deux versions, même derrière un lien symbolique échangé. Il exige aussi, démarrage compris, que chaque
      certificat soit assorti à sa clé (signature d'essai). Au rechargement, `TlsMaterial.check` exige en plus des
      certificats valides et acceptés par le magasin de confiance voisin. Un refus laisse tout en place et n'est journalisé que si sa raison change.
    - **PEM.** Le membre donne à `spi.PemProvider` les octets de la lecture stable. Le fournisseur
      de `legio-pem` les convertit en `KeyStore` en mémoire. La vérification et le renouvellement
      sont communs avec PKCS12. Le JDK ne lit que PKCS#8 : une clé PKCS#1 ou SEC 1 est enveloppée avec l'algorithme et la courbe de la
      clé publique du certificat. Les erreurs nomment le fichier et le problème, sans contenu ni exception d'origine.
    - `NodeTls` planifie une tâche par jeu de magasins, aucune sans TLS. Le contenu est comparé, sans surveillance
      du système de fichiers.
    - **Liaisons ouvertes.** Seul le côté appelant peut remplacer une liaison sans perte, puisque les requêtes ne
      partent que de lui. `TcpTransport.renewLinks` ouvre la nouvelle, la publie, puis retire l'ancienne, qui se
      ferme quand sa table des requêtes en attente est vide. Une requête s'inscrit dans la table avant de lire
      `retired`, le retrait fait l'inverse : soit le retrait la voit et attend sa réponse, soit elle voit le retrait et part
      par la nouvelle liaison, sans avoir été écrite. L'appelant ne sait pas quand son pair a rechargé : toute liaison TLS de plus d'une heure (`LINK_AGE`) est
      donc renouvelée, ce qui borne la durée d'un ancien certificat sans nouveau message entre membres. Une liaison que le
      pair refuse de renouveler reste ouverte : couper une liaison saine sur une rotation mal ordonnée isolerait des membres.
- **[Trusted Nodes](guides/trusted-nodes.fr.md)** est un mode optionnel du transport TCP intégré.
  La CLI et le processus `legio-console --trust-admin` partagent un registre local verrouillé,
  remplacé atomiquement. Le certificat HTTPS de l’autorité, transmis par l’invitation, est distinct
  de la CA qui signe les certificats mTLS des membres. Le candidat crée sa propre clé. L’approbation
  lie une empreinte de demande à l’adresse fixée par l’administrateur. La clé de signature ne rejoint
  jamais le cluster. Seul un profil administré nécessite `spi.PeerDirectoryProvider`. Dès la configuration,
  `legio-trust` lit et valide `node.properties` et fournit les chemins des magasins au membre.
  Celui-ci impose le mTLS, la vérification du nom d’hôte et le certificat approuvé.
  Une capacité individuelle permet à `PeerDirectory` de `legio-trust` de renouveler la liste
  des certificats admis. La durée de validité de dix secondes est mesurée sur l’horloge monotone
  depuis le début de la requête. Chaque extrémité contrôle l’empreinte de son pair après la poignée
  de main, y compris sur une session TLS reprise, puis pendant les échanges. Le renouvellement
  ferme aussi les connexions devenues interdites. Cette autorisation porte sur les liens TCP.
  La découverte, l’exécution locale et la sécurité de l’API HTTP restent distinctes.
- **Poignée de main** (`internal.net.PeerHandshake`, une fois par connexion TCP, avant toute trame) :
    1. avec TLS, TLS 1.3 seulement, certificat client exigé, vérification du nom côté appelant en mode
       `hostname`. Le côté qui accepte lit le premier octet : un enregistrement TLS (`0x16`) passe à
       `SSLSocket` (l'octet lu lui est rendu) ; un hello Legio en clair reçoit un refus en clair
       (« TLS required ») que l'appelant sait expliquer ; un nœud sans TLS qui reçoit `0x16` refuse.
    2. hello Legio : `int "LGIO" | protocole du cluster | drapeaux | nonce de 32 octets` ; la réponse donne un
       statut (OK, TLS exigé, secret exigé, pas de secret ici, version), puis, avec un secret, le nonce
       de l'accepteur et sa preuve ; l'appelant vérifie, envoie la sienne, l'accepteur rend un verdict.
       Preuve = HMAC(secret, étiquette du côté, nonce appelant, nonce accepteur) : rien de rejouable sur
       une autre connexion, rien de renvoyable à son auteur. Comparaisons en temps constant.

    Chaque lecture de la poignée de main est bornée par le `connectTimeout` ; elle tourne sur son propre
    thread virtuel, jamais sur la boucle d'acceptation. Les lectures ne sont pas tamponnées : aucun
    octet de la première trame n'est consommé.

- **Acceptation** (`internal.net.Acceptor`). Une connexion acceptée a trois fois le `connectTimeout` pour toute
  sa poignée de main (TLS, hello, preuve). Au plus 1 024 sont en cours à la fois, dont 512 par adresse : au-delà, la plus
  ancienne est fermée, et la connexion qui arrive garde sa chance. Un `accept()` en échec est repris
  après une pause qui double, de 10 ms à 1 s. Ces avertissements sortent au plus une fois par minute.
- **Refus.** `HandshakeException` porte une `Reason` ; `TcpTransport` journalise un refus en
  avertissement la première fois par couple (raison, pair), puis en debug : un nœud mal configuré
  qui réessaie à chaque synchronisation ne remplit pas les logs.
- **Multicast.** Avec un secret, chaque annonce finit par son tag HMAC (base64). Une annonce sans tag
  valide est ignorée (journalisée une fois) ; une annonce copiée fait seulement appeler l'adresse
  annoncée, où la poignée de main refuse qui n'a pas le secret.
- **Sans TLS**, le secret authentifie l'ouverture de connexion mais ne protège pas les trames
  suivantes (ni chiffrement, ni intégrité) : un intermédiaire peut injecter des trames, donc du code.
  Avertissement au démarrage.
- **Défaut fermé** (`internal.node.NetworkExposure`, transport TCP intégré seulement). Un membre
  exécute le code des autres (tâches, traitements, applications) : sans secret ni TLS, être joignable
  équivaut à exécuter le code de n'importe qui. Sans secret ni TLS, l'adresse d'écoute par défaut est
  `127.0.0.1` et l'adresse annoncée suit ; une adresse d'écoute, annoncée ou de seed hors boucle
  locale fait échouer le constructeur de `Node` (`LegioException`), sauf `LegioConfig.insecure()`
  qui ne laisse qu'un avertissement. Un nœud annoncé sur la boucle locale émet ses annonces multicast
  avec un TTL 0 (elles ne quittent pas la machine) et ignore celles d'adresses non locales.
- **Désérialisation Java** (`internal.serial.SerialFilter`, un `ObjectInputFilter` par nœud,
  construit depuis `LegioConfig.javaSerializationAllow()` et les types enregistrés) : posé sur chaque
  flux de `JavaSerialization` (valeurs) et de `TaskCodec` (tâches, mappers, traitements, requêtes,
  plans de datasets et de streams, broadcasts, exceptions renvoyées). Liste d'autorisation : paquets
  exportés de `java.base`, `io.fginc.legio.**`, classes définies par le chargeur d'une application
  déployée (la classe exacte que nomme un `spi.DeploymentTrust`), types enregistrés, motifs configurés ; le filtre JVM éventuel est
  fusionné (un refus l'emporte). Une classe refusée lève l'exception à la lecture de son descripteur,
  avant toute instanciation ; le message nomme la classe.
- **Tâches** : `ComputeService` refuse (`TaskAnswer.refused("not a member")`) une requête dont
  l'appelant déclaré n'est ni lui-même ni un membre de sa vue (uuid, adresse et rôle). L'appelant
  réessaie : un membre qui vient d'entrer finit par être vu. Sans secret, cette identité n'est que
  déclarée ; le secret ou TLS l'établit.
- **Longueurs bornées.** Un pair connecté ne peut pas faire allouer plus que ce qu'il envoie. Le
  corps d'un message est au plus `maxMessageBytes` (64 Mio par défaut, de 16 Mio à 1 Gio,
  `LEGIO_MAX_MESSAGE_BYTES`, la même valeur sur tous les membres) ; une trame annoncée au-delà ferme
  la connexion avant toute lecture du corps, et un corps admis est alloué par paliers de 1 Mio qui
  doublent à mesure que les octets arrivent. Ce qui grandit avec les données voyage par morceaux :
  copies et transferts de partitions, lots (`putAll`, `executeOnEntries`), événements, état des maps
  répliquées, plages réparées, état des points de reprise et instantanés Raft (au plus 1 Mio
  chacun, `Messenger.PIECE_BYTES`, un élément plus gros partant seul), réponses de requêtes et
  listes d'entrées (8 Mio par page, plus une partition), plages de blocs de shuffle (au plus 8 Mio
  par réponse, `DatasetService.FETCH_BYTES`, un enregistrement plus gros lu en plusieurs plages), blocs de fichiers (4 Mio). Ce qui reste d'un seul tenant est refusé tout de suite au-delà
  du plafond moins 128 Kio (`Messenger.maxItemBytes`) : une entrée de map (moitié de cette taille,
  pour qu'un événement porte l'ancienne et la nouvelle valeur), une entrée de map répliquée, une
  tâche et son résultat (la tâche échoue), une commande ou requête CP (`LegioException`, le groupe
  continue). Restent bornés par la seule taille d'un message : la réponse d'une partition à une
  requête et le résultat d'un job de dataset sur un membre (`collect`). Chaque
  corps se lit dans une `spi.BoundedInput`, qui connaît les octets restants :
  `Wire.readBytes` et `BoundedInput.count(in, octetsMinParÉlément)` refusent (`IOException`,
  réponse `Failure`) une longueur négative ou plus grande que ce qui suit, avant toute allocation ; tout tableau ou collection
  dimensionné par une longueur lue passe par eux. Les records stockés dans les maps (fichiers,
  flux, datasets, CP) se lisent de la même façon. L'émetteur refuse d'envoyer un message au-delà du
  plafond, sans fermer la connexion : la requête échoue en `MessageTooLarge` (le message nomme le
  type, la taille et `maxMessageBytes`), une réponse trop grosse est remplacée par un `Failure` qui
  le dit. Une `OutOfMemoryError` pendant le décodage ou le service d'un
  message fait échouer ce message seul (`Failure`, ou fermeture de la connexion), pas le nœud ;
  avec `-XX:+ExitOnOutOfMemoryError`, la JVM s'arrête quand même.
- **Collisions de hachage.** Les index des stores (`InMemoryPartitionStore`, la table hors tas)
  hachent les clés avec `spi.KeyHash` : SipHash-2-4 sous une graine tirée au hasard par store, jamais
  transmise ni stockée. Des clés choisies pour partager un `Arrays.hashCode` ne se suivent plus dans
  une chaîne de sondage. Le **placement** en partitions garde son hachage sans graine (voir
  « Affinité ») : il doit être le même sur tous les membres et d'un redémarrage à l'autre (maps
  persistantes). Des clés choisies peuvent donc tomber dans une même partition, ce qui charge un
  primaire sans rendre une opération linéaire.
- **API HTTP** (`legio-server`) : `HttpSecurity` choisit HTTPS (`HttpsServer`, TLS 1.3) et un
  `com.sun.net.httpserver.Authenticator` posé sur chaque contexte sauf `/health`. Chaque jeton
  correspond à un principal `MapAccess`. Les routes globales sont réservées à l’opérateur, `/metrics` aussi au droit
  `metrics`. Un appelant qui n’a que ce droit est refusé avant le handler de toute autre route.
  Les handlers des maps vérifient le nom décodé avant de demander la map à Legio et filtrent
  le catalogue JSON selon les mêmes droits. Les membres intégrés restent de confiance.
- **Secrets en fichiers** (`legio-server`, `legio-console`) : au démarrage, `SecretFiles.resolve` remplace chaque
  variable `LEGIO_<NOM>_FILE` par `LEGIO_<NOM>` lue dans le fichier, puis cette vue de
  l'environnement sert à `HttpSecurity` et à `LegioConfig` ; les deux formes ensemble arrêtent le
  serveur. Le chart monte ainsi chaque secret en lecture seule, hors de l'environnement du
  conteneur. `ArrowPython` lance Python en `-I`, dans un répertoire privé, avec un environnement
  réduit (`childEnvironment`) : un script ne lit ni les réglages ni les secrets du nœud.

## 15. Mode CP (Raft)

Le cœur fournit `spi.ConsensusGroup` pour soumettre une commande, effectuer
une lecture linéarisable ou attendre une réponse du leader. Chaque fournisseur
décrit une `spi.StateMachine` déterministe. Le membre sans CP ne charge
aucun fournisseur de consensus. Quand CP est configuré, le cœur cherche un
unique fournisseur de `engine.Consensus.Provider` avant d’ouvrir le transport.
[`legio-raft`](../legio-raft/README.fr.md) fournit `RaftService`, qui réplique les
commandes et les instantanés. `RaftNode` gère les élections et le journal.

- **Liaison.** `ConsensusHost` fournit la vue des membres et publie leur identité
  de stockage. Il limite les messages du fournisseur aux identifiants 160 à 169.
  Le module utilise les contrats `spi.Message`, `spi.MessageType` et `spi.JournalDisk`
  sur le même transport et le même disque que le membre, y compris en simulation.
- **Enregistrement.** Le fournisseur Raft crée `metadata` quand CP est activé. Avec des
  votants fixes, il crée aussi `legio.engines` pour les moteurs. Au démarrage,
  le fournisseur `MemberConsensus` de [`legio-cp`](../legio-cp/README.fr.md) enregistre
  ses deux groupes avant que le membre rejoigne le cluster. Les votants et
  les membres appelants des structures CP doivent charger le même fournisseur.
- **Membres CP.** Candidats : les membres de données qui publient l'attribut réservé `legio.cp`
  (`CpAttribute` : `<raftId>;<p:|b:|a:><boot>`), triés par génération (démarrage du processus) puis
  uuid. Cet ordre ne change pas pour les membres déjà là quand un autre arrive, et tous le calculent
  pareil. Les `count` premiers proposent l'identifiant de leur liste (`p:`, hachage FNV des raft ids) ;
  quand tous les membres de données publient et que les `count` premiers proposent la même depuis
  `bootSettle` (1 s), chacun l'enregistre (`RaftStore.Boot`, durable) et forme les groupes avec ces
  membres initiaux (`b:`). Un membre sans formation qui voit un candidat publier `b:X` ou `a:X` rejoint
  X et l'enregistre (`Boot` durable, liste vide), comme membre initial si X est une liste qu'il a
  lui-même proposée ; dès lors il ne propose plus rien. Une coupure qui isole les membres CP ne peut
  donc pas former de seconds groupes de l'autre côté : ses membres ont vu X et aucun ne propose
  (`SimulatedCpFormationTest`). Reste hors de portée un ensemble d'au moins `count` membres de données
  qui n'ont jamais vu X (démarrés à part) : ils forment les leurs. Chaque message Raft porte
  l'identifiant de la liste et le raft id du destinataire : deux formations ou deux incarnations ne se
  mélangent pas. Un membre ajouté plus tard par le leader reçoit `Append` ; il publie `a:` dès qu'il
  tient une copie (il figure parmi les membres du groupe), rien sinon.
- **Raft id.** Persistant avec les maps persistantes (`<persistenceDir>/raft/node`), sinon nouveau à
  chaque démarrage : un membre en mémoire qui redémarre est un nouveau pair, et l'ancien est remplacé.
- **Élection.** Délai aléatoire de 1 à 2 s. Pré-vote d'abord (aucun terme ne monte sans majorité
  possible) ; un membre qui a entendu un leader depuis moins du délai minimum refuse son vote
  (stabilité du leader). Un message d'un pair dont le terme dépasse 2^62 (`RaftNode.MAX_TERM`,
  jamais atteint par des élections réelles) est refusé et journalisé : aucun terme ne peut bloquer
  les élections en atteignant `Long.MAX_VALUE`. Le terme et le vote sont synchronisés sur disque avant la réponse. Un leader
  sans accusé d'une majorité pendant le délai maximum se retire (check-quorum).
- **Réplication.** Battement toutes les 100 ms, `Append` groupés sous 64 Kio, indice de conflit pour
  reculer vite. Le leader écrit une entrée NOOP au début de son terme et ne valide que des entrées
  de son terme (les plus anciennes le sont avec elles). `apply` reçoit l'index et le temps du journal
  à l'écriture de l'entrée : jamais l'horloge du membre qui applique. Ce temps n'est pas une date :
  un nouveau leader repart du temps de la dernière entrée de son journal et l'avance avec son horloge
  monotone (`RaftNode.logTime`), si bien qu'une horloge murale déréglée ne le fait ni sauter ni
  geler, et que le temps d'une élection ne compte pas. Le leader passe chaque
  commande à `StateMachine.check` (décodage complet depuis les seuls octets : type connu, aucun
  champ coupé, aucun octet en trop, aucune longueur ni aucun compte au-delà de la fin) avant de
  l'ajouter au journal ; une commande refusée n'y entre pas et l'appelant reçoit `Rejected`
  (`ForwardResponse.REJECTED` avec le motif quand l'appel est transféré). Chaque copie repasse
  `check` avant `apply` : une entrée refusée (venue d'un leader fautif) est sautée de la même façon
  partout, son soumetteur reçoit `Rejected`, et les copies restent égales, y compris en rejouant le
  journal après un redémarrage. Une requête refusée par `query` donne aussi `Rejected`. Une
  exception dans `apply` d'une commande acceptée est un bug, journalisé en erreur. `apply` étant
  déterministe, chaque copie la rencontre à la même entrée, y compris en rejouant son journal : le
  soumetteur reçoit `Rejected` et le groupe continue avec l'entrée suivante, partout. Ce que la
  commande a changé avant de lever reste, pareil sur chaque copie. Les clients CP ne renvoient pas
  une commande refusée ainsi.
- **Changement de membres.** Une entrée `CONFIG` par membre ajouté ou retiré, effective dès son
  ajout au journal, jamais deux en cours. Toutes les secondes, le leader retire un membre CP parti
  pour de bon (mort ou parti dans l'appartenance, ou republié avec un autre raft id), puis ajoute le
  premier candidat qui n'est pas membre CP.
- **Snapshots.** Après chaque lot, le groupe vérifie le nombre et la taille des entrées appliquées
  depuis le dernier snapshot. Il compte les données et 21 octets de métadonnées par entrée,
  hors en-têtes du stockage sur disque. Le premier seuil atteint déclenche un snapshot.
  Le seuil en nombre vaut `cpSnapshotEntries`. Le seuil en octets est le plus élevé entre 16 Mio et
  la taille de l’état encodé du snapshot précédent. Un état volumineux peut ainsi recevoir davantage de
  changements avant que le seuil en octets soit atteint.
  La machine fige son état sous le moniteur du groupe. Elle copie les structures mutables et partage
  les tableaux d’octets immuables. Le coût de cette étape dépend du nombre d’éléments. Une tâche
  encode ensuite cet état hors du moniteur. Un seul snapshot local par groupe peut être en cours,
  écriture comprise. Le journal conserve les entrées reçues entre-temps. Si le seuil a de nouveau
  été franchi, le groupe prend alors un seul snapshot à l’index le plus récent. Si un snapshot
  distant plus récent a été installé, le groupe écarte le résultat local. Sinon, il conserve le
  suffixe du journal tel qu’il est au moment de publier le snapshot.
  Sur disque, le groupe calcule un seul CRC sur les métadonnées et l’état encodé. Il écrit l’en-tête
  et les métadonnées, puis l’état par tranches de 1 Mio au plus depuis le tableau d’octets. Il
  synchronise le fichier avant de remplacer le snapshot précédent, puis réécrit le suffixe du journal.
  Le journal en mémoire garde aussi les dernières entrées couvertes par le snapshot dans la limite
  des deux seuils. Le leader conserve en plus les entrées nécessaires pour finir de transférer
  un ancien snapshot à un suiveur qui répond.
  Un suiveur un peu en retard rattrape donc par `AppendRequest`. Un suiveur trop en retard reçoit
  `SnapshotRequest` par morceaux de 64 Kio, et le transfert va au bout du snapshot par lequel il a
  commencé, même si le leader en prend un plus récent entre-temps. Le suiveur refuse un snapshot
  plus grand que le plus grand tableau, ou que sa machine ne sait pas relire, sans rien changer. Un
  suiveur refuse en entier un `Append` dont une entrée `CONFIG` est illisible : son journal en
  mémoire et celui du disque restent pareils.
- **Lectures.** `query` : le leader note son index de validation, confirme qu'il l'est encore par
  un tour de battements accusé par une majorité, attend d'avoir appliqué jusque-là, puis interroge
  son `StateMachine`. `watch(requête, attente)` lit de même par `StateMachine.watch`, mais tant que
  la machine n'a pas de réponse (null) le leader garde la lecture et la réévalue après chaque
  entrée appliquée ; il répond vide à la fin de l'attente (vérifiée à chaque tick), et la lecture
  échoue comme les autres s'il cesse de mener. Une attente, pas un sondage : rien au journal.
- **Transfert.** Un membre qui ne mène pas envoie `SubmitRequest`/`QueryRequest`/`WatchRequest` au leader qu'il
  connaît (sinon à un membre CP, vivants d'abord) ; `ForwardResponse` donne le résultat ou le leader
  à essayer. Chaque essai est borné au délai d'élection minimum (un message perdu ne bloque pas
  toute l'opération), plus l'attente d'un `watch`, l'ensemble à `operationTimeout`. Un essai répété peut appliquer une commande
  deux fois : les commandes doivent être idempotentes. Un membre hors du groupe n'entend parler du
  leader que par ses propres opérations : `RaftGroup.leader()` y reste vide jusqu'à la première
  réponse, puis donne le membre qui a répondu, ou le leader désigné par un membre qui ne l'était pas.
- **Concurrence.** L'état d'un groupe change sous son moniteur ; les envois et les complétions de
  futures sortent par une file vidée hors du verrou. Toutes les minuteries passent par `Scheduler` :
  la simulation (`SimulatedRaftTest`, `RaftProbe`) rejoue chaque scénario de façon déterministe et
  vérifie un leader au plus par terme, la correspondance des journaux, la conservation des entrées
  validées et des machines d'état égales au même index.
- **Stockage** (`DiskRaftStorage`, par groupe sous `raft/groups/<nom en hexadécimal>`) : `vote` et
  `snapshot` remplacés atomiquement (fichier temporaire, sync, renommage, sync du répertoire) ;
  `log` en ajout seul (enregistrements longueur + CRC-32 : entrée ou troncature), réécrit au
  démarrage et à chaque snapshot (snapshot d'abord, journal ensuite). Au chargement, seul le dernier
  enregistrement du journal peut être déchiré (en-tête ou contenu coupé par la fin du fichier, CRC
  faux tout à la fin, zéros après le dernier enregistrement entier) : il est ignoré, il n'avait pas été
  accusé. Tout autre dégât (CRC faux suivi de données, trou dans les index, `vote` ou `snapshot`
  illisible ou vide) fait échouer `load` avec le fichier et la position : rien n'est réécrit. Après
  un arrêt entre les deux écritures de `saveSnapshot`, l'ancien journal reste : s'il tient l'index du
  snapshot avec un autre terme, il précède le snapshot et ses entrées sont jetées. Un échec de
  `load` ou de toute écriture arrête la copie du groupe pour de bon (`RaftNode.storageFailed`) :
  l'état en mémoire (terme monté, vote) peut différer du disque, donc elle ne vote plus, n'accuse
  plus, ne mène plus, ne s'applique plus, répond comme un membre sans copie (terme 0, `REFUSED`), et
  son rôle devient `FAILED`.
- **Écriture groupée** (group commit). Sous le moniteur, une copie n'ajoute qu'au journal en
  mémoire et met l'écriture en file (`LogWrite` : ajout, troncature, snapshot, dans l'ordre du
  journal). Une tâche d'écriture (`cp-log`) prend toute la file d'un coup et la donne au stockage
  hors du moniteur : les ajouts contigus deviennent un seul `append`, donc un seul sync pour toutes
  les commandes arrivées pendant le sync précédent. Le leader diffuse une entrée aux suiveurs sans
  attendre son propre disque, et ne se compte dans la majorité que jusqu'à `written`, le dernier
  index que son stockage tient (abaissé par une troncature). Un suiveur écrit la file avant de
  répondre à `AppendRequest` ou `SnapshotRequest` : il n'accuse que ce que son disque tient. Les lots
  passent un par un (verrou `writer`), dans l'ordre où ils ont été pris. Le vote reste écrit sous
  le moniteur, avant toute réponse. Avec un stockage en mémoire (`onDisk()` faux), rien n'est mis
  en file.
  `SimulatedRaftGroupCommitTest` (sur disque) : une rafale de 40 commandes coûte au
  plus 10 syncs au leader, et une histoire d'ajouts et de lectures concurrents, traversée par deux
  chutes du leader dont une coupure de courant, reste linéarisable (chaque valeur acquittée est
  dans le journal final, dans l'ordre du temps réel ; chaque lecture en est un préfixe qui contient
  ce qui était acquitté avant elle et pas moins qu'une lecture finie avant elle).
- **Messages** 160 à 169 (`RaftMessages`) : vote (et pré-vote), `AppendRequest`, `SnapshotRequest`,
  `Submit`, `Query` et `Watch` (169) transférés, et leurs réponses.

### Structures CP : sessions, verrous, compteurs, références, sémaphores, comptes à rebours

`legio.cp().lock(name)`, `atomicLong(name)`, `atomicReference(name, codec)`, `semaphore(name)` et
`countDownLatch(name)` passent par un seul groupe Raft,
`cp-structures`, enregistré au démarrage de chaque membre par `ConsensusProvider`. Sa machine à
états, `CpStructuresStateMachine` (`legio-cp`), tient les sessions, les verrous, les sémaphores,
les compteurs, les références et les comptes à rebours ; le client de chaque membre, `CpStructures`, tient sa session, rejoue les commandes
et fait attendre les threads par le `ServiceScheduler`.

- **Un seul groupe.** Une session qui expire libère dans la même entrée du journal tous ses verrous
  et tous ses permis ; deux groupes demanderaient une coordination entre eux.
- **Sessions.** Ouverte par une commande (son id est l'index de cette commande), avec son TTL
  (`cpSessionTtl`, 30 s) et un secret tiré au hasard par le membre qui l'ouvre : toute commande de
  la session (heartbeat et fermeture compris) porte ce secret, et une commande avec un autre secret
  est refusée (`REFUSED`) sans rien changer ; un membre ne peut donc pas libérer le verrou d'une
  autre session en devinant son id. Chaque commande de la session la renouvelle, les heartbeats aussi (un
  tous les tiers du TTL, tant que le membre tient quelque chose ou s'en est servi depuis moins d'un
  TTL ; sinon il la ferme). L'expiration se mesure avec le `time` des entrées (l'horloge du leader
  à l'ajout), jamais avec l'horloge locale : tous les membres expirent la même session à la même
  entrée. Une entrée qui arrive plus d'un demi-TTL après la précédente (aucun leader pendant ce
  temps, puisqu'un membre vivant envoie un heartbeat tous les tiers de TTL) compte comme un
  renouvellement de chaque session dont la dernière commande à elle précède ce silence de moins
  d'un TTL : une élection n'expire jamais un membre vivant, et la session d'un membre mort expire un
  TTL d'activité après le retour du groupe, même si les membres vivants, avec un TTL plus long,
  écrivent moins souvent (un silence ne renouvelle une session muette qu'une fois).
- **Jeton de fencing.** L'index de log de la commande qui accorde le verrou à un nouveau
  propriétaire (session, thread) : strictement croissant entre propriétaires, leaders et
  redémarrages, sans compteur à part. La réentrance garde le jeton.
- **Une seule application.** Chaque commande d'une session porte (session, séquence, plancher). La
  réponse est gardée jusqu'à ce que le plancher du client (sa plus petite séquence en cours) la
  dépasse ; un rejeu reçoit la réponse gardée ; une séquence sous le plancher (abandonnée) est
  refusée. Une session expirée garde ses réponses le temps que son client peut rejouer (deux
  `operationTimeout`), et n'applique plus rien ; une prise de verrou ou de permis qu'elle avait
  accordée répond pourtant `EXPIRED` au rejeu (ce qu'elle tenait est libre), jamais l'ancien jeton.
  Si la session a expiré pendant qu'une commande était rejouée, une prise de verrou ou de permis
  recommence donc dans une nouvelle session ; un changement de compteur échoue plutôt que de
  compter deux fois. Un changement de compteur envoyé et resté sans réponse, ou dont l'appelant est
  interrompu, lève `UnknownOutcomeException` ; tout autre échec garantit que rien n'a été appliqué.
- **Fonctions.** `alter`, `alterAndGet` et `getAndAlter` n'envoient jamais leur fonction. L'exécuter
  dans la machine à états exigerait sa classe sur chaque membre et un déterminisme que rien ne
  vérifie : une fonction qui lit l'heure suffirait à faire diverger les copies et à changer l'état au
  rejeu du journal. `OptimisticChange` la fait donc tourner chez l'appelant : lecture linéarisable,
  fonction, `compareAndSet`, puis de nouveau après une pause aléatoire si une autre écriture est
  passée entre les deux, pendant au plus `operationTimeout` (`CpConflictException`). Un
  `compareAndSet` au résultat inconnu arrête la boucle, sans nouvelle exécution. La boucle ne connaît
  que `Cell<T>` (lecture, `compareAndSet`, égalité) : elle sert à toute valeur qui offre ces trois opérations.
- **Appels asynchrones.** Les commandes et les requêtes sont des futurs jusqu'au groupe : l'appel
  synchrone attend ce futur, l'appel asynchrone le rend. L'envoi et la livraison passent par de courts
  threads virtuels, pour que ni l'appelant ni ses actions chaînées ne bloquent un thread de Raft ou du
  réseau ; une variante à fonction en garde un, où tourne la fonction. Le groupe garde les réponses
  d'une session depuis sa plus ancienne commande en cours : le nombre d'appels asynchrones est borné
  par membre (`CpAtomicLong.MAX_ASYNC`), et l'appel de trop est refusé sans rien envoyer.
- **Permis.** Un sémaphore garde ses permis libres et ceux de chaque session. Son total en est la somme, jamais
  écrite dans l'instantané, dont le format ne change donc pas. `SEMAPHORE_INCREASE` et `SEMAPHORE_REDUCE` ne touchent
  que les permis libres, qui passent sous 0 après une réduction plus grande qu'eux, et refusent (`REFUSED`) un total
  hors de 0 à `Integer.MAX_VALUE`. Une réponse perdue lève `UnknownOutcomeException`, comme pour un compteur.
  `SEMAPHORE_DRAIN` est une prise : sa réponse porte le nombre de permis, que `CANCEL` relit pour les rendre.
- **Références.** Une référence est une suite d'octets par nom, ou rien (`null`). Le codec tourne chez
  l'appelant, et la machine à états compare les octets sans les interpréter : aucune copie n'a besoin de la
  classe de la valeur. `REFERENCE_SET` ne renvoie la valeur remplacée que pour `getAndSet`, puisque la réponse
  est gardée jusqu'au plancher de la session. La borne (`LegioReference.MAX_BYTES`, 64 Kio) est vérifiée par
  l'appelant avant l'envoi, puis par `check` avant l'entrée au journal. L'instantané passe en version 2 dès
  qu'une référence a une valeur, et reste sinon en version 1. Le contrat est celui de `legio-api` : un client
  HTTP passe par `/portable/reference/`, où le serveur emploie la session CP de son membre. Le client n'a donc
  pas de session, et ne rejoue rien : le rejeu reste dans le cluster, où la séquence le rend sans effet.
- **Comptes à rebours.** `LATCH_SET` ouvre un tour, nommé par l'index de son entrée au journal : aucun autre tour
  n'a ce numéro. La machine ne garde un nom que tant que son compte est au-dessus de 0, donc un tour fini ne coûte rien.
  `countDown` lit le tour ouvert, puis envoie `LATCH_COUNT_DOWN` avec son numéro : une commande en retard ne trouve
  pas ce tour et ne change rien. `await` lit aussi le tour, puis observe sa fin sur le leader (`WATCH_LATCH`, sans
  entrée de journal) : la réponse est la même que le tour soit fini, ou fini et suivi d'un autre. Une attente
  n'a pas de session, et la fermeture du membre la termine. L'instantané passe en version 3 tant qu'un tour est
  ouvert, et garde sinon la version 1 ou 2. Par HTTP, `/portable/latch/` suit les règles de `/portable/reference/`.
- **Prises abandonnées.** Une prise dont l'appelant est parti (`lock()`/`acquire()` en échec sur
  `operationTimeout` alors que la commande a pu s'appliquer, thread interrompu pendant l'attente)
  est rendue par `CANCEL(séquence)`, renvoyée par le client jusqu'à réponse ou fin de la session :
  la machine annule la prise si elle a eu lieu, ou fait refuser (`STALE`) la commande si elle arrive
  après. Le client compte ce que tient sa session à l'arrivée de la réponse, avant que le thread ne
  reparte, et ne le décompte qu'au rendu ou à l'annulation : il ne ferme jamais comme inactive une
  session qui tient encore quelque chose. Une commande compte dans sa session dès qu'elle reçoit sa
  séquence, sous le même moniteur que la lecture de la session ; si celle-ci vient de finir, la commande
  n'est pas envoyée et prend la suivante. Une prise accordée dans une session que le client sait finie
  n'est rendue à personne : la commande recommence, comme après `EXPIRED`.
- **Attente.** Un `LOCK` ou un `SEMAPHORE_ACQUIRE` qui ne peut pas être accordé entre dans la file
  du verrou ou du sémaphore, dans la machine à états, et répond `QUEUED` (réponse gardée sous sa
  séquence). Ce qui libère (rendu, expiration ou fermeture de session, annulation, initialisation, ajout de permis)
  accorde dans la même entrée au premier de la file : le verrou, avec pour jeton l'index de cette
  entrée, ou les permis, dans l'ordre strict d'arrivée (un demandeur qui veut moins de permis ne
  passe pas devant). La réponse gardée devient alors celle de l'octroi. Le client garde la séquence
  en cours et attend par `RaftGroup.watch` (`WATCH_GRANT`, session, séquence) : une lecture
  ReadIndex sans entrée, que le leader garde et réévalue après chaque entrée appliquée
  (`StateMachine.watch`), et à laquelle il répond dès que la commande n'attend plus, ou vide après
  au plus `operationTimeout / 2`. Un membre qui n'est pas leader transmet par `WatchRequest`. Une
  attente bornée qui échoue, ou un thread interrompu, rend sa place par `CANCEL` (qui annule aussi
  un octroi arrivé entre-temps) ; une session qui expire quitte toutes les files, et son client
  reprend dans une nouvelle session. `tryLock()` sans attente n'entre pas dans la file (`WAIT`).
  Attendre n'écrit donc rien au journal.
- **Interruption et octroi.** Le futur sur lequel le thread attend tranche : s'il porte déjà l'octroi, l'appel le
  rend et remet le drapeau d'interruption ; sinon l'interruption le fait échouer, et l'octroi qui arrive ensuite trouve ce
  futur terminé et part en `CANCEL`. La séquence d'un octroi reste en cours jusque-là : la retirer plus tôt laisserait une
  autre commande du membre avancer le plancher, et le groupe oublierait la réponse que `CANCEL` doit annuler.
  `unlock()` et `release()` attendent leur réponse malgré l'interruption.
- **Possession.** Le client garde ce que chaque thread tient (verrou, thread, jeton, nombre de prises), écrit quand l'appel rend
  le jeton, effacé avec la session. Cette table suffit pour répondre non, et pour refuser un `unlock()` : un octroi en cours de
  restitution n'appartient à personne. Pour répondre oui, `QUERY_LOCK` doit donner le même jeton, qui identifie l'octroi, et la
  session actuelle. Le nombre de prises est le plus petit des deux : le groupe compte parfois un octroi en cours de
  restitution, et le membre une libération dont la réponse s'est perdue.
- **Lectures.** `get()`, `isLocked()`, `availablePermits()` passent par `query` (ReadIndex, sans
  entrée) ; une session expirée compte encore jusqu'à la prochaine entrée.

Tests : `CpStructuresStateMachineTest` (machine pure : jetons, réentrance, expiration, silences,
rejeux, instantanés, rejeu d'un journal aléatoire, secrets, annulation, files d'attente),
`CpStructuresTest` (client sur un faux groupe : réponses perdues, majorité absente, détenteur coupé,
sessions inactives fermées, une commande par attente, ordre d'arrivée), `CpStructuresFailuresTest` (prises abandonnées : réponse perdue, thread interrompu, commit
lent, rejeu après expiration), `CpSessionEndTest` (session fermée ou expirée pendant qu'une commande est en route), `CpAtomicLongTest` (valeurs avant et après, réponses perdues,
résultats inconnus, conflits de fonctions, borne et threads des appels asynchrones),
`SimulatedCpAtomicLongTest` (vrai Raft : leader tué après l'application et avant la réponse, chute
du leader sous des changements concurrents, majorité absente),
`FencedLockTest` (inspection, interruptions, octroi et interruption forcés dans les deux ordres, session perdue à l'insu du
membre), `CpLockStateTest` (journal et instantané de la version 0.9.0), `SimulatedCpLockTest` (vrai Raft : interruptions autour
d'un changement de leader, sur un membre coupé et pendant l'octroi),
`CpSemaphorePermitsTest` (machine pure : bornes, files, expiration, rejeu, modèle aléatoire, journal et instantané de
la version 0.9.0), `CpSemaphoreTest` et `SimulatedCpSemaphoreTest` (réponses perdues, leader tué, détenteur mort),
`CpAtomicReferenceTest` et `SimulatedCpAtomicReferenceTest` (mêmes pannes, octets comparés, un seul
gagnant par valeur remplacée), `CommonReferenceContractTest` (`legio-server` : mêmes scénarios sur un membre, un
membre lite et le client HTTP),
`CpLatchStateTest` (machine pure : tours, rejeux, commandes en retard, versions d'instantané, journal de la version
0.9.0), `CpCountDownLatchTest`, `SimulatedCpCountDownLatchTest` (leader tué avant sa réponse ou pendant les attentes,
participant mort, redémarrage du cluster entier) et `CommonCountDownLatchContractTest` (`legio-server` : les quatre accès),
`SimulatedCpStructuresTest` (vrai Raft, détenteur tué, détenteur isolé et fencé,
compteur exact pendant la chute du leader, attentes servies dans l'ordre sans entrée de journal) ; `SimulatedCpRejectTest` (vrai Raft : commandes et requêtes malformées
refusées par les groupes des structures et des maps, aucune copie cassée).

**Maps CP.** `CpMap` (API) s'appuie sur `CpMaps` (client, un par membre) et `CpMapStateMachine`,
dans le groupe `legio.cp.maps` enregistré par `ConsensusProvider`. Toutes les maps CP vivent
dans ce groupe : `TreeMap` des maps par nom, chacune `TreeMap` des clés par octets (ordre non signé)
vers valeur et version, la version étant l'index du journal qui a écrit la clé (0 : absente). Tout
est ordonné, le snapshot est donc le même partout. Le protocole (`CpMapProtocol`) n'a qu'une
commande, `TRANSACTION` : identifiant, renvoi ou non, versions lues, valeurs attendues (pour `compareAndSet`),
écritures (valeur ou suppression), et si la réponse rend des valeurs. `apply` vérifie
toutes les versions et valeurs puis applique toutes les écritures, ou aucune (`CONFLICT`). Une réponse
avec valeurs porte celles que les écritures ont remplacées, ou, en conflit, celles des clés attendues :
`putIfAbsent` est une telle commande (clé attendue absente, une écriture) et y trouve la valeur présente.
`set` et `delete` ne demandent aucune valeur : leur réponse est l'octet de statut. Chaque
écriture de l'API, un simple `put` compris, est une telle commande : la réponse est gardée sous
l'identifiant 5 minutes de temps du journal (purge dans `apply`, par le temps de l'entrée, donc
déterministe), et une commande soumise de nouveau après une réponse perdue reçoit la même réponse
sans être appliquée deux fois. Les réponses gardées sont bornées (`MAX_DONE` = 10 000 et
`MAX_DONE_BYTES` = 4 Mio, la réponse d'un `put` portant la valeur remplacée) : au-delà, les plus
anciennes sont oubliées et la machine retient le temps de la plus récente ainsi oubliée. Un renvoi
dont la réponse est inconnue alors qu'une réponse de la période a été oubliée n'applique rien et
répond `UNKNOWN` : le client lève `UnknownOutcomeException`. Pour que la machine reconnaisse tout renvoi,
celui de `CpMaps` comme celui de la couche Raft portent la marque « renvoi » : `ConsensusGroup.submit(commande, renvoi)`
reçoit les deux formes, et `RaftService` passe à la seconde dès qu'une tentative a pu être appliquée (délai dépassé,
connexion perdue après l'envoi, leader déchu après l'ajout au journal). `NOT_LEADER` garantit que rien n'a été ajouté.
`CpMaps` ne renvoie plus rien quand la réponse a pu dépasser sa durée de garde. Les requêtes (`READ` de plusieurs clés d'un coup, `VALIDATE`,
`SIZE`, `KEYS`) passent par `query`. Les transactions sont optimistes, côté client : lectures
mémorisées avec leur version, écritures en tampon, une commande à la fin ; en conflit la fonction
recommence (pause aléatoire de 1 à 50 ms, 20 essais par défaut, puis `CpConflictException`). Une
transaction sans écriture se valide par `VALIDATE`, sans entrée de journal. La validation porte sur
les versions lues au moment de l'application : chaque transaction est sérialisée à l'index de sa
commande. Simulation : `SimulatedCpMapTest` (virements concurrents pendant un crash du leader, une
coupure avec le leader du côté minoritaire, des pertes de messages : total exact et compteur égal
aux virements acquittés ; un seul créateur par clé pendant la mort du leader ; réponse oubliée avant le
renvoi : issue inconnue, jamais sa propre valeur). `CpMapStateMachineTest` relit un journal et un
instantané écrits par la 0.9.0.

## Passage depuis la 0.1

Le build est vert à chaque étape. Les tests de cluster de la 0.1
(crash, arrivée, départs, démarrage simultané, coupure réseau, multicast) restent des critères
d'acceptation à chaque étape.

1. ✅ **Paquets et interfaces** : découpage en paquets de la section 2, interfaces `spi`, assemblage
   dans `internal.node`, événements à la place des appels croisés, une classe par `MapOperation`.
   Aucun changement de comportement.
2. ✅ **Simulation** : `Transport` et `Clock` simulés, testkit à graine, test d'architecture. Les
   crochets de test sortent du transport TCP.
3. ✅ **HLC** à la place de l'horloge murale.
4. ✅ **SWIM** à la place du maître. Disparition de `MembersUpdate`, `MasterQuery`, `MergeTo` et de la
   fusion de clusters.
5. ✅ **Primaires à époque** et états de partition (`SYNCING`, `ACTIVE`, `LEAVING`), identité stable.
6. ✅ **Cohérence réglable**, hinted handoff, read repair.
7. ✅ **Anti-entropie** par arbres de Merkle.
    - [x] Comparaison des empreintes par plage et réparation des seules plages divergentes (démo `merkle`).
