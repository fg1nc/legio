# Feuille de route Legio

**Roadmap fonctionnelle** · [Versions stables proposées](docs/VERSIONS-STABLES.md) · [Calcul massif et API Java cible](docs/CALCUL-MASSIF.md)

[Qualification, banc d’essai et simulations](docs/QUALIFICATION.md)

[1.2 · Observatory](#12--legio-observatory) · [1.2 · Calcul et API Java](#12--calcul-et-api-java) · [Catalogue des fonctionnalités](docs/CATALOGUE.md) · [Legio 1.1](#legio-11) · [Après la 1.2](#après-la-12)

Objectif : un cluster de JVM pair-à-pair qui stocke des données de façon redondante et distribue
des calculs, aussi simple à lancer que Hazelcast, sans Hadoop. Il tourne en embarqué dans une
application, dans Docker ou dans Kubernetes.

Principes :

- **Vraiment distribué** : aucun nœud spécial, ni maître ni driver. Voir [ARCHITECTURE.md](ARCHITECTURE.md).
- **Simplicité d'abord** : `LegioNode.start()` sans configuration doit suffire sur un réseau local.
- **Pas d'enfer du classpath** : le jar `legio` n'a aucune dépendance. Les nœuds stockent des octets
  et n'ont pas besoin des classes des applications.
- **Compatibilité Java** : les maps sont des `java.util.Map`, les valeurs des objets Java ordinaires.
- **Disponible avant tout** (AP) : fonctionne avec 2 nœuds, cohérence réglable par opération. Le mode strict (Raft) est une option.
- **Chaque fonction clé a sa démo dans `legio-examples`** : un programme court et exécutable, livré
  dans la même pull request que la fonction, et exécuté par un test.

## Intégration continue

- [x] Build sur Java 25 et simulation longue.

## Vocabulaire

| Concept | Nom Legio |
|---|---|
| Cluster | Legio |
| Nœud | Miles |
| Partition | Cohors |
| Leader Raft (mode CP) | Centurio |
| Tâche distribuée | Mandatum |
| Client léger | Nuntius |
| Gossip / appartenance | Vexillum |

## Modules Java

- [x] Descripteurs JPMS et vérification des exports du cœur.

## Jalon 1 : KV store embarqué sur 2 machines ✅ (0.1, décembre 2026)

- [x] Transport TCP requête/réponse, protocole binaire, threads virtuels
- [x] Découverte multicast (IPv4) et seeds (DNS multi-adresses)
- [x] Appartenance dirigée par le plus ancien membre, battements de cœur, reprise par le suivant
- [x] 271 partitions, rendezvous hashing, copies de secours synchrones
- [x] Migration des partitions à l'arrivée et au départ d'un nœud, transmission à l'arrêt propre
- [x] Fusion après coupure réseau, dernière écriture gagnante, marqueurs de suppression
- [x] `LegioMap` = `ConcurrentMap`, valeurs `Serializable`
- [x] Image Docker (Jib), Docker Compose 3 nœuds, API HTTP de santé et de lecture/écriture
- [x] Membre « lite » : une application membre du cluster qui ne stocke aucune partition
- [x] Logs colorés dans le terminal pour `legio-server` et `legio-console` (`LEGIO_LOG_COLOR`), par Logback
- [x] Vraie console `legio-console` : commandes picocli, édition de ligne JLine (historique, Ctrl-R, Tab), résultats en texte brut, logs du nœud dans `legio-console.log` (`logs on|off`), `info`

## Jalon 1.5 : architecture sans maître

Tous les nœuds égaux, aucun maître ni driver. Détail dans [ARCHITECTURE.md](ARCHITECTURE.md) ;
chaque étape est une pull request à construction verte, l'API publique ne change pas.

1. ✅ Paquets et interfaces (`spi`), assemblage dans `internal.node`, événements entre services,
   une classe par opération de map. Aucun changement de comportement.
2. ✅ Simulation déterministe (transport, horloge, hasard rejouables), test d'architecture (ArchUnit).
3. ✅ Horloge logique hybride (HLC) à la place de l'horloge murale.
4. ✅ Appartenance par gossip SWIM à la place du maître ; fin de la fusion de clusters.
5. ✅ Primaire par partition avec époque, états `SYNCING` / `ACTIVE` / `LEAVING`, identité stable des nœuds.
6. ✅ Cohérence réglable (`ONE`, `QUORUM`, `ALL`), hinted handoff, read repair.
7. Anti-entropie par arbres de Merkle.
   - [x] Comparaison des racines et réparation des seules plages divergentes (démo `merkle`).

## Jalon 2 : stockage robuste

- [x] `ConflictResolver` personnalisés pour les conflits entre copies : par map, `latestWins` (défaut),
  `highest`, `merging` ; appliqués à chaque réconciliation de copies (démo `conflicts`)
- [x] Sérialiseurs enregistrables (format compact avec évolution de schéma, sans sérialisation Java)
- [x] TTL par entrée, durée d'inactivité maximale, éviction, statistiques par map
- [x] Placement des copies selon la topologie (zone, baie, hôte) : copies sur des hôtes puis des
  zones différents, état du placement dans `clusterInfo()`, la console et les métriques (démo `topology`)
- [x] **Entry processor** public : un traitement exécuté sur le primaire de la clé, modification
  atomique en un seul aller-retour (`map.executeOnKey(k, processor)`), variantes `executeOnKeys` et
  `executeOnEntries` (démo `entry-processor`) ; avec prédicat plus tard, avec les requêtes
- [x] **Écouteurs d'entrées** : ajout, modification, suppression, expiration, éviction ; locaux
  ou pour toute la map, dans l'ordre par clé, pertes signalées (démo `listeners`) ; filtrés par
  prédicat plus tard, avec les requêtes
- [x] **MapStore / MapLoader** : Legio devant une base de données, en read-through, write-through
  ou write-behind (écritures regroupées et différées, file répliquée avec les données, au moins une
  fois et dans l'ordre par clé), `loadAll()` (démo `mapstore`)
- [x] **Clés d'affinité** : des clés liées dans la même partition, pour le calcul local et les
  opérations sur plusieurs clés (`AffinityKey`, `partitionOf`, `ownerOf`, démo `affinity`)
- [x] **Requêtes** : `values(predicate)` exécuté en parallèle sur chaque nœud, index locaux,
  agrégations et projections, sans transférer les entrées (démo `queries`) ; plus tard : tri et
  pagination, requêtes continues, prédicats des écouteurs et des traitements
- [x] **Protection split brain** : taille de cluster minimale pour accepter les écritures d'une map
  (`minClusterSize`, écritures, lectures ou les deux ; démo `split-brain`)
- [x] **Near cache** : cache local optionnel, activé map par map, des entrées déjà lues, pour les
  membres lite et les applications qui lisent beaucoup plus qu'elles n'écrivent (démo `near-cache`).
  - Lecture servie depuis la mémoire locale ; sinon, appel au primaire puis mise en cache, avec
    réservation de la clé contre la course lecture/invalidation.
  - Invalidations par le flux d'événements des écouteurs, regroupé par lots ; une écriture locale
    invalide aussi la copie locale.
  - Cohérence finale : toute la partition est retirée à chaque trou, nouveau primaire, fusion de
    copies ou `clear` ; réponse d'un primaire d'époque dépassée jamais gardée ; durée de vie
    maximale par entrée en filet. Les lectures `QUORUM` et `ALL` ignorent le cache ; une map qui
    protège ses lectures ne sert rien du cache sans quorum.
  - Taille maximale avec éviction (LRU ou LFU), statistiques (`nearCacheStats()`).
  - Valeurs gardées sérialisées (scellées pour une map chiffrée) ; objets gardés tels quels en
    option plus tard.

## Jalon 2b : structures distribuées

Chaque structure implémente l'interface `java.util` correspondante, comme `LegioMap`.

- [x] **ReplicatedMap** : copie complète sur chaque nœud, lecture locale sans réseau, pour les petits
  référentiels lus partout
- [x] **Queue / BlockingQueue** répliquée : files de travail entre applications
- [x] **Topic fiable** sur un ring buffer répliqué : publication/abonnement, un abonné qui revient
  reprend où il en était
- [x] **Compteurs et ensembles CRDT** : fusion sans perte après une coupure, sans coordination
- [x] **Générateur d'identifiants uniques** (type Flake ID) : identifiants triables, sans coordination

## Jalon 3 : filestore virtuel distribué

- [x] `LegioFiles files = legio.files("docs")` : arborescence de fichiers partagée par le cluster
- [x] Métadonnées (chemins, tailles, dates) dans une map ; contenu découpé en blocs de 4 Mo répliqués
  comme les entrées des maps
- [x] Lecture et écriture en flux (`InputStream` / `OutputStream`), sans charger le fichier en mémoire
- [x] `java.nio.file.FileSystemProvider` : `Files.copy(local, Path.of(URI.create("legio:/docs/a.pdf")))`
- [x] Écriture atomique (le fichier n'apparaît qu'une fois tous les blocs écrits), suppression,
  renommage, listage
- [x] Déplacement atomique d'un répertoire non vide (`move`, `Files.move` avec `ATOMIC_MOVE`), sans
  copier de bloc ni réécrire les entrées en dessous
- [x] Listage d'un répertoire par son index, sans parcourir toute la map des métadonnées
- [x] Blocs sur disque (`LEGIO_FILES_STORE=disk`) : fichier temporaire, `fsync` et renommage, CRC,
  bloc abîmé relu sur une autre copie et réparé, relecture de fond, limite de taille, blocs
  retrouvés au redémarrage du nœud
- [x] Déduplication des blocs dans une arborescence (SHA-256 du bloc, détenteurs comptés, générations
  pour supprimer sans course) ; désactivée par défaut dans une arborescence chiffrée
- [x] Statistiques des blocs : blocs et octets gardés par chaque membre (`clusterInfo()`, `/metrics`,
  console web), blocs partagés, ratio de déduplication et générations à effacer par arborescence
  (`LegioFiles.stats()`, `/api/files/<arbre>/stats`)

## Jalon 4 : calcul distribué

- [x] `ClusterExecutor` : `submit`, `submitToMember`, `submitToKeyOwner` (exécution là où est la
  clé), `broadcast` ; annulation et délais propagés à la tâche ; les membres « lite » soumettent
  sans exécuter
- [x] Map/reduce sur les partitions d'une map (`aggregate`), résultats en `CompletableFuture`,
  chaque partition comptée une fois même quand un nœud tombe pendant le calcul
- [x] Reprise d'une tâche sur un autre nœud quand le sien tombe (au moins une fois)
- [x] Démonstration dans `legio-console` : commandes générées, map/reduce, tâche sur le primaire d'une
  clé, diffusion à tous les nœuds ; `LegioMap.localKeySet()` (clés dont le membre est primaire)
- [x] Jobs nommés et reprise par étape (`submitPlan`) sur le nouveau primaire
- [x] File de tâches répliquée en mémoire (`jobs().submit`)
- [x] Cron UTC, réservation unique par échéance dans un cluster connecté
- [x] Services singleton sur le primaire du nom, bascule sans élection
- [x] Déploiement de classes Java et chargeur par application et par membre
- [x] Retrait (`undeploy`), liste (`list`) et nettoyage des anciennes versions (`retain`) des
  applications, chargeurs libérés sur chaque membre par les événements de map ; commandes `apps` et
  `undeploy` de la console et de `legio`, routes opérateur `/applications` de `legio-server`
- [x] Map/reduce dans les classes d'une application (`applications().mapper`) ; la console expédie
  ses tâches de calcul, un `legio-server` les exécute sans les classes de la console
- [x] `legio-python` avec GraalPy et workers CPython + Arrow
- [x] Client léger Nuntius pour les maps typées, les lots, la pagination, les répliques et la topologie via HTTP

Voir les [démos](legio-examples/README.md) et les [garanties de reprise](README.md#jobs-répliqués-et-services).

## Jalon 5 : Kubernetes

- ✅ Chart Helm ([`charts/legio`](charts/legio)) : StatefulSet, headless Service, PodDisruptionBudget,
  anti-affinité, sondes
- ✅ Chart Helm : blocs des fichiers sur disque (`files.store=disk`), un PersistentVolumeClaim par pod
- ✅ **État de la topologie** : `legio.info()` / `legio.clusterInfo()` (membres, rôles, partitions,
  redondance, transferts, maps), `GET /info` en JSON ou en texte
- ✅ Mise à jour progressive : attendre que toutes les partitions aient leurs copies avant le pod suivant
- ✅ **État du cluster** : `ACTIVE`, `FROZEN` (aucune migration, pour la maintenance), `PASSIVE`
  (lecture seule, avant un arrêt complet)
- ✅ **Baseline** : un nœud qui redémarre dans un délai donné retrouve ses partitions, sans
  rééquilibrage (repose sur l'identité stable du jalon 1.5)

## Jalon 6 : API Dataset (type Spark)

- ✅ `Dataset<T>` paresseux, DAG découpé en stages aux frontières de shuffle
- ✅ Localité : chaque tâche tourne sur le nœud qui porte sa partition
- ✅ Co-partitionnement : jointure sans shuffle de deux maps partitionnées par la même clé
- ✅ Shuffle trié avec débordement sur disque, tolérance aux pannes par lignage
- ✅ Variables broadcast et accumulateurs
- ✅ `cache()` / `persist()` d'un résultat intermédiaire dans le stockage Legio
- ✅ Sources et destinations en modules optionnels (Parquet, CSV, JDBC), filtres poussés à la source
- ✅ Suivi des jobs, stages et tâches dans la console web
- ✅ Exécution adaptative (étages corrigés selon les tailles réelles : petites partitions regroupées,
  partition déséquilibrée coupée par clé), exécution spéculative des tâches lentes

## Jalon 6b : streaming

- [x] Flux continus sur le même modèle de DAG : fenêtres, temps d'événement, filigranes
- [x] Traitement exactement une fois par snapshots distribués
- [x] Sources et destinations : Topic Legio, Kafka, fichiers (`TopicStreamSource`/`TopicStreamSink`,
  `FileStreamSource`/`FileStreamSink` en deux phases, module optionnel `legio-stream-kafka`)

## Jalon 7 : production

- [x] Chiffrement de bout en bout côté client des maps et des arborescences de fichiers
  (AES-256-GCM, clés de map en HMAC, rotation par identifiant de clé, `KeyProvider` : environnement,
  keystore PKCS12, code) ; calcul sur les nœuds refusé pour une map chiffrée
- [x] mTLS entre nœuds (TLS 1.3, certificat client exigé), secret de cluster (défi-réponse HMAC),
  API HTTP de `legio-server` en HTTPS avec jeton
- [x] Authentification des clients HTTP, droits par map
- [x] Métriques (JMX, Prometheus), traces (OpenTelemetry, module optionnel)
- [x] **Persistance native** : WAL et snapshots par partition, redémarrage complet du cluster sans
  perte ; sauvegarde et restauration d'un snapshot cohérent du cluster (API, HTTP, `legio`,
  console), métriques du journal, volume Helm. Reste : les arborescences de fichiers (blocs déjà
  sur disque avec `LEGIO_FILES_STORE=disk`, mais leurs métadonnées sont en mémoire)
- [x] **Console web** servie par chaque nœud `legio-server` sur son port HTTP : membres et états SWIM,
  grille des partitions, maps (statistiques, parcours et lecture des entrées, maps chiffrées),
  fichiers ; API JSON en lecture seule (`/api/maps`, `/api/files`) ; liens entre les consoles des
  membres (attributs de membre propagés par SWIM, `LEGIO_HTTP_ADVERTISE`). Reste : tâches et jobs en cours
  (le `ClusterExecutor` ne les expose pas encore), stages Dataset
- [x] **Protocole client ouvert** et documenté : clients légers Python, Go, JavaScript sans JVM
- [x] **Stockage hors tas (FFM)** : module `legio-offheap`, maps choisies par map
  (`MapConfig.storage(OFF_HEAP)`, `LEGIO_OFFHEAP_MAPS`), mémoire native bornée par membre
  (`LEGIO_OFFHEAP_MAX_BYTES`) avec éviction ou refus, métriques, console et démo
- [x] Mode CP optionnel : Raft (≥ 3 nœuds) pour verrous à jeton (FencedLock), compteurs atomiques,
  sémaphores, transactions multi-clés

## Jalon 8 : console legio

- [x] Socle commun à `legio` et `legio-console`, commandes ponctuelles et shell interactif,
  sélection de map avec `use`, historique et complétion en JVM et en natif.
- [x] Maps partitionnées et répliquées, statistiques, pagination, durée de vie,
  cohérence par commande et écritures conditionnelles.
- [x] Compteurs, ensembles, files avec attente, publication sur un topic et identifiants.
- [x] Page web locale de `legio-console` (`--ui`) : vue du cluster en direct, maps, structures,
  fichiers, calcul et terminal, sur les commandes partagées, protégée par un jeton par lancement.
- [x] Plein écran dans le terminal (`legio-console tui`) : membres, partitions, maps, structures,
  applications et journal du nœud rafraîchis en continu, ligne de commande partagée avec le shell.
- [x] Événements en direct avec `watch` et `subscribe`, reprise HTTP et signalement des pertes.
- [x] Requêtes et index en HTTP et en embarqué.
- [x] Arborescences et transferts en HTTP et en embarqué.
- [x] Administration du cluster en HTTP et en embarqué.
- [x] Jobs et applications en HTTP et en embarqué.
- [x] État, sauvegarde et restauration en HTTP et en embarqué.
- [x] Jobs Dataset et suivi des étapes en HTTP et en embarqué.

## Distribution

- [x] Préparation et vérification locale des artefacts de livraison.
- [x] Commande `legio` (`legio-cli`, sur Nuntius) en binaire natif GraalVM, pour macOS arm64, Linux x64 et arm64, Windows x64.
- [x] `legio-server` et `legio-console` en paquets `jpackage`, avec Java inclus, pour les mêmes systèmes.

## Legio 1.1

**Objectif.** Permettre à un développeur Java de distribuer un traitement de collection
avec peu de changements, puis de comprendre où il s’exécute et pourquoi il ralentit.
Le [guide des opérations Dataset](docs/CALCUL-AUTONOME.md#api-dataset-en-v11) détaille ces opérations.
Les [six compléments](#six-compléments-à-la-110) de migration, de robustesse et d’exploitation
sont décrits ci-dessous.

La [galerie locale des démos](legio-examples/README.md#galerie-web-locale) permet de
parcourir le code Java et de suivre les exécutions depuis le navigateur avec `./gradlew demoWeb`.

### P1 · API Dataset et exploitation du cluster

- [x] **Agrégations.** Ajouter `countBy`, `countByKey`, `sum`, `avg`, `min`, `max`,
  des statistiques en un passage et `aggregateByKey`. Garder les résultats par clé
  distribués jusqu’à l’action finale.
- [x] **Classement.** Ajouter `takeOrdered` et `takeOrderedAsync` pour ramener les
  meilleurs résultats avec une limite globale. Montrer dans `explainTakeOrdered()` le regroupement
  par clé, la sélection locale et la fusion finale.
- [x] **Jointures et ensembles.** Compléter la jointure interne par `leftJoin` et
  `fullJoin`. Ajouter `union` et `intersection` avec des règles explicites pour les
  doublons. Réutiliser le partitionnement des entrées quand il convient.
- [x] **Jobs Dataset.** Soumettre une action, suivre son état, demander son annulation
  et retrouver son résultat par identifiant depuis une autre JVM. Indiquer combien
  de temps le résultat reste accessible et où lire une sortie volumineuse.
- [x] **Diagnostic réseau.** Distinguer les membres découverts des membres joignables.
  Afficher le sens de la connexion en échec, la dernière tentative et les copies de
  partitions en attente. Les [deux consoles web](README.md#console-web) montrent les pairs
  et le placement des copies depuis le nœud local. Elles mesurent sur demande la durée de
  chaque ping direct.

### P2 · Outils et intégration requis pour la 1.1.0

- [x] **Console de calcul.**
  Afficher le graphe des étapes, leur durée, les volumes
  échangés entre membres et les partitions les plus lentes. Relier chaque étape au plan.
- [x] **Mémoire du client.**
  Proposer une collecte avec plafonds en lignes et en octets,
  ainsi qu’un parcours progressif permettant de libérer les ressources à l’arrêt de la lecture.
- [x] **Performances.**
  Isoler le recul du débit des verrous à faible concurrence et comparer débit et latence
  avant et après correction.
- [x] **Spring Boot.**
  Fournir un starter optionnel avec configuration par propriétés,
  injection d’une instance Legio et arrêt propre avec le contexte. Garder le cœur sans
  dépendance à Spring.

### Cache standard

- [x] **JCache.** Fournir `javax.cache`
  (JSR-107) dans le module optionnel `legio-jcache` : caches partagés par le cluster, expiration,
  chargeur et écrivain, écouteurs, `EntryProcessor` atomique sur le primaire, statistiques JMX.
  Passer le TCK officiel dans `check`. Démo `jcache`.

### Intégration Spring

- [x] **Cache Spring.**
  Adosser l’abstraction de cache de Spring (`@Cacheable`, `@CacheEvict`…) à des maps Legio
  partagées par toutes les instances, avec durée de vie, taille maximale, cache proche et un
  seul calcul `sync` pour le cluster. JCache (JSR-107) est fourni à part par `legio-jcache`.

### Six compléments à la 1.1.0

| Priorité | Sujet | Vérification |
|---|---|---|
| P1 | Migration et retour arrière | Exporter des maps persistantes avec la 1.0.0, les restaurer en 1.1 et vérifier les données après redémarrage. Revenir à la 1.0.0 sur des copies des volumes intacts. |
| P1 | Fusion du shuffle | Trier plus de fragments que la limite de fichiers ouverts. Garder l’ordre des égalités et nettoyer les fichiers temporaires, y compris après un échec. |
| P2 | Exploration des Dataset | Lire les premières lignes, vérifier une condition ou obtenir un échantillon borné sans collecter tout le résultat sur le client. |
| P2 | Métriques TCP | Observer la file d’écriture, la latence, les blocages et les reconnexions sur chaque membre, sans publier d’adresses de pairs. |
| P2 | Diagnostic du cluster | Exécuter `legio doctor` sur un cluster sain puis dégradé. Distinguer une panne d’une mesure indisponible. |
| P2 | Compatibilité binaire Java | Comparer les signatures publiques à la 1.0.0 en CI et vérifier qu’une suppression de méthode est détectée. |

## 1.2 · Legio Observatory

La console web doit permettre de comprendre un ralentissement après le retour à
`SAFE`. Cet état décrit la redondance des données. Il ne garantit ni la latence
des opérations ni la fin de la réconciliation des versions.

### Périmètre de la 1.2

Le suivi des calculs existants est distinct du [calcul détaché](#12--calcul-et-api-java).

| Priorité | Résultat attendu |
|---|---|
| P1 | Administrer les serveurs locaux et les Trusted Nodes sans liste manuelle d’URL |
| P1 | Redémarrer les serveurs un par un depuis la console |
| P1 | Prévisualiser un drain sans modifier le placement |
| P1 | Afficher les ressources JVM de chaque membre |
| P1 | Conserver un historique des incidents après fermeture du navigateur |
| P1 | Comparer débit, erreurs et latences p50, p95 et p99 |
| P1 | Tracer les actions d’administration et leur résultat |
| P2 | Configurer des alertes d’exploitation |
| P2 | Repérer les déséquilibres et les partitions très sollicitées |
| P2 | Enrichir l’explorateur de maps |
| P2 | Intégrer `legio doctor` dans Observatory |
| P2 | Consulter les Trusted Nodes et les échéances des certificats |
| P2 | Exporter un diagnostic anonymisé en ZIP |
| P2 | Retrouver les calculs terminés et leurs résultats |

Pour intervenir sur plusieurs serveurs, prévisualiser chaque retrait sans modifier le cluster.
Confirmer la séquence, évacuer un seul serveur, revérifier les copies et attendre la nouvelle
génération, sa réintégration et le retour de la redondance complète avant le suivant.
Suspendre au moindre doute. Garder les membres lite et les votants Raft hors de la séquence.
La mise à jour des binaires reste une [idée à évaluer](docs/CATALOGUE.md#idées-à-instruire).

### P1 · Diagnostic d’un incident

- [ ] Regrouper sur l’accueil les membres joignables, les copies à risque et les
  transferts. Afficher la source et l’âge des données. Distinguer une mesure
  indisponible d’une valeur nulle.
- [ ] Aligner débit, erreurs et latences p50, p95 et p99 sur la chronologie des
  arrivées, départs, changements de primaire et transferts. Indiquer l’opération,
  le périmètre et la fenêtre de mesure. Distinguer les pings des lectures de map.
- [ ] Depuis un événement, ouvrir le détail du membre et des partitions concernés.
  Montrer CPU, mémoire JVM et hors tas, GC, stockage et état des copies. Relier
  les anomalies aux contrôles de `legio doctor` et aux actions recommandées.
- [ ] Préserver le fonctionnement embarqué, sans serveur d’administration requis.
  Borner la mémoire et le coût de collecte par membre. Signaler les trous
  d’historique. Prévoir Prometheus en option pour les périodes plus longues.

### P1 · Mettre un nœud en maintenance avant son arrêt

[Guide opérateur](docs/guides/maintenance.md)

- [x] **Préparer.** La demande authentifiée pour le bon UUID et la bonne génération
  ferme immédiatement les écritures locales. Les pairs vérifient ensuite le placement,
  les quorums, les zones et la capacité estimée en blocs et mémoire native. Le contrôle
  ne réserve pas de mémoire Java. En cas de refus, le serveur rouvre les écritures.
- [x] **Évacuer.** Exclure le membre du placement et des nouvelles tâches, conserver les
  sources jusqu’aux confirmations et attendre la fin des tâches et coordinations.
  Un votant Raft reste exclu de cette procédure.
- [x] **Observer.** Suivre les copies, les blocs, la date et les blocages dans Observatory
  ou depuis un autre serveur. La page du serveur reste en lecture seule.
- [x] **Autoriser l’arrêt.** Exiger `READY` et de nouvelles confirmations des pairs pour
  `stop` ou `restart`. Un `SIGTERM` externe conserve le départ habituel, sans cette garantie.
- [x] **Annuler ou réintégrer.** Journaliser le retrait et conserver le marqueur de
  maintenance au redémarrage jusqu’à la commande explicite `resume`.

### P2 · Explorer le cluster et les calculs

- [ ] Distinguer les liaisons testées du placement des copies. Filtrer la grille
  par membre, transfert ou risque, rechercher une partition et naviguer au clavier.
- [ ] Séparer les maps applicatives des maps internes, comparer activité et volume
  sans charger les valeurs, puis explorer les entrées autorisées.
- [x] Retrouver les [tentatives et résultats Dataset](docs/guides/historique-calculs.md)
  par identifiant après fermeture du navigateur, selon les droits et la rétention.
- [ ] Examiner les groupes CP, leurs leaders et les élections. Afficher les membres
  approuvés et les échéances des certificats sans exposer de secrets.

Les deux consoles partagent les vues de diagnostic. Maintenir le serveur en
lecture seule et réserver les commandes de `legio-console --ui` aux capacités
autorisées. Prévoir des thèmes clair et sombre et des états lisibles sans couleur.

Les [pistes après la 1.2](docs/CATALOGUE.md#idées-à-instruire) incluent la relecture complète d’un incident.

## Après la v1 · Calcul distribué

### 1.2 · Calcul et API Java

**Objectif.** Soumettre une VaR le soir, fermer la JVM cliente dès confirmation
et relire le rapport le matin depuis un autre membre Java autorisé. Le cluster
termine lui-même la réduction. Le client HTTP reste extérieur au cluster.

Les numéros correspondent aux fonctionnalités retenues pour la 1.2.0.

| Nº | Fonctionnalité | Résultat attendu | Dépendances |
|---|---|---|---|
| 1 | Calcul autonome | Enregistrer le calcul avant le reçu. Retrouver le même calcul si le reçu se perd. ✅ [`submitDetached`](README.md#calcul-détaché) | Aucune. Porte le contrat Java commun. |
| 2 | Agrégation | Exécuter le réducteur dans le cluster avec une contribution par partition. | Livré avec les points 1 et 5. |
| 5 | Publication | Relire le résultat par identifiant, contrôler les droits et configurer une rétention couvrant la nuit. | Livré avec les points 1 et 2. |
| 6 | Démo VaR | Fermer le client avant la réduction et vérifier VaR et Expected Shortfall au centime depuis une nouvelle JVM. | Vérifie les points 1, 2 et 5. |
| 7 | Streams distribués · I15 | Filtrer, transformer et agréger avec [`Dataset.stream()`](README.md#streams-distribués-sur-dataset). | Indépendant du calcul détaché. Démo `distributed-stream`. |
| 8 | Adaptateur `ExecutorService` · I16 | Distribuer les tâches Java transportables, gérer les erreurs, l’annulation et la fermeture de l’adaptateur. | Démarrage immédiat sur `ClusterExecutor`. |

#### Clients du calcul détaché

Le [contrat F15](legio-api/README.md#calcul-détaché) permet de soumettre un calcul
depuis Java 21, [Python](clients/python/README.md#nuntius) ou la [CLI](legio-cli/README.md#jobs-et-applications).
Après la fermeture du premier client, un autre processus autorisé peut suivre le calcul
et lire son résultat sur un autre serveur. La [démo VaR](legio-examples/README.md#var-détachée)
vérifie la réduction et la publication entre deux JVM.

Nuntius et le membre partagent [les opérations typées](legio-api/README.md#services).
La CLI et la console utilisent ces mêmes vues pour les maps, le calcul et l’administration.
Le [test de parité](clients/parity/check.py) compare les requêtes et les résultats des clients Java et Python.

**Limites de la 1.2.** L’application fournit des entrées stables. Le versionnement
automatique des entrées (3) est reporté sans version cible. Après la perte du coordinateur (4),
un survivant [recalcule l’étape en cours](docs/CALCUL-AUTONOME.md#ce-qui-survit-déjà-à-une-panne).
Depuis la 1.6, les [lots durables](legio-batch/README.md#reprendre-restaurer-et-nettoyer) reprennent après un arrêt
complet du cluster. Pour les autres calculs, cette [reprise](docs/CATALOGUE.md) (F16) reste à planifier.

### Après la 1.2

- **1.3 · Calculs détachés.** Tenir face aux pannes du coordinateur (point 4).
  - [x] Reprise après un redémarrage rapide du coordinateur.
  - [x] Pendant une coupure réseau, [un seul côté poursuit le job](docs/guides/calcul.md#pendant-une-coupure-réseau).
- **1.3 · SQL.** [Apache Calcite](docs/CALCUL-AUTONOME.md#apache-calcite-et-le-moteur-dataset) analyse et optimise,
  Dataset exécute.
  - [x] [`legio-sql`](legio-sql/README.md) : `SELECT … FROM` une table `WHERE …`, sur Parquet, JDBC et maps de `Row`.
  - [x] `GROUP BY`, `HAVING`, `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, et division des entiers et des décimaux.
  - [x] Jointures `INNER`, `LEFT`, `RIGHT` et `FULL` par égalité.
  - [x] Copie d’une petite table Parquet sur chaque membre, au lieu de redistribuer les deux.
  - [ ] Même choix pour une map ou une table JDBC, dont la taille n’est pas connue à l’avance.
  - [x] [Démo](legio-examples/README.md#synthèse-sql-dun-fichier-parquet) : un fichier Parquet réparti sur trois nœuds, puis résumé.
  - [x] [Plan lisible d’une requête](legio-sql/README.md#plan-dune-requête) : `SqlDataset.plan()`, sans lancer de job.
  - [x] Lecture des seules colonnes utiles des fichiers Parquet et des tables JDBC, et plus de conditions appliquées par la source.
  - [x] Dates et décimaux Parquet, lus et écrits comme `LocalDate` et `BigDecimal`.
  - [x] Étude de l’accès à SQL Studio depuis `legio-server` : [il reste dans la console](docs/SQL-DEPUIS-LE-SERVEUR.md).
- **1.3 · Exploitation.**
  - [x] [Certificats TLS renouvelés sans redémarrage](README.md#renouveler-les-certificats) (F12) : membres et API HTTPS, changement d’autorité, échéance dans les métriques.
- **À l’étude, sans version cible · Lots de tâches.** Reprendre l’esprit de JPPF pour les calculs
  indépendants, avec [des paquets adaptatifs et une erreur par tâche](docs/LOTS-DE-TACHES.md).

## Plus tard

Le [catalogue](docs/CATALOGUE.md) regroupe les fonctionnalités retenues sans version cible
et les idées à instruire, avec leurs sources, leur difficulté et la prochaine vérification.
Lors de la préparation d’une version, transférer ici les choix retenus.

## Hors périmètre

Moteur SQL complet, optimiseur et génération de code à la Spark (Catalyst, Tungsten), machine
learning, calcul de graphes, stockage par niveaux, transactions XA, cache Hibernate de second
niveau, sessions web.
