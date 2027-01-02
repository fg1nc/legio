[Guide de Legio](README.fr.md) / Community · [English](COMMUNITY.md)

<!-- Keep in sync with COMMUNITY.md: the same sections, rows and links. -->

# Legio Community

Community est ce dépôt, en entier. Il se compile, fonctionne et récupère ses données sans compte, sans clé, sans
serveur de licence et sans connexion à un service de Legio.

## Ce qui est gratuit, ce qui est payant

> Ce dont une équipe a besoin sur un cluster est dans Community. Ce que demande une organisation (plusieurs équipes,
> plusieurs sites, des auditeurs) relève de Legio Enterprise.

Legio Enterprise est une offre commerciale : des [extensions](../legio-server/README.fr.md#extensions) facultatives, tenues hors
de ce dépôt. Community montre l’état du moment et s’ouvre aux outils standard, comme Prometheus et Grafana. Enterprise
conserve et centralise dans la durée.

La règle a une exception. Quelques modules facultatifs peuvent être dans Enterprise même s’ils servent à une seule équipe.
Ils s’ajoutent à Community sans rien lui retirer.

Quatre garanties accompagnent cette règle.

- **Rien ne revient en arrière.** Une fonction livrée dans Community y reste.
- **Pas de plafond commercial.** Aucune limite de nœuds, de processeurs, de mémoire, d’utilisateurs ou de durée.
- **Une sécurité complète.** Un correctif de sécurité ou une protection de base n’est jamais réservé à Enterprise.
- **Vos données sortent.** Lecture page par page, téléchargement des fichiers et sauvegarde complète.

## Fonctions livrées

La [bêta publique 0.11.0](CHANGELOG.fr.md#0110) inclut les fonctions suivantes.

| Fonction | Community | Modules |
| --- | :---: | --- |
| Cluster sans maître, maps distribuées, réplication, expiration | ✓ | Cœur |
| Cache local et stockage hors tas | ✓ | `legio-nearcache`, `legio-offheap` |
| Consensus Raft, verrous et transactions CP | ✓ | `legio-raft`, `legio-cp` |
| Maps persistantes, sauvegarde et restauration | ✓ | `legio-persistence`, `legio-backup` |
| Requêtes, SQL, Dataset et streaming | ✓ | `legio-query`, `legio-sql`, `legio-dataset`, `legio-stream` |
| Tâches et lots adaptatifs | ✓ | `legio-compute`, `legio-batch` |
| Lots détachés, reprise à chaud, pilotage par HTTP, Nuntius, Python et `legio batch` | ✓ | `legio-batch`, `legio-server` |
| Lots durables, repris après l’arrêt de toutes les machines ou depuis une sauvegarde | ✓ | `legio-batch`, `legio-server` |
| Ligne de commande, HTTP, clients Java et Python | ✓ | `legio-cli`, `legio-server`, `legio-nuntius` |
| Observatory, métriques, logs et OpenTelemetry | ✓ | `legio-reports`, `legio-metrics`, `legio-otel`, `legio-otlp` |
| TLS, chiffrement, droits par jeton et journal d’administration | ✓ | Cœur, `legio-crypto`, `legio-pem`, `legio-trust`, `legio-server` |

## Modules

Tous les modules sont dans Community. `./gradlew check` échoue si un nouveau module manque ici.
`legio-ids`, `legio-jdbc`, `legio-jdbc-server` et `legio-workflow-yaml` arrivent avec la 0.11.0.

| Module | Rôle | Publié |
| --- | --- | :---: |
| [`legio-api`](../legio-api) | API des applications | ✓ |
| [`legio-core`](../legio-core) | Cœur : cluster et maps (`io.fginc.legio:legio`) | ✓ |
| [`legio-operations-api`](../legio-operations-api) | API d’exploitation | ✓ |
| [`legio-server`](../legio-server) | Serveur HTTP | ✓ |
| [`legio-console`](../legio-console) | Console, Observatory et SQL Studio | ✓ |
| [`legio-cli`](../legio-cli) | Commande `legio` | ✓ |
| [`legio-nuntius`](../legio-nuntius) | Client HTTP Java | ✓ |
| [`legio-python`](../legio-python) | Tâches Python | ✓ |
| [`legio-nuntius-spring-boot-starter`](../legio-nuntius-spring-boot-starter) | Client HTTP dans Spring Boot | ✓ |
| [`legio-nuntius-quarkus`](../legio-nuntius-quarkus) | Client HTTP dans Quarkus | ✓ |
| [`legio-spring-boot-starter`](../legio-spring-boot-starter) | Membre dans Spring Boot | ✓ |
| [`legio-collections`](../legio-collections) | Files, topics, journaux circulaires, compteurs, ensembles, multimaps, listes | ✓ |
| [`legio-query`](../legio-query) | Requêtes et index | ✓ |
| [`legio-raft`](../legio-raft) | Consensus | ✓ |
| [`legio-cp`](../legio-cp) | Structures CP | ✓ |
| [`legio-persistence`](../legio-persistence) | Maps et blocs sur disque | ✓ |
| [`legio-backup`](../legio-backup) | Sauvegarde et restauration | ✓ |
| [`legio-files`](../legio-files) | Fichiers `legio:` | ✓ |
| [`legio-offheap`](../legio-offheap) | Stockage hors tas | ✓ |
| [`legio-nearcache`](../legio-nearcache) | Cache local | ✓ |
| [`legio-query-cache`](../legio-query-cache) | Vues locales d'un prédicat | ✓ |
| [`legio-jcache`](../legio-jcache) | JCache (JSR-107) | ✓ |
| [`legio-coordination`](../legio-coordination) | Coordination des calculs | ✓ |
| [`legio-ids`](../legio-ids) | Identifiants numériques par blocs CP | ✓ |
| [`legio-compute`](../legio-compute) | Tâches et jobs | ✓ |
| [`legio-batch`](../legio-batch) | Lots, détachés et durables | ✓ |
| [`legio-workflow`](../legio-workflow) | Étapes Batch, Dataset et d’export enchaînées dans un workflow durable | ✓ |
| [`legio-workflow-yaml`](../legio-workflow-yaml) | Workflows décrits dans un fichier YAML, avec des étapes toutes faites | ✓ |
| [`legio-dataset`](../legio-dataset) | Moteur Dataset | ✓ |
| [`legio-dataset-client`](../legio-dataset-client) | Client Dataset | ✓ |
| [`legio-dataset-files`](../legio-dataset-files) | Dataset sur des fichiers | ✓ |
| [`legio-dataset-csv`](../legio-dataset-csv) | Dataset CSV | ✓ |
| [`legio-dataset-parquet`](../legio-dataset-parquet) | Dataset Parquet | ✓ |
| [`legio-dataset-jdbc`](../legio-dataset-jdbc) | Dataset sur une base de données | ✓ |
| [`legio-sql`](../legio-sql) | SQL | ✓ |
| [`legio-jdbc`](../legio-jdbc) | Pilote JDBC (Java 17) | ✓ |
| [`legio-jdbc-server`](../legio-jdbc-server) | Découverte des maps et tables JDBC avec écritures par clé | ✓ |
| [`legio-stream`](../legio-stream) | Moteur de streaming | ✓ |
| [`legio-stream-client`](../legio-stream-client) | Client de streaming | ✓ |
| [`legio-stream-kafka`](../legio-stream-kafka) | Kafka | ✓ |
| [`legio-crypto`](../legio-crypto) | Chiffrement | ✓ |
| [`legio-pem`](../legio-pem) | Certificats PEM | ✓ |
| [`legio-trust`](../legio-trust) | Membres administrés | ✓ |
| [`legio-metrics`](../legio-metrics) | Métriques | ✓ |
| [`legio-otel`](../legio-otel) | Traces OpenTelemetry | ✓ |
| [`legio-otlp`](../legio-otlp) | Envoi OTLP | ✓ |
| [`legio-reports`](../legio-reports) | Tableaux et pages d’Observatory | ✓ |
| [`legio-render`](../legio-render) | Affichage en texte | ✓ |
| [`legio-examples`](../legio-examples) | Exemples et démonstrations | ✓ |
| [`legio-bench`](../legio-bench) | Mesures | — |
| [`legio-benchmark`](../legio-benchmark) | Comparaison avec Hazelcast et Caffeine | — |
| [`legio-chaos`](../legio-chaos) | Banc de pannes | — |
| [`legio-stress`](../legio-stress) | Essai de charge | — |
| [`legio-testing`](../legio-testing) | Outils des tests | — |
| [`legio-service-test`](../legio-service-test) | Fournisseur de test | — |

## Limites

Ce sont les limites de Community aujourd’hui. La [feuille de route](ROADMAP.fr.md) dit lesquelles doivent disparaître, comme
le refus des écritures pendant une sauvegarde. L’archive d’audit et l’administration de plusieurs clusters relèvent
d’Enterprise. Voir aussi les [limites connues](REFERENCE.fr.md#limites-connues).

- **Sauvegarde.** Le cluster refuse les écritures pendant la copie. Chaque sauvegarde est complète.
- **Audit.** Chaque serveur garde les 256 dernières demandes d’administration en mémoire et les copie dans ses logs.
- **Identité.** Les accès HTTP passent par des jetons. Il n’y a pas encore de connexion par un fournisseur d’identité.
- **Plusieurs clusters.** Chacun s’administre séparément. Aucune réplication ne les relie.
- **Construire** demande Internet la première fois, pour les dépendances publiques. Ensuite, `--offline` suffit.

## Vérifier

| Contrôle | Quand | Ce qu’il prouve |
| --- | --- | --- |
| `./gradlew checkCommunity` | À chaque `check` | Dépendances prises sur Maven Central, le portail Gradle, nodejs.org et npm seulement. Tous les modules sont classés |
| `CommunityProcessTest` | À chaque `check` | Deux serveurs sans extension calculent, relisent, exportent, repartent de leurs disques, puis d’une sauvegarde sur des disques vides |
| `python3 -B scripts/ci/community.py` | À la demande, sur Mac ou Linux | Même essai depuis les seuls fichiers du commit, avec un dossier personnel et des caches vides, sans aucun secret dans l’environnement. Le réseau est coupé après les téléchargements |

Derrière un miroir d’entreprise déclaré dans un script d’initialisation Gradle, `checkCommunity` signale ce miroir.
Construisez alors avec `-x checkCommunity`.
