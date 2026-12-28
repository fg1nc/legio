[Guide de Legio](README.md) / Community

# Legio Community

Community est ce dépôt, en entier. Il se compile, fonctionne et récupère ses données sans compte, sans clé, sans
serveur de licence et sans connexion à un service de Legio.

> Ce dont une équipe a besoin sur un cluster est dans Community. Ce que demande une organisation (plusieurs équipes,
> plusieurs sites, des auditeurs) relève d’Enterprise : des [extensions](../legio-server/README.md#extensions)
> facultatives, tenues hors de ce dépôt.

- **Rien ne revient en arrière.** Une fonction livrée dans Community y reste.
- **Pas de plafond commercial.** Aucune limite de nœuds, de processeurs, de mémoire, d’utilisateurs ou de durée.
- **Une sécurité complète.** Un correctif de sécurité ou une protection de base n’est jamais réservé à Enterprise.
- **Vos données sortent.** Lecture page par page, téléchargement des fichiers et sauvegarde complète.

## Fonctions livrées

| Fonction | Community | Modules |
| --- | :---: | --- |
| Cluster sans maître, maps distribuées, réplication, expiration | ✓ | Cœur |
| Cache local et stockage hors tas | ✓ | `legio-nearcache`, `legio-offheap` |
| Consensus Raft, verrous et transactions CP | ✓ | `legio-raft`, `legio-cp` |
| Maps persistantes, sauvegarde et restauration | ✓ | `legio-persistence`, `legio-backup` |
| Requêtes, SQL, Dataset et streaming | ✓ | `legio-query`, `legio-sql`, `legio-dataset`, `legio-stream` |
| Tâches et lots adaptatifs | ✓ | `legio-compute`, `legio-batch` |
| 1.5 : lots détachés, reprise à chaud, pilotage par HTTP, Nuntius, Python et `legio batch` | ✓ | `legio-batch`, `legio-server` |
| 1.6 : lots durables, repris après l’arrêt de toutes les machines ou depuis une sauvegarde | ✓ | `legio-batch`, `legio-server` |
| Ligne de commande, HTTP, clients Java et Python | ✓ | `legio-cli`, `legio-server`, `legio-nuntius` |
| Observatory, métriques, logs et OpenTelemetry | ✓ | `legio-reports`, `legio-metrics`, `legio-otel`, `legio-otlp` |
| TLS, chiffrement, droits par jeton et journal d’administration | ✓ | Cœur, `legio-crypto`, `legio-pem`, `legio-trust`, `legio-server` |

## Modules

Tous les modules sont dans Community. `./gradlew check` échoue si un nouveau module manque ici.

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
| [`legio-collections`](../legio-collections) | Files, topics, compteurs, ensembles | ✓ |
| [`legio-query`](../legio-query) | Requêtes et index | ✓ |
| [`legio-raft`](../legio-raft) | Consensus | ✓ |
| [`legio-cp`](../legio-cp) | Structures CP | ✓ |
| [`legio-persistence`](../legio-persistence) | Maps et blocs sur disque | ✓ |
| [`legio-backup`](../legio-backup) | Sauvegarde et restauration | ✓ |
| [`legio-files`](../legio-files) | Fichiers `legio:` | ✓ |
| [`legio-offheap`](../legio-offheap) | Stockage hors tas | ✓ |
| [`legio-nearcache`](../legio-nearcache) | Cache local | ✓ |
| [`legio-jcache`](../legio-jcache) | JCache (JSR-107) | ✓ |
| [`legio-coordination`](../legio-coordination) | Coordination des calculs | ✓ |
| [`legio-compute`](../legio-compute) | Tâches et jobs | ✓ |
| [`legio-batch`](../legio-batch) | Lots, détachés et durables | ✓ |
| [`legio-dataset`](../legio-dataset) | Moteur Dataset | ✓ |
| [`legio-dataset-client`](../legio-dataset-client) | Client Dataset | ✓ |
| [`legio-dataset-files`](../legio-dataset-files) | Dataset sur des fichiers | ✓ |
| [`legio-dataset-csv`](../legio-dataset-csv) | Dataset CSV | ✓ |
| [`legio-dataset-parquet`](../legio-dataset-parquet) | Dataset Parquet | ✓ |
| [`legio-dataset-jdbc`](../legio-dataset-jdbc) | Dataset sur une base de données | ✓ |
| [`legio-sql`](../legio-sql) | SQL | ✓ |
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
| [`legio-chaos`](../legio-chaos) | Banc de pannes | — |
| [`legio-stress`](../legio-stress) | Essai de charge | — |
| [`legio-testing`](../legio-testing) | Outils des tests | — |
| [`legio-service-test`](../legio-service-test) | Fournisseur de test | — |

## Limites

Ces limites sont techniques et valent pour tout le monde. Voir aussi les [limites connues](../README.md#limites-connues).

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
