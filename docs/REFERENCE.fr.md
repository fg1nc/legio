<!-- À garder synchronisé avec REFERENCE.md. -->

# Legio — Référence

[Retour au démarrage rapide](../README.fr.md) · [English](REFERENCE.md)

[![Build](https://github.com/fg1nc/legio/actions/workflows/build.yml/badge.svg)](https://github.com/fg1nc/legio/actions/workflows/build.yml)

*Divide et impera.*

**[Documentation en ligne](https://docs.getlegio.dev/)** · [Index du dépôt](README.fr.md) · [Premier cluster](guides/getting-started.fr.md) · [Calcul en Java](guides/compute.fr.md) · [Sauvegarde et restauration](guides/persistence.fr.md)

Legio est une grille de données et de calcul distribuée pour la JVM. Le cœur fonctionne avec
un JDK 25 sans dépendance externe. Les connecteurs et intégrations sont des [modules](#modules) séparés.
Legio est publié sous licence [Apache 2.0](../LICENSE). Copyright Vincent Wiencek.

**Bêta publique 0.10.0.** Les API et les formats peuvent encore évoluer. Pour essayer
cette version, indiquez explicitement `0.10.0` pour les modules Java, le serveur et la console.
Le [journal des versions](CHANGELOG.fr.md) présente les fonctionnalités et les fichiers à télécharger.

Pour accéder aux données en Java, choisissez comment votre application se connecte au cluster.

| Usage | Point d’entrée | Java | Dépendance Gradle |
| --- | --- | --- | --- |
| Rejoindre le cluster comme membre | [`LegioNode.start()`](../legio-core/README.fr.md) | 25+ | `io.fginc.legio:legio` |
| Contacter un serveur par HTTP sans rejoindre le cluster | [`Nuntius.connect(uri, token)`](../legio-nuntius/README.fr.md) | 17+ | `io.fginc.legio:legio-nuntius` |

Les deux implémentent [`io.fginc.legio.api.Legio`](../legio-api/README.fr.md). Utilisez la
[même version](#dépendance-gradle-et-publication) pour les bibliothèques et le serveur.

[Configuration](reference/configuration.fr.md) · [Maps](reference/maps.fr.md) · [Sécurité](reference/security.fr.md) ·
[Calcul](reference/compute.fr.md) · [Datasets](reference/datasets.fr.md) · [Streaming](reference/streaming.fr.md) ·
[Toutes les pages](#référence-par-sujet) · [CLI](#ligne-de-commande) ·
[Diagnostic](guides/operations.fr.md) · [Contribuer](CONTRIBUTING.fr.md)

```java
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.Legio;

class Hello {
    public static void main(String[] args) {
        try (Legio legio = LegioNode.start()) {
            var greetings = legio.map("greetings");
            greetings.put("hello", "world");
            System.out.println(greetings.get("hello"));
        }
    }
}
```

Ce programme affiche `world` puis ferme le membre. Pour observer la réplication, suivez le
[guide du premier cluster](guides/getting-started.fr.md) : deux serveurs, une valeur écrite
sur l’un et lue sur l’autre, puis l’arrêt d’un serveur.

Par défaut, un nœud écoute sur `127.0.0.1`. Comme les membres peuvent exécuter du code chez leurs
pairs, réservez le cluster à des machines de confiance. Pour plusieurs machines, générez **une seule
fois** un secret avec `openssl rand -base64 32`, configurez la même valeur de `LEGIO_CLUSTER_SECRET`
sur chaque machine et activez [TLS](reference/security.fr.md#sécurité).

## Fonctionnalités

Dans l’exemple ci-dessus, `legio.map("greetings")` ouvre une map de chaînes. Le même appel
fonctionne avec Nuntius. Pour des [clés et valeurs typées](../legio-api/README.fr.md#maps-typées),
passez leurs codecs à `map`.

Dans les exemples propres au membre, `legio` désigne un `LegioNode`.
Déclarez-le avec `try (LegioNode legio = LegioNode.start())` pour accéder à ces méthodes.

- **Maps du membre.** `legio.memberMap(nom)` renvoie une `io.fginc.legio.LegioMap<K,V>`
  qui implémente `java.util.concurrent.ConcurrentMap`. Elle propose notamment
  `get`, `put`, `remove`, `putIfAbsent`, `replace`, `compute`, `merge`, `entrySet`… Les opérations
  sur une clé sont atomiques sur le nœud qui la possède. Les parcours (`entrySet`, `keySet`,
  `values`, `page`) lisent la map par pages, jamais entière ; `putAll` envoie ses entrées par lots,
  une requête par membre (voir [Parcours et écritures en lot](reference/maps.fr.md#parcours-et-écritures-en-lot)).
- **Valeurs** : format compact pour les types courants du JDK, les collections, les records et les
  enums, sans sérialisation Java ; sérialiseurs enregistrables pour les autres classes ;
  sérialisation Java en dernier recours, désactivable (voir [Sérialiseurs](reference/serialization.fr.md#sérialiseurs)). Les
  nœuds stockent des octets et ne désérialisent jamais : un nœud n'a pas besoin des classes de
  l'application.
- **Partitionnement** : 271 partitions placées par rendezvous hashing, 1 copie de secours par défaut
  (`LEGIO_BACKUP_COUNT`).
- **Pannes** : aucun nœud n'est spécial. Les nœuds se sondent les uns les autres (gossip SWIM) ;
  un nœud qui ne répond plus est suspecté, puis déclaré mort au bout de 5 s s'il ne s'est pas
  manifesté. Sa copie de secours devient primaire et une nouvelle copie est faite. Un arrêt propre
  (`shutdown()`, SIGTERM) transmet d'abord ses données, en n'envoyant à chaque autre copie que ce
  qui lui manque.
- **Migrations** : quand un nœud arrive ou part, les copies qui changent de place voyagent par
  morceaux d'au plus 1 Mio, 32 partitions à la fois par nœud. Une nouvelle copie ne compte comme
  copie (`SAFE`) qu'une fois toutes ses données reçues, quelle que soit la taille de la partition.
  Un primaire qui garde sa place continue de servir pendant ce temps.
- **Identité stable** : un nœud garde son identifiant entre deux redémarrages (fichier `node.id`
  dans `~/.legio/<cluster>/node-<n>` par défaut, `LEGIO_DATA_DIR` ou `LEGIO_NODE_ID`). Redémarré,
  c'est le même membre : il garde ses partitions et récupère leurs données auprès des autres
  copies, sans rien déplacer d'autre. Attendez `info()` à `SAFE` avant de redémarrer le suivant.
- **Coupure réseau** : chaque moitié continue seule ; au retour du réseau, les nœuds se retrouvent
  et la dernière écriture gagne pour chaque clé (suppressions comprises, pendant 10 min), ou le
  [résolveur de conflits](reference/cluster.fr.md#conflits-entre-copies) de la map. Toute
  écriture acquittée d'un côté survit au retour, sauf si une écriture plus récente de la même clé
  existe ; un ancien détenteur ne lâche une partition qu'une fois chaque propriétaire servi.
- **Fichiers** : `LegioFiles.on(legio, "docs")`, arborescence partagée en blocs de 4 Mio répliqués, écriture
  atomique, lecture en flux, et `Path.of(URI.create("legio:/docs/a.pdf"))` pour `java.nio.file`
  (voir plus bas).
- **Membres « lite »** (`LEGIO_LITE_MEMBER=true`) : membres du cluster qui ne stockent aucune
  partition (voir plus bas).
- **Topologie** (`LEGIO_ZONE`, `LEGIO_HOST`) : les copies d'une partition vont sur des hôtes et des
  zones différents ; la perte d'une zone entière ne perd aucune donnée (voir [Topologie](reference/cluster.fr.md#topologie)).
- **Expiration et taille maximale** : durée de vie (TTL) par map ou par entrée, durée d'inactivité
  maximale, éviction LRU ou LFU au-delà d'une taille maximale, statistiques par map (voir plus bas).
- **Chiffrement de bout en bout** : maps et arborescences de fichiers chiffrées en AES-256-GCM
  dans la JVM qui écrit ; les nœuds ne stockent que du chiffré et n'ont jamais la clé (voir
  [Chiffrement](reference/security.fr.md#chiffrement)).
- **État du cluster** : `legio.info()` et `legio.clusterInfo()` (membres, partitions, redondance,
  transferts, maps), `GET /info` sur `legio-server`, commande `info` de la console (voir plus bas).
- **Découverte** : multicast sur le réseau local par défaut, ou liste de `LEGIO_SEEDS`
  (un nom DNS à plusieurs adresses, comme un service Docker Compose ou Kubernetes, donne tous les nœuds).

## Modules

`legio-server` et `legio-console` incluent déjà les modules courants. Pour une application Java, le guide
[Choisir ses modules](guides/modules.fr.md) indique lesquels ajouter, sur quels membres, et comment les activer.
Tous sont dans [Legio Community](COMMUNITY.fr.md), qui se construit et fonctionne sans compte ni clé.
Les README des modules détaillent leurs dépendances, leur utilisation et leur configuration.

| Module | Rôle |
|---|---|
| [`legio-operations-api`](../legio-operations-api/README.fr.md) | Vues Java 17 des traitements et des fichiers, contrats des commandes et rapports |
| [`legio-api`](../legio-api/README.fr.md) | API Java 17 commune au membre et à Nuntius pour les maps, le calcul et les services du cluster |
| [`legio-core`](../legio-core/README.fr.md) | Moteur Java 25 (`io.fginc.legio:legio`), module JPMS `io.fginc.legio` |
| [`legio-metrics`](../legio-metrics/README.fr.md) | Sonde JVM à la demande, mesures JMX et Prometheus avec le JDK seul |
| [`legio-spring-boot-starter`](../legio-spring-boot-starter/README.fr.md) | Nœud embarqué configuré par propriétés, injecté et arrêté par Spring Boot ; [cache Spring](../legio-spring-boot-starter/README.fr.md#cache-spring) (`@Cacheable`) partagé par toutes les instances, avec cache proche et un seul calcul `sync` pour le cluster |
| [`legio-otel`](../legio-otel/README.fr.md) | Traces facultatives des opérations de map via l’API OpenTelemetry |
| [`legio-otlp`](../legio-otlp/README.fr.md) | Envoi facultatif des logs, des métriques et des traces de `legio-server` par OTLP, vers Grafana |
| [`legio-crypto`](../legio-crypto/README.fr.md) | Chiffrement applicatif des maps et des fichiers |
| [`legio-persistence`](../legio-persistence/README.fr.md) | Journaux, instantanés des maps et blocs de fichiers sur disque |
| [`legio-nearcache`](../legio-nearcache/README.fr.md) | Cache de lecture local et invalidations |
| [`legio-query-cache`](../legio-query-cache/README.fr.md) | Vues locales Java 17 des entrées qui vérifient un prédicat, sur un membre ou un client |
| [`legio-trust`](../legio-trust/README.fr.md) | Lecture du profil administré et autorisation HTTPS des membres |
| [`legio-pem`](../legio-pem/README.fr.md) | Lecture des certificats et des clés TLS au format PEM |
| [`legio-offheap`](../legio-offheap/README.fr.md) | Entrées des maps hors du tas Java (API FFM) : gros volumes sans pauses du ramasse-miettes (voir [Stockage hors tas](reference/maps.fr.md#stockage-hors-tas)) |
| [`legio-server`](../legio-server/README.fr.md) | Nœud autonome pour Docker/Kubernetes, avec une petite API HTTP et une console web |
| [`legio-console`](../legio-console/README.fr.md) | Console interactive pour essayer à deux machines : clé-valeur, fichiers et calcul distribué |
| [`legio-examples`](../legio-examples/README.fr.md) | Une démo courte et exécutable par fonction clé (voir le [catalogue](examples/demos.fr.md#catalogue)) |
| [`legio-python`](../legio-python/README.fr.md) | Scripts GraalPy et processus CPython avec Arrow |
| [`legio-nuntius`](../legio-nuntius/README.fr.md) | Client HTTP Java 17, API et JDK uniquement |
| [`legio-nuntius-spring-boot-starter`](../legio-nuntius/README.fr.md#injection-dans-une-application-java-21) | Client distant Java 21 injecté par Spring Boot |
| [`legio-nuntius-quarkus`](../legio-nuntius/README.fr.md#injection-dans-une-application-java-21) | Client distant Java 21 injecté par Quarkus ArC |
| [`legio-render`](../legio-render/README.fr.md) | Rendus texte et JSON Java 21 communs à la CLI et aux rapports |
| [`legio-reports`](../legio-reports/README.fr.md) | Rendus texte et JSON du serveur et de la console embarquée |
| [`legio-raft`](../legio-raft/README.fr.md) | Consensus, journal, instantanés et registre des moteurs avec votants fixes |
| [`legio-cp`](../legio-cp/README.fr.md) | Sessions, verrous à jeton, sémaphores, compteurs et références atomiques, comptes à rebours, maps CP |
| [`legio-backup`](../legio-backup/README.fr.md) | Sauvegarde et restauration des maps persistantes |
| [`legio-collections`](../legio-collections/README.fr.md) | Maps répliquées intégralement, compteurs, ensembles, multimaps, listes, files, topics et journaux circulaires |
| [`legio-query`](../legio-query/README.fr.md) | Requêtes Java sur les maps, projections, agrégations et index secondaires |
| [`legio-compute`](../legio-compute/README.fr.md) | Tâches distribuées, jobs nommés, applications Java et requêtes portables |
| [`legio-batch`](../legio-batch/README.fr.md) | Lots de tâches adaptatifs, détachés et durables |
| [`legio-workflow`](../legio-workflow/README.fr.md) | Workflows durables d’étapes Batch, Dataset et d’export : branches parallèles, reprise après arrêt, suivi, annulation et effacement |
| [`legio-workflow-yaml`](../legio-workflow-yaml/README.fr.md) | Workflows décrits dans un fichier YAML : lire du CSV, du Parquet, une base ou une map, préparer les colonnes, contrôler, filtrer, croiser, totaliser, écrire, sans code Java |
| [`legio-coordination`](../legio-coordination/README.fr.md) | Attribution des mandats et validation exclusive de l’avancement des jobs |
| [`legio-dataset-client`](../legio-dataset-client/README.fr.md) | Soumission et suivi de plans Dataset sans moteur local |
| [`legio-dataset`](../legio-dataset/README.fr.md) | Calcul par étapes, lectures distantes, échanges et résultats |
| [`legio-dataset-files`](../legio-dataset-files/README.fr.md) | Base commune des connecteurs de fichiers : trouver les fichiers, écrire un fichier par partition |
| [`legio-dataset-csv`](../legio-dataset-csv/README.fr.md), [`-jdbc`](../legio-dataset-jdbc/README.fr.md), [`-parquet`](../legio-dataset-parquet/README.fr.md) | Sources et destinations des datasets : fichiers CSV, bases JDBC, fichiers Parquet (voir [Datasets](reference/datasets.fr.md#datasets)) |
| [`legio-sql`](../legio-sql/README.fr.md) | Requêtes SQL sur les datasets : Apache Calcite les analyse, Dataset les exécute (`SELECT … FROM` des tables jointes `WHERE … GROUP BY … HAVING …`) |
| [`legio-stream-client`](../legio-stream-client/README.fr.md) | Démarrage, suivi et annulation de flux à distance |
| [`legio-stream`](../legio-stream/README.fr.md) | Flux continus, répartition des sous-tâches et checkpoints |
| [`legio-files`](../legio-files/README.fr.md) | Arborescences partagées et fournisseur NIO `legio:` |
| [`legio-stream-kafka`](../legio-stream-kafka/README.fr.md) | Source et destination Kafka des streams, sur kafka-clients |
| [`legio-jcache`](../legio-jcache/README.fr.md) | Fournisseur JCache (JSR-107, `javax.cache`) : caches partagés par le cluster, conforme au TCK |
| [`legio-cli`](../legio-cli/README.fr.md) | Commande `legio` pour terminal et scripts, sur Nuntius, en binaire natif GraalVM (voir [Ligne de commande](#ligne-de-commande)) |
| [`legio-bench`](../legio-bench/README.fr.md) | Mesures JMH des maps, de la sérialisation, des fichiers et du calcul |
| [`legio-benchmark`](../legio-benchmark/README.fr.md) | Comparaison avec Hazelcast et Caffeine, fonction par fonction |
| [`legio-chaos`](../legio-chaos/README.fr.md) | Banc de pannes réelles sous Docker Compose (voir [Banc de pannes réelles](#banc-de-pannes-réelles)) |
| [`legio-service-test`](../legio-service-test/README.fr.md) | Fournisseur d’écho non publié, pour vérifier le contrat des services entre membres |
| `legio-testing` | Outils partagés par les tests des modules, non publié |
| [`legio-stress`](../legio-stress/README.fr.md) | Banc en charge des versions candidates : VM Vagrant, pannes, rapport comparé |
| [`charts/legio`](../charts/legio/README.fr.md) | Chart Helm : un cluster `legio-server` dans Kubernetes |

## Structures distribuées

Pour utiliser ces structures dans un cluster embarqué, ajoutez [`legio-collections`](../legio-collections/README.fr.md)
à la même version sur chaque membre. Le serveur et la console l’incluent déjà.
Les maps partitionnées et `nextId()` fonctionnent avec le cœur seul.

Le tableau présente les méthodes de `LegioNode`. Chaque structure a sa démo dans
[`legio-examples`](#exemples). Essayez par exemple `./gradlew demo -Pdemo=topic`.

| Démo | API | Comportement |
|---|---|---|
| `replicated-map` | `legio.memberReplicatedMap("prix")` | Une Map complète par membre, lecture locale, propagation asynchrone |
| `queue` | `legio.memberQueue("travail", 32)` | BlockingQueue FIFO de 32 éléments, capacité partagée |
| `topic` | `legio.memberTopic("actu", 128)` | Les 128 derniers messages et une position par nom d’abonné |
| `ring-buffer` | `legio.ringBuffer("mesures", 1000)` | Les 1 000 derniers éléments, [relus par séquence](reference/ring-buffer.fr.md) par autant de lecteurs que voulu |
| `counter` | `legio.counter("ventes")` | Incréments et décréments locaux, cumul après reconnexion |
| `set` | `legio.memberSet("tags")` | Set répliqué, ajout prioritaire en cas de retrait concurrent |
| `multimap` | `legio.multiMap("orders")` | Plusieurs [valeurs distinctes sous une clé](reference/multimap.fr.md), dans leur ordre d’ajout |
| `list` | `legio.list("steps")` | Une [liste ordonnée](reference/list.fr.md) avec doublons, lue et modifiée par indice |
| `objects` | `legio.objects()` | [Liste, statistiques et destruction définitive](reference/objects.fr.md) des objets de tout type |
| `ids` | `legio.nextId()` | Chaînes uniques triables, ordre strict local et approximatif entre membres |

[Collections et services](reference/services.fr.md) compare ces méthodes au contrat commun, pour du code qui
tourne aussi sur un client HTTP.

Essayez `legio queue offer jobs x`, puis `legio queue poll jobs --wait 5`.
La [console](../legio-cli/README.fr.md#structures-distribuées) propose aussi `counter`, `set`,
`topic publish` et `id` en HTTP et en embarqué. Dans un deuxième terminal, lancez
`legio watch cities FR` avant de modifier cette clé, ou `legio subscribe actu --json` pour lire
les messages du topic. Ctrl-C met fin à [l’écoute](../legio-cli/README.fr.md#événements-en-direct).

Le chiffrement des maps et des fichiers ne couvre pas ces structures.
Les copies locales (map, compteur et ensemble) convergent après une coupure. Un membre qui vient
d’arriver peut lire une copie encore vide. Une écriture locale peut être perdue si son auteur tombe
avant toute transmission. Les clés et éléments doivent avoir un encodage déterministe. Réservez ces
structures aux petits volumes, car chaque membre conserve aussi les marques de suppression.
Une entrée de map répliquée peut avoir une [durée de vie](reference/maps.fr.md#durée-de-vie-dans-une-map-répliquée).

Files et topics utilisent les sauvegardes des maps. Choisissez la même capacité sur chaque membre.
Pour un retrait, le primaire renvoie uniquement la tête de la file au client. Une modification
réplique encore l’entrée complète du primaire vers les sauvegardes. Le délai des opérations
bloquantes concerne l’attente d’une place ou d’un élément, auquel peut s’ajouter le temps réseau.
Pour une lecture ponctuelle, `topic.read(séquence, limite)` donne le numéro du premier message
et une liste immuable, sans avancer d’abonnement. La séquence 0 part du plus ancien message retenu.
Un appel à `subscribe("lecteur").poll()` avance la position dès la lecture. Si des messages ont été
écrasés, `poll()` lève une `IllegalStateException`. Appelez `resumeAtOldest()` sur l’abonnement pour
accepter la perte et reprendre au premier message disponible. `addMessageListener` appelle plutôt votre code pour chaque message,
voir [Écouter un topic](reference/services.fr.md#écouter-un-topic). Une panne réseau pendant une écriture
peut laisser son résultat inconnu. Le traitement exactement une fois n’est pas garanti.

### Autres commandes de la console

Ces commandes sont communes au [client HTTP](../legio-cli/README.fr.md) et à la
[console embarquée](../legio-console/README.fr.md). Utilisez `help <commande>` dans le shell.

| Domaine | Exemple |
|---|---|
| [Requêtes et index](../legio-cli/README.fr.md#requêtes-et-index) | `legio query cities "this='Paris'" --select __key` |
| [Fichiers](../legio-cli/README.fr.md#arborescences-et-transferts) | `legio ls --tree docs` |
| [Administration](../legio-cli/README.fr.md#administration-du-cluster) | `legio partitions --json` |
| [Calcul et applications](../legio-cli/README.fr.md#jobs-et-applications) | `legio jobs` |
| [Persistance](../legio-cli/README.fr.md#état-sauvegarde-et-restauration) | `legio persistence --json` |
| [Dataset](../legio-cli/README.fr.md#jobs-dataset-et-suivi-des-étapes) | `legio dataset run cities distinct` |

## Modules Java

Sur le chemin des modules, déclarez `requires io.fginc.legio;`. Le cœur exporte `io.fginc.legio`,
`io.fginc.legio.spi` et les contrats communs `io.fginc.legio.engine`. Voir aussi les [façades facultatives et leurs imports](reference/member-capabilities.fr.md#façades-et-contrats). Pour les records privés sérialisés par réflexion,
ouvrez leur paquet avec `opens mon.paquet to io.fginc.legio;`. Le JDK découvre le
fournisseur NIO `legio:` via `provides` quand `legio-files` est présent. Le cœur découvre aussi par `ServiceLoader` les
fournisseurs de stockage hors tas, de chiffrement applicatif, de cache local et
d’autorisation des membres administrés, sur le chemin des modules ou le classpath.
Pour ces trois dernières fonctions, un fournisseur absent ou ambigu bloque le
démarrage dès que la fonction est configurée. Le serveur et la console embarquent
les trois JAR. Pour un membre Java embarqué, ajoutez uniquement les modules
utilisés avec `runtimeOnly`, à la même version que le cœur.

Les tests unitaires et ArchUnit restent sur le classpath pour examiner les classes
internes. Le build lance aussi `:legio-core:moduleSmoke` sur le jar modulaire pour
vérifier les exports et le démarrage sans moteur. Les [essais des services](../legio-service-test/README.fr.md)
vérifient séparément la découverte de Streaming et de Fichiers. Les lanceurs et Jib conservent
le classpath. La console utilise le module agrégé `org.jline` requis par Picocli,
avec les fournisseurs de terminal FFM et exec. Le banc Docker requiert uniquement
java.net.http en plus de java.base. JMH ne produit aucun jar applicatif.

## Essayer

Le [démarrage rapide](../README.fr.md#démarrer) lance deux serveurs avec Docker Compose. Le
[guide du premier cluster](guides/getting-started.fr.md) en détaille chaque étape.

Cette section décrit la console et les serveurs lancés sans Docker. Elle suppose les lanceurs
`legio-server` et `legio-console` dans le `PATH`. Ils viennent des [paquets avec Java inclus](#paquets-avec-java-inclus)
ou, depuis une copie du dépôt, de [`./gradlew devInstall`](CONTRIBUTING.fr.md#lanceurs-dans-le-path).

```bash
export LEGIO_CLUSTER_SECRET=…         # le même partout, pour plusieurs machines (voir Sécurité)
legio-console --data                  # sur chaque machine de cet exemple sans serveur
```

```
Legio node 192.168.0.10:5701 (7237dd87) in cluster 'legio', 1 member (1 data), redundancy AT_RISK (271 partitions at risk)
Logs in ~/legio-console.log, warnings also here (logs on: all)
Type help for the commands, quit or Ctrl-D to leave
legio> use salutations
legio:salutations> put bonjour monde
legio:salutations> get bonjour
monde
```

Les deux lanceurs partagent les mêmes commandes de base. Sélectionnez une map avec `use` ou
précisez-la dans chaque commande, par exemple `get salutations bonjour`. Par défaut, `get` affiche la
valeur et les commandes `put` et `del` restent silencieuses. Les couleurs (clés et chemins en
cyan, erreurs en rouge) suivent `LEGIO_LOG_COLOR` et `NO_COLOR`, comme les logs. `help` liste les
commandes, `help <commande>` ou `<commande> --help` donne leurs arguments et options. Les mots sont
séparés par des espaces ; entre guillemets, les espaces sont gardés (`put note "deux  espaces"`).

**Modes de lancement**

Par défaut, `legio-console` rejoint le cluster en **lite**. Elle peut lire, écrire et soumettre
des calculs aux serveurs sans héberger de partitions. Pour héberger des données, notamment
lors d’un essai sans serveur, ajoutez `--data` avant la commande, par exemple `legio-console --data tui`.

| | Édition de ligne | Usage |
|---|---|---|
| `legio` ou `legio shell` | oui, dans un terminal | client HTTP sans rejoindre le cluster |
| `legio-console` dans un terminal | oui : flèches, historique dans `~/.legio_history`, Ctrl-R, Tab | la console complète |
| `./gradlew console` | non : Gradle passe l'entrée par un tuyau, lignes lues telles quelles | essai rapide depuis une copie du dépôt, sans installation |
| `legio-console < commandes.txt` | non | script : les résultats seuls sur la sortie standard |
| `legio-console --ui` | oui, plus une page web locale | la console dans le navigateur, en membre lite ([détails](../legio-console/README.fr.md#interface-web)) |

Dans un terminal : Tab complète les commandes, les noms de maps, les options et les chemins locaux d'`upload` et
`download` ; Ctrl-R cherche dans l'historique ; Ctrl-C efface la ligne en cours (et ne fait rien
pendant qu'une commande tourne). Ctrl-D ou `quit` quitte le cluster proprement. En mode données,
le nœud tente de céder ses partitions aux autres membres de données. `./gradlew console` s'exécute dans le dossier d'où Gradle est lancé.

**Logs du nœud.** Ils vont dans un fichier, `legio-console.log` du dossier courant
(`LEGIO_CONSOLE_LOG=/chemin/fichier.log` pour un autre ; deux consoles lancées du même dossier
écrivent dans le même fichier). À l'écran, seuls les avertissements et les erreurs apparaissent,
en une ligne courte (`WARN  MasterMembership: …`), au-dessus de l'invite sans couper la ligne en
cours de saisie. `logs on` affiche aussi les messages INFO en direct, `logs off` revient aux
avertissements seuls, `logs` donne l'état. En mode script, les avertissements vont sur la sortie
d'erreur.

La même console partage des fichiers (arbre sélectionné par `use files`, par défaut `legio:/demo/...`) : envoyés sur une machine,
lus sur l'autre. `upload` et `download` passent par `Files.copy` entre un chemin local et un chemin
`legio:` ; chaque transfert donne sa taille, sa durée et son débit.

```
# machine 1
legio> upload /tmp/video.mp4 films/video.mp4
uploaded /tmp/video.mp4 -> legio:/demo/films/video.mp4: 28.6 MiB in 65 ms, 461.0 MB/s

# machine 2
legio> ls
legio:/demo/: 1 entry
  dir    films
legio> ls films
legio:/demo/films: 1 entry
  file 28.6 MiB  video.mp4
legio> download films/video.mp4 /tmp/copie.mp4
downloaded legio:/demo/films/video.mp4 -> /tmp/copie.mp4: 28.6 MiB in 34 ms, 869.7 MB/s
```

Autres commandes : `cat <chemin>` (petit fichier texte, 64 Kio au plus), `mkdir <dossier>`,
`mv <de> <vers>`, `rm <chemin>`, `members`, `info` (voir [État du cluster](reference/cluster.fr.md#état-du-cluster)).

Si le multicast est bloqué (Wi-Fi d'entreprise, macOS sans accès « Réseau local » pour Java), indiquez
les adresses : `LEGIO_SEEDS=192.168.0.10,192.168.0.11`.

Le calcul distribué dans la même console (`ClusterExecutor`, voir [Calcul distribué](reference/compute.fr.md#calcul-distribué)) :

```
# machine 1 (192.168.0.10)
legio> fill 100000
100,000 orders written to map orders in 1034 ms (seed 2026), e.g. Order[id=ORD-000001, customer=Vincent Marchand, city=Saint-Étienne, amount=159.26, date=2026-10-31]

# machine 2 (192.168.0.11) ; LEGIO_SEEDS=192.168.0.10,192.168.0.11 devant si le multicast est bloqué
legio> total
total: 100,000 orders, 15,117,205.42 EUR, average 151.17 EUR, in 74 ms: 271 partitions computed on 2 data members, only their 271 partial results crossed the network
  192.168.0.10:5701 (7237dd87): 54,181 orders, 8,186,815.28 EUR (54.2 % of the orders), summed on that member
  192.168.0.11:5701 (2fd5f7b2): 45,819 orders, 6,930,390.14 EUR (45.8 % of the orders), summed on that member
legio> top 3
top 3 of 136 cities by amount, in 82 ms over 271 partitions:
  1. Paris: 2,159,405.84 EUR, 14,195 orders
  2. Marseille: 925,277.51 EUR, 6,095 orders
  3. Toulouse: 459,759.64 EUR, 3,116 orders
legio> use salutations
legio:salutations> put bonjour monde
legio:salutations> where bonjour
bonjour is on 192.168.0.11:5701 (2fd5f7b2) (this node): read there without a network call, value = monde (0 ms)
legio:salutations> nodes
192.168.0.10:5701 (7237dd87): 14 processors, heap 294 / 16384 MiB, primary for 0 entries of salutations and 54,181 of orders
192.168.0.11:5701 (2fd5f7b2) (this node): 14 processors, heap 52 / 16384 MiB, primary for 1 entry of salutations and 45,819 of orders
```

`fill` remplace le contenu de la map `orders` par des commandes fictives variées (clients, villes
pondérées par leur population, montants, dates de l'année), les mêmes pour la même graine
(`fill <n> --seed <graine>`, ou `fill <n> <graine>`). `total` et `top` sont des map/reduce : chaque nœud calcule ses partitions et
ne renvoie qu'un résultat par partition ; la part de chaque membre, additionnée chez lui, montre
qu'aucune commande n'a traversé le réseau. `where` exécute une tâche sur le primaire de la clé,
`nodes` diffuse une tâche à tous les exécuteurs annoncés. Par défaut, la console
lite soumet les tâches et les traitements Dataset sans les exécuter. Elle ne figure donc pas
dans `nodes`. Avec `--data`, elle stocke les partitions et exécute aussi les tâches.
Dans une application Java, `LegioConfig.builder().computeWorker(false)` permet de soumettre
sans exécuter, indépendamment du stockage des données.

Un nœud serveur :

```bash
legio-server                                # API HTTP sur 8080, ou le port libre suivant
curl -X PUT --data monde localhost:8080/maps/demo/bonjour
curl localhost:8080/maps/demo/bonjour
curl -X PUT --data 42 "localhost:8080/maps/demo/jeton?ttl=30"   # expire dans 30 s
curl localhost:8080/stats/demo                                  # statistiques de la map
```

Plusieurs nœuds sur la même machine : `legio-server` dans plusieurs terminaux. Les ports du
cluster (5701, 5702…) et de l'API (8080, 8081…) se décalent tout seuls ; le port pris est écrit
dans le log.

**Sous Windows.** Le système réserve au démarrage des plages de ports UDP (Hyper-V, WSL, Docker :
`netsh int ipv4 show excludedportrange protocol=udp`) et le port multicast 54327 y tombe souvent :
le nœud s'arrête alors sur `Cannot start discovery: Address already in use`. Donnez dans ce cas le
même `LEGIO_MULTICAST_PORT` libre à tous les nœuds, ou passez par `LEGIO_SEEDS`.

**Avec Docker.** [`docker/quickstart.yaml`](../docker/quickstart.yaml) lance les deux serveurs du
démarrage rapide à partir de l'image publiée `ghcr.io/fg1nc/legio`. [`docker/compose.yaml`](../docker/compose.yaml)
sert de base à un déploiement : trois nœuds, un secret de cluster exigé et un port choisi par Docker
pour chaque nœud. Il utilise l'image `legio-server:latest`,
[construite depuis les sources](CONTRIBUTING.fr.md#image-docker-et-cluster-de-trois-nœuds).
Dans les deux fichiers, le conteneur tourne en lecture seule, sans capability, et l'API n'est publiée
que sur `127.0.0.1`. L'image tourne en uid/gid 1000.

### Kubernetes

Le chart Helm [`charts/legio`](../charts/legio/README.fr.md) déploie un cluster `legio-server` : un
StatefulSet dont les pods se trouvent par un Service headless (`LEGIO_SEEDS`), un Service pour l'API
HTTP, un PodDisruptionBudget et des sondes sur `/health/live` et `/health/safe/1`.

Depuis la racine du dépôt, adaptez `image` à votre registre. Le tag identifie le commit compilé.

```bash
image=registry.example.com/legio-server
tag=$(git rev-parse --short HEAD)
./gradlew :legio-server:jib --image="$image:$tag"   # pousse l'image
kubectl create secret generic legio-cluster --from-literal=secret="$(openssl rand -base64 32)"
helm install grille charts/legio --set image.repository="$image" --set-string image.tag="$tag" \
  --set security.clusterSecret.secretName=legio-cluster
kubectl port-forward service/grille-legio 8080:8080
curl -X PUT --data monde localhost:8080/maps/demo/bonjour
```

Les maps restent en mémoire, sauf les [maps persistantes](reference/maps.fr.md#maps-persistantes) : donnez alors au
StatefulSet un volume pour le dossier de données. Les blocs des fichiers peuvent
aller sur un volume persistant par pod avec `--set files.store=disk` (voir
[le README du chart](../charts/legio/README.fr.md#blocs-sur-disque)).

### Paquets avec Java inclus

Les releases GitHub fournissent une archive par programme et par système
pour `legio-server` et `legio-console`. Décompressez l’archive où vous voulez. Java est inclus.

| Système | Archive | Programme |
|---|---|---|
| Windows x64 | `legio-server-<version>-windows-x64.zip` | `legio-server\legio-server.exe` |
| macOS arm64 | `legio-server-<version>-macos-arm64.tar.gz` | `legio-server.app/Contents/MacOS/legio-server` |
| Linux x64, arm64 (glibc) | `legio-server-<version>-linux-<arch>.tar.gz` | `legio-server/bin/legio-server` |

Windows est pris en charge [pour le développement, pas pour la production](docs/reference/windows.fr.md).

Sous Windows, lancez `.\legio-server\legio-cluster.bat` après extraction pour démarrer trois
serveurs locaux, chacun dans sa fenêtre. Pour deux serveurs et la console interactive, extrayez
aussi le ZIP de la console dans le même répertoire parent et lancez
`.\legio-server\legio-cluster.bat 2 console`. Le script choisit un autre port multicast si
Windows réserve le port UDP 54327 et respecte `LEGIO_MULTICAST_PORT`. Avec les `.exe` seuls,
réglez ce port vous-même si nécessaire. Ctrl-C dans chaque fenêtre arrête le serveur.

La même liste existe pour `legio-console`. Sur trois machines d'un même réseau, quel que soit leur système,
avec la même version et le même fichier de secret :

```bash
legio-server --cluster-name=maison --cluster-secret-file=cluster.secret
```

- **Pare-feu** : ouvrez TCP 5701, et UDP 54327 pour la découverte par multicast, entre ces machines. Sans
  multicast, ajoutez `--seeds=<adresse>,<adresse>`.
- **Premier lancement.** Les paquets n’ont pas de signature d’éditeur reconnue par macOS ou Windows.
  Ces systèmes peuvent demander une confirmation ou bloquer un téléchargement. Vérifiez la provenance
  et l’empreinte de l’archive avant de l’autoriser.
- **Réglages de Java** (`-Xmx`…) : fichier `legio-server.cfg` du paquet, section `[JavaOptions]`, ou variable
  `JAVA_TOOL_OPTIONS`.
- **Mises à jour de Java** : elles arrivent avec les versions de Legio.

Les publications qui incluent le fichier `SOURCE` disposent d’une attestation GitHub pour les fichiers
joints par le [workflow de publication](../.github/workflows/release.yml), y compris `SHA256SUMS`.
Avec une version récente de GitHub CLI, vérifiez directement l’archive téléchargée en adaptant son nom.

```bash
gh attestation verify 'legio-server-<version>-linux-x64.tar.gz' \
  --repo fg1nc/legio --signer-workflow fg1nc/legio/.github/workflows/release.yml
```

Le fichier `SOURCE` indique le tag et le commit utilisés, y compris si le workflow a été relancé depuis
`main` après un échec. Vérifiez-le avec la même commande et comparez ces deux valeurs à la version visée.
Pour les publications antérieures, comparez l’empreinte de votre archive à celle de `SHA256SUMS`.

Pour construire ces archives vous-même, voir [Archives avec Java inclus](CONTRIBUTING.fr.md#archives-avec-java-inclus).

## Exemples

Les exemples ont leurs pages dans [`docs/examples`](examples/demos.fr.md) :

| Pour | Lire |
| --- | --- |
| lancer une démo par fonction, depuis la galerie web ou le terminal | [Lancer les démos](examples/demos.fr.md) |
| discuter en temps réel sur trois nœuds, puis sur trois postes | [Rostra](examples/rostra.fr.md) |
| appeler Legio en HTTP depuis Python, Go, JavaScript, C#, Ruby ou Swift | [Clients HTTP](examples/http-clients.fr.md) |

## Référence par sujet

Tout a une valeur par défaut. Chaque sujet a sa page dans `docs/reference` : les réglages, les garanties
et les limites y sont complets.

| Page | Contenu |
| --- | --- |
| [Configuration](reference/configuration.fr.md) | Options des lanceurs, variables `LEGIO_*`, logs |
| [Maps](reference/maps.fr.md) | [Cohérence par opération](reference/maps.fr.md#cohérence-par-opération) · [Parcours et écritures en lot](reference/maps.fr.md#parcours-et-écritures-en-lot) · [Expiration, taille maximale et statistiques](reference/maps.fr.md#expiration-taille-maximale-et-statistiques) · [Écritures vérifiées par type](reference/maps.fr.md#écritures-vérifiées-par-type) · [Map devant une base de données](reference/maps.fr.md#map-devant-une-base-de-données) · [Maps persistantes](reference/maps.fr.md#maps-persistantes) · [Stockage hors tas](reference/maps.fr.md#stockage-hors-tas) · [Traitements sur le primaire](reference/maps.fr.md#traitements-sur-le-primaire-entry-processors) · [Clés d'affinité](reference/maps.fr.md#clés-daffinité) · [Requêtes](reference/maps.fr.md#requêtes) · [Écouteurs d'entrées](reference/maps.fr.md#écouteurs-dentrées) · [Near cache](reference/maps.fr.md#near-cache) |
| [Collections et services](reference/services.fr.md) | [Le même code sur un membre et sur un client](reference/services.fr.md#le-même-code-sur-un-membre-et-sur-un-client) · [Éléments typés](reference/services.fr.md#éléments-typés) · [Compteurs et sessions](reference/services.fr.md#compteurs-et-sessions) · [Écouter une file ou un ensemble](reference/services.fr.md#écouter-une-file-ou-un-ensemble) · [Attentes et limites](reference/services.fr.md#attentes-et-limites) · [Capacités et erreurs](reference/services.fr.md#capacités-et-erreurs) · [Après une déconnexion](reference/services.fr.md#après-une-déconnexion) |
| [MultiMap](reference/multimap.fr.md) | Plusieurs valeurs sous une clé : ordre, doublons, limites, coût et pannes |
| [RingBuffer](reference/ring-buffer.fr.md) | Journal borné lu par séquence : capacité, positions perdues, promesse sur les séquences, coût et pannes |
| [List](reference/list.fr.md) | Liste ordonnée lue par indice : limites, modifications concurrentes, lecture par pages, coût et pannes |
| [Objets distribués](reference/objects.fr.md) | Lister, mesurer et détruire les objets nommés : types, accès ouverts, écouteurs, copies qui reviennent, droits |
| [Sérialiseurs](reference/serialization.fr.md) | Formats des clés et des valeurs, sérialiseurs de types |
| [Sécurité et chiffrement](reference/security.fr.md) | [Chiffrement](reference/security.fr.md#chiffrement) · [Sécurité](reference/security.fr.md#sécurité) |
| [Cluster](reference/cluster.fr.md) | [Réparation en arrière-plan](reference/cluster.fr.md#réparation-en-arrière-plan) · [Protection split brain](reference/cluster.fr.md#protection-split-brain) · [Conflits entre copies](reference/cluster.fr.md#conflits-entre-copies) · [État du cluster](reference/cluster.fr.md#état-du-cluster) · [Topologie](reference/cluster.fr.md#topologie) · [Membre « lite »](reference/cluster.fr.md#membre--lite-) · [Mode CP](reference/cluster.fr.md#mode-cp-raft) |
| [Métriques, traces et console web](reference/observability.fr.md) | [Métriques et traces](reference/observability.fr.md#métriques-et-traces) · [Console web](reference/observability.fr.md#console-web) |
| [Calcul](reference/compute.fr.md) | [Calcul distribué](reference/compute.fr.md#calcul-distribué) · [Jobs répliqués et services](reference/compute.fr.md#jobs-répliqués-et-services) · [Calcul détaché](reference/compute.fr.md#calcul-détaché) · [Code et langages](reference/compute.fr.md#code-et-langages) |
| [Datasets](reference/datasets.fr.md) | Lire, transformer et écrire des données en parallèle |
| [Streaming](reference/streaming.fr.md) | [Streaming](reference/streaming.fr.md#streaming) · [Sources et destinations des streams](reference/streaming.fr.md#sources-et-destinations-des-streams) |
| [Fichiers](reference/files.fr.md) | Fichiers répartis en blocs, stockage sur disque, déduplication, copies |
| [Services et capacités des membres](reference/member-capabilities.fr.md) | Services activés par membre, contrats entre modules, reprise d’un travail |

<!-- Anciennes ancres de cette page : un lien venu d’ailleurs vers l’une de ces sections arrive sur ce tableau. -->
<a id="configuration"></a><a id="logs"></a><a id="cohérence-par-opération"></a><a id="parcours-et-écritures-en-lot"></a>
<a id="expiration-taille-maximale-et-statistiques"></a><a id="écritures-vérifiées-par-type"></a><a id="map-devant-une-base-de-données"></a><a id="maps-persistantes"></a>
<a id="stockage-hors-tas"></a><a id="traitements-sur-le-primaire-entry-processors"></a><a id="clés-daffinité"></a><a id="requêtes"></a>
<a id="écouteurs-dentrées"></a><a id="near-cache"></a><a id="sérialiseurs"></a><a id="chiffrement"></a>
<a id="sécurité"></a><a id="renouveler-les-certificats"></a><a id="réparation-en-arrière-plan"></a><a id="protection-split-brain"></a>
<a id="conflits-entre-copies"></a><a id="état-du-cluster"></a><a id="topologie"></a><a id="membre--lite-"></a>
<a id="mode-cp-raft"></a><a id="verrous-compteurs-et-sémaphores-cp"></a><a id="maps-cp-et-transactions"></a><a id="métriques-et-traces"></a>
<a id="console-web"></a><a id="calcul-distribué"></a><a id="jobs-répliqués-et-services"></a><a id="calcul-détaché"></a>
<a id="code-et-langages"></a><a id="exécuter-des-tâches-java-avec-executorservice"></a><a id="datasets"></a><a id="streams-distribués-sur-dataset"></a>
<a id="streaming"></a><a id="sources-et-destinations-des-streams"></a><a id="exactement-une-fois--checkpoints"></a><a id="fichiers"></a>
<a id="blocs-sur-disque"></a><a id="blocs-dédupliqués"></a><a id="copies-dun-fichier"></a><a id="statistiques-des-blocs"></a>

## Ligne de commande

`legio` parle à l'API HTTP d'un `legio-server` sans rejoindre le cluster. Sans argument, ou avec
`legio shell`, il ouvre une session interactive. La commande `legio-console` offre la même session
en rejoignant le cluster comme membre.

```bash
export LEGIO_SERVER=http://localhost:8080   # défaut ; --server pour un appel, LEGIO_TOKEN ou --token pour le jeton
legio put cities FR Paris
legio get cities FR                         # Paris
legio info                                  # état du cluster ; --json pour le JSON
```

Les releases GitHub incluent le binaire natif de `legio` (~10 ms par commande) pour macOS, Linux
et Windows. [`legio-cli`](../legio-cli/README.fr.md) décrit les commandes, les options, les codes de sortie
et la construction du binaire natif.

## Protocole client HTTP v1

Utiliser GET, PUT et DELETE sur `/v1/maps/{name}/entries/{key}` pour accéder
aux maps de chaînes sans JVM côté client. Le [guide des clients](../clients/README.fr.md)
décrit les droits, l’encodage et les erreurs. La [bibliothèque Python](../clients/python/README.fr.md)
encapsule ces appels dans `Legio.get`, `Legio.put` et `Legio.delete`. Elle inclut aussi
[`Nuntius`](../clients/python/README.fr.md#nuntius), qui reprend les opérations du client HTTP Java.
Le [contrat OpenAPI](../clients/openapi.yaml) permet également d’intégrer un autre langage.

## Performances

Lancez `./gradlew :legio-bench:jmh` pour mesurer les opérations sur les maps, la
sérialisation, les fichiers et le calcul. Les [mesures de référence](../legio-bench/README.fr.md)
précisent la machine et les paramètres. Le build normal ne lance aucune mesure.
[`legio-benchmark`](../legio-benchmark/README.fr.md) compare Legio à Hazelcast et à Caffeine sur votre machine.

## Contribuer

Le [guide de contribution](CONTRIBUTING.fr.md) explique comment construire Legio depuis les sources,
lancer les contrôles et proposer une PR.

<a id="rejouer-une-simulation"></a>

Une simulation en échec donne sa graine et la commande qui la rejoue seule. Voir
[Rejouer une simulation](CONTRIBUTING.fr.md#rejouer-une-simulation).

## Banc de pannes réelles

[`legio-chaos`](../legio-chaos/README.fr.md) lance cinq serveurs sous Docker Compose, casse le cluster pendant
que des clients écrivent et lisent, puis vérifie qu’aucune écriture acquittée n’est perdue. Son README
donne la commande, les scénarios et ce que le rapport compte.

## Limites connues

- Seules les [maps persistantes](reference/maps.fr.md#maps-persistantes) survivent à l'arrêt de tous les nœuds. Au
  redémarrage de tout le cluster, aucune map n'est servie avant le retour des membres attendus (ou
  `persistenceRecoveryTimeout`).
- Sans secret ni TLS, un nœud reste sur sa machine ; avec `LEGIO_INSECURE=true`, tout hôte du réseau
  qui atteint le port de cluster peut rejoindre le cluster et exécuter du code sur les nœuds. Hors de
  la boucle locale, activez le secret de cluster et le mTLS ([Sécurité](reference/security.fr.md#sécurité)). Configurez aussi
  les droits HTTP sur chaque serveur.
- Une écriture dont le résultat reste incertain lève `UnknownOutcomeException`. Relisez
  avant de réessayer. C'est aussi le cas d'un lot (`executeOnKeys`, `executeOnEntries`, `removeAll` avec un prédicat) dont un
  membre ne répond plus : les autres membres ont pu appliquer leur part.
- « Dernière écriture gagne » s'appuie sur une horloge logique hybride : une écriture faite après en
  avoir vu une autre gagne toujours, même si l'horloge de sa machine retarde. Entre deux écritures
  concurrentes (de part et d'autre d'une coupure réseau), l'heure des machines tranche : gardez-les
  synchronisées (NTP). L'horloge d'un nœud en avance de plus de `maxClockDrift` (1 min) n'est pas suivie.

- [Maps hors tas](reference/maps.fr.md#stockage-hors-tas) : un membre dont la mémoire native est pleine refuse aussi les
  copies de secours et les transferts de partitions qu’il ne peut garder. Le primaire réessaie la
  copie plus tard ; la comparaison périodique des copies (anti-entropie) rattrape le reste quand la
  place revient. En attendant, ce membre a une copie en moins.
- Avec un [MapStore](reference/maps.fr.md#map-devant-une-base-de-données) en écriture directe (write-through), la base
  reçoit l’écriture avant la mémoire : une écriture refusée faute de mémoire hors tas a déjà atteint
  la base, et la map ne la montre pas (elle la relira de la base si elle charge à la demande).

## Dépendance Gradle et publication

Pour le client HTTP, consultez les [exemples Gradle et Maven](../README.fr.md#utiliser-legio-depuis-java).

### Installer le client localement

Si la version voulue manque encore sur le dépôt public, clonez le tag correspondant
et installez le client et ses deux dépendances avec un JDK 25.

```bash
git clone --branch v0.10.0 --depth 1 https://github.com/fg1nc/legio.git
cd legio
./gradlew :legio-api:publishToMavenLocal :legio-operations-api:publishToMavenLocal :legio-nuntius:publishToMavenLocal
```

Dans votre application, Maven utilise automatiquement ce dépôt local. Avec Gradle,
ajoutez `mavenLocal()` en premier dans `repositories`.

### Dépôts distants

Pour les versions également publiées sur le [dépôt Maven public de Community](guidelines/maven-r2.fr.md#vérifier-laccès-anonyme-après-publication),
Gradle et Maven peuvent télécharger les modules sans compte GitHub. Vérifiez la présence de votre version
dans l'index du module avant de choisir ce dépôt.

Les modules sont publiés dans GitHub Packages. GitHub demande un compte et un jeton même pour lire un paquet
public : créez un [jeton personnel classique](https://github.com/settings/tokens) avec le seul droit `read:packages`.
Placez votre nom d’utilisateur dans `GITHUB_ACTOR` et le jeton dans `GITHUB_TOKEN`. Dans le `gradle.properties` de
votre application, définissez `legioVersion` avec le numéro de la version choisie, sans le préfixe `v` du tag.

Pour embarquer un membre, ajoutez ce bloc à `build.gradle.kts`. Pour un client HTTP,
utilisez `io.fginc.legio:legio-nuntius:$legioVersion` comme dépendance. Dans les deux cas,
Gradle récupère aussi `legio-api`.

```kotlin
repositories {
    mavenCentral()
    maven {
        url = uri("https://maven.pkg.github.com/fg1nc/legio")
        credentials {
            username = System.getenv("GITHUB_ACTOR")
            password = System.getenv("GITHUB_TOKEN")
        }
    }
}
val legioVersion: String by project
dependencies { implementation("io.fginc.legio:legio:$legioVersion") }
```

Le cœur suffit pour les maps partitionnées. Pour les autres fonctions, [choisissez vos modules](guides/modules.fr.md#application-java).

Pour vérifier localement, lancez `./gradlew build publishAllPublicationsToStagingRepository :legio-server:jibBuildTar`.
Les jars, sources, Javadoc et POM vont dans `build/staging`, l’image dans
`legio-server/build/jib-image.tar`.
