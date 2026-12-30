# Legio — Référence

[Retour au démarrage rapide](README.fr.md) · [English](README.md)

[![Build](https://github.com/fg1nc/legio/actions/workflows/build.yml/badge.svg)](https://github.com/fg1nc/legio/actions/workflows/build.yml)

*Divide et impera.*

**[Documentation en ligne](https://docs.getlegio.dev/)** · [Index du dépôt](docs/README.md) · [Premier cluster local](docs/guides/demarrage.md) · [Calcul en Java](docs/guides/calcul.md) · [Sauvegarde et restauration](docs/guides/persistance.md)

Legio est une grille de données et de calcul distribuée pour la JVM. Le cœur fonctionne avec
un JDK 25 sans dépendance externe. Les connecteurs et intégrations sont des [modules](#modules) séparés.
Legio est publié sous licence [Apache 2.0](LICENSE). Copyright Vincent Wiencek.

**Bêta publique 0.9.0.** Les API et les formats peuvent encore évoluer. Pour essayer
cette version, indiquez explicitement `0.9.0` pour les modules Java, le serveur et la console.
Le [journal des versions](CHANGELOG.md) présente les fonctionnalités et les fichiers à télécharger.

Pour accéder aux données en Java, choisissez comment votre application se connecte au cluster.

| Usage | Point d’entrée | Java | Dépendance Gradle |
| --- | --- | --- | --- |
| Rejoindre le cluster comme membre | [`LegioNode.start()`](legio-core/README.md) | 25+ | `io.fginc.legio:legio` |
| Contacter un serveur par HTTP sans rejoindre le cluster | [`Nuntius.connect(uri, token)`](legio-nuntius/README.md) | 17+ | `io.fginc.legio:legio-nuntius` |

Les deux implémentent [`io.fginc.legio.api.Legio`](legio-api/README.md). Utilisez la
[même version](#dépendance-gradle-et-publication) pour les bibliothèques et le serveur.

[Configuration](#configuration) · [Maps](#cohérence-par-opération) · [Calcul](#calcul-distribué) ·
[Datasets](#datasets) · [Streaming](#streaming) · [CLI](#ligne-de-commande) ·
[Diagnostic](docs/guides/exploitation.md) · [Contribuer](#contribuer)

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

Ce programme affiche `world` puis ferme le membre. Pour observer la réplication, gardez
[deux consoles ouvertes](docs/guides/demarrage.md) et attendez l’état `SAFE` avant d’arrêter
un membre. Le guide utilise un point de contact explicite et fonctionne même sans multicast.

Par défaut, un nœud écoute sur `127.0.0.1`. Comme les membres peuvent exécuter du code chez leurs
pairs, réservez le cluster à des machines de confiance. Pour plusieurs machines, générez **une seule
fois** un secret avec `openssl rand -base64 32`, configurez la même valeur de `LEGIO_CLUSTER_SECRET`
sur chaque machine et activez [TLS](#sécurité).

## Fonctionnalités

Dans l’exemple ci-dessus, `legio.map("greetings")` ouvre une map de chaînes. Le même appel
fonctionne avec Nuntius. Pour des [clés et valeurs typées](legio-api/README.md#maps-typées),
passez leurs codecs à `map`.

Dans les exemples propres au membre, `legio` désigne un `LegioNode`.
Déclarez-le avec `try (LegioNode legio = LegioNode.start())` pour accéder à ces méthodes.

- **Maps du membre.** `legio.memberMap(nom)` renvoie une `io.fginc.legio.LegioMap<K,V>`
  qui implémente `java.util.concurrent.ConcurrentMap`. Elle propose notamment
  `get`, `put`, `remove`, `putIfAbsent`, `replace`, `compute`, `merge`, `entrySet`… Les opérations
  sur une clé sont atomiques sur le nœud qui la possède. Les parcours (`entrySet`, `keySet`,
  `values`, `page`) lisent la map par pages, jamais entière ; `putAll` envoie ses entrées par lots,
  une requête par membre (voir [Parcours et écritures en lot](#parcours-et-écritures-en-lot)).
- **Valeurs** : format compact pour les types courants du JDK, les collections, les records et les
  enums, sans sérialisation Java ; sérialiseurs enregistrables pour les autres classes ;
  sérialisation Java en dernier recours, désactivable (voir [Sérialiseurs](#sérialiseurs)). Les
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
  [résolveur de conflits](#conflits-entre-copies) de la map. Toute
  écriture acquittée d'un côté survit au retour, sauf si une écriture plus récente de la même clé
  existe ; un ancien détenteur ne lâche une partition qu'une fois chaque propriétaire servi.
- **Fichiers** : `LegioFiles.on(legio, "docs")`, arborescence partagée en blocs de 4 Mio répliqués, écriture
  atomique, lecture en flux, et `Path.of(URI.create("legio:/docs/a.pdf"))` pour `java.nio.file`
  (voir plus bas).
- **Membres « lite »** (`LEGIO_LITE_MEMBER=true`) : membres du cluster qui ne stockent aucune
  partition (voir plus bas).
- **Topologie** (`LEGIO_ZONE`, `LEGIO_HOST`) : les copies d'une partition vont sur des hôtes et des
  zones différents ; la perte d'une zone entière ne perd aucune donnée (voir [Topologie](#topologie)).
- **Expiration et taille maximale** : durée de vie (TTL) par map ou par entrée, durée d'inactivité
  maximale, éviction LRU ou LFU au-delà d'une taille maximale, statistiques par map (voir plus bas).
- **Chiffrement de bout en bout** : maps et arborescences de fichiers chiffrées en AES-256-GCM
  dans la JVM qui écrit ; les nœuds ne stockent que du chiffré et n'ont jamais la clé (voir
  [Chiffrement](#chiffrement)).
- **État du cluster** : `legio.info()` et `legio.clusterInfo()` (membres, partitions, redondance,
  transferts, maps), `GET /info` sur `legio-server`, commande `info` de la console (voir plus bas).
- **Découverte** : multicast sur le réseau local par défaut, ou liste de `LEGIO_SEEDS`
  (un nom DNS à plusieurs adresses, comme un service Docker Compose ou Kubernetes, donne tous les nœuds).

## Modules

`legio-server` et `legio-console` incluent déjà les modules courants. Pour une application Java, le guide
[Choisir ses modules](docs/guides/modules.md) indique lesquels ajouter, sur quels membres, et comment les activer.
Tous sont dans [Legio Community](docs/COMMUNITY.md), qui se construit et fonctionne sans compte ni clé.
Les README des modules détaillent leurs dépendances, leur utilisation et leur configuration.

| Module | Rôle |
|---|---|
| [`legio-operations-api`](legio-operations-api/README.md) | Vues Java 17 des traitements et des fichiers, contrats des commandes et rapports |
| [`legio-api`](legio-api/README.md) | API Java 17 commune au membre et à Nuntius pour les maps, le calcul et les services du cluster |
| [`legio-core`](legio-core/README.md) | Moteur Java 25 (`io.fginc.legio:legio`), module JPMS `io.fginc.legio` |
| [`legio-metrics`](legio-metrics/README.md) | Sonde JVM à la demande, mesures JMX et Prometheus avec le JDK seul |
| [`legio-spring-boot-starter`](legio-spring-boot-starter/README.md) | Nœud embarqué configuré par propriétés, injecté et arrêté par Spring Boot ; [cache Spring](legio-spring-boot-starter/README.md#cache-spring) (`@Cacheable`) partagé par toutes les instances, avec cache proche et un seul calcul `sync` pour le cluster |
| [`legio-otel`](legio-otel/README.md) | Traces facultatives des opérations de map via l’API OpenTelemetry |
| [`legio-otlp`](legio-otlp/README.md) | Envoi facultatif des logs, des métriques et des traces de `legio-server` par OTLP, vers Grafana |
| [`legio-crypto`](legio-crypto/README.md) | Chiffrement applicatif des maps et des fichiers |
| [`legio-persistence`](legio-persistence/README.md) | Journaux, instantanés des maps et blocs de fichiers sur disque |
| [`legio-nearcache`](legio-nearcache/README.md) | Cache de lecture local et invalidations |
| [`legio-trust`](legio-trust/README.md) | Lecture du profil administré et autorisation HTTPS des membres |
| [`legio-pem`](legio-pem/README.md) | Lecture des certificats et des clés TLS au format PEM |
| [`legio-offheap`](legio-offheap/README.md) | Entrées des maps hors du tas Java (API FFM) : gros volumes sans pauses du ramasse-miettes (voir [Stockage hors tas](#stockage-hors-tas)) |
| [`legio-server`](legio-server/README.md) | Nœud autonome pour Docker/Kubernetes, avec une petite API HTTP et une console web |
| [`legio-console`](legio-console/README.md) | Console interactive pour essayer à deux machines : clé-valeur, fichiers et calcul distribué |
| [`legio-examples`](legio-examples/README.md) | Une démo courte et exécutable par fonction clé (voir [Exemples](#exemples)) |
| [`legio-python`](legio-python/README.md) | Scripts GraalPy et processus CPython avec Arrow |
| [`legio-nuntius`](legio-nuntius/README.md) | Client HTTP Java 17, API et JDK uniquement |
| [`legio-nuntius-spring-boot-starter`](legio-nuntius/README.md#injection-dans-une-application-java-21) | Client distant Java 21 injecté par Spring Boot |
| [`legio-nuntius-quarkus`](legio-nuntius/README.md#injection-dans-une-application-java-21) | Client distant Java 21 injecté par Quarkus ArC |
| [`legio-render`](legio-render/README.md) | Rendus texte et JSON Java 21 communs à la CLI et aux rapports |
| [`legio-reports`](legio-reports/README.md) | Rendus texte et JSON du serveur et de la console embarquée |
| [`legio-raft`](legio-raft/README.md) | Consensus, journal, instantanés et registre des moteurs avec votants fixes |
| [`legio-cp`](legio-cp/README.md) | Sessions, verrous à jeton, sémaphores, compteurs atomiques et maps CP |
| [`legio-backup`](legio-backup/README.md) | Sauvegarde et restauration des maps persistantes |
| [`legio-collections`](legio-collections/README.md) | Maps répliquées intégralement, compteurs, ensembles, files et topics |
| [`legio-query`](legio-query/README.md) | Requêtes Java sur les maps, projections, agrégations et index secondaires |
| [`legio-compute`](legio-compute/README.md) | Tâches distribuées, jobs nommés, applications Java et requêtes portables |
| [`legio-coordination`](legio-coordination/README.md) | Attribution des mandats et validation exclusive de l’avancement des jobs |
| [`legio-dataset-client`](legio-dataset-client/README.md) | Soumission et suivi de plans Dataset sans moteur local |
| [`legio-dataset`](legio-dataset/README.md) | Calcul par étapes, lectures distantes, échanges et résultats |
| [`legio-dataset-csv`](legio-dataset-csv/README.md), [`-jdbc`](legio-dataset-jdbc/README.md), [`-parquet`](legio-dataset-parquet/README.md) | Sources et destinations des datasets : fichiers CSV, bases JDBC, fichiers Parquet (voir [Datasets](#datasets)) |
| [`legio-sql`](legio-sql/README.md) | Requêtes SQL sur les datasets : Apache Calcite les analyse, Dataset les exécute (`SELECT … FROM` des tables jointes `WHERE … GROUP BY … HAVING …`) |
| [`legio-stream-client`](legio-stream-client/README.md) | Démarrage, suivi et annulation de flux à distance |
| [`legio-stream`](legio-stream/README.md) | Flux continus, répartition des sous-tâches et checkpoints |
| [`legio-files`](legio-files/README.md) | Arborescences partagées et fournisseur NIO `legio:` |
| [`legio-stream-kafka`](legio-stream-kafka/README.md) | Source et destination Kafka des streams, sur kafka-clients |
| [`legio-jcache`](legio-jcache/README.md) | Fournisseur JCache (JSR-107, `javax.cache`) : caches partagés par le cluster, conforme au TCK |
| [`legio-cli`](legio-cli/README.md) | Commande `legio` pour terminal et scripts, sur Nuntius, en binaire natif GraalVM (voir [Ligne de commande](#ligne-de-commande)) |
| [`legio-bench`](legio-bench/README.md) | Mesures JMH des maps, de la sérialisation, des fichiers et du calcul |
| [`legio-benchmark`](legio-benchmark/README.md) | Comparaison avec Hazelcast et Caffeine, fonction par fonction |
| [`legio-chaos`](legio-chaos/README.md) | Banc de pannes réelles sous Docker Compose (voir [Banc de pannes réelles](#banc-de-pannes-réelles)) |
| [`legio-stress`](legio-stress/README.md) | Banc en charge des versions candidates : VM Vagrant, pannes, rapport comparé |
| [`charts/legio`](charts/legio/README.md) | Chart Helm : un cluster `legio-server` dans Kubernetes |

## Structures distribuées

Pour utiliser ces structures dans un cluster embarqué, ajoutez [`legio-collections`](legio-collections/README.md)
à la même version sur chaque membre. Le serveur et la console l’incluent déjà.
Les maps partitionnées et `nextId()` fonctionnent avec le cœur seul.

Le tableau présente les méthodes de `LegioNode`. Chaque structure a sa démo dans
[`legio-examples`](#exemples). Essayez par exemple `./gradlew demo -Pdemo=topic`.

| Démo | API | Comportement |
|---|---|---|
| `replicated-map` | `legio.memberReplicatedMap("prix")` | Une Map complète par membre, lecture locale, propagation asynchrone |
| `queue` | `legio.memberQueue("travail", 32)` | BlockingQueue FIFO de 32 éléments, capacité partagée |
| `topic` | `legio.memberTopic("actu", 128)` | Les 128 derniers messages et une position par nom d’abonné |
| `counter` | `legio.counter("ventes")` | Incréments et décréments locaux, cumul après reconnexion |
| `set` | `legio.memberSet("tags")` | Set répliqué, ajout prioritaire en cas de retrait concurrent |
| `ids` | `legio.nextId()` | Chaînes uniques triables, ordre strict local et approximatif entre membres |

Essayez `legio queue offer jobs x`, puis `legio queue poll jobs --wait 5`.
La [console](legio-cli/README.md#structures-distribuées) propose aussi `counter`, `set`,
`topic publish` et `id` en HTTP et en embarqué. Dans un deuxième terminal, lancez
`legio watch cities FR` avant de modifier cette clé, ou `legio subscribe actu --json` pour lire
les messages du topic. Ctrl-C met fin à [l’écoute](legio-cli/README.md#événements-en-direct).

Le chiffrement des maps et des fichiers ne couvre pas ces structures.
Les copies locales (map, compteur et ensemble) convergent après une coupure. Un membre qui vient
d’arriver peut lire une copie encore vide. Une écriture locale peut être perdue si son auteur tombe
avant toute transmission. Les clés et éléments doivent avoir un encodage déterministe. Réservez ces
structures aux petits volumes, car chaque membre conserve aussi les marques de suppression.

Files et topics utilisent les sauvegardes des maps. Choisissez la même capacité sur chaque membre.
Pour un retrait, le primaire renvoie uniquement la tête de la file au client. Une modification
réplique encore l’entrée complète du primaire vers les sauvegardes. Le délai des opérations
bloquantes concerne l’attente d’une place ou d’un élément, auquel peut s’ajouter le temps réseau.
Pour une lecture ponctuelle, `topic.read(séquence, limite)` donne le numéro du premier message
et une liste immuable, sans avancer d’abonnement. La séquence 0 part du plus ancien message retenu.
Un appel à `subscribe("lecteur").poll()` avance la position dès la lecture. Si des messages ont été
écrasés, `poll()` lève une `IllegalStateException`. Appelez `resumeAtOldest()` sur l’abonnement pour
accepter la perte et reprendre au premier message disponible. Une panne réseau pendant une écriture
peut laisser son résultat inconnu. Le traitement exactement une fois n’est pas garanti.

### Autres commandes de la console

Ces commandes sont communes au [client HTTP](legio-cli/README.md) et à la
[console embarquée](legio-console/README.md). Utilisez `help <commande>` dans le shell.

| Domaine | Exemple |
|---|---|
| [Requêtes et index](legio-cli/README.md#requêtes-et-index) | `legio query cities "this='Paris'" --select __key` |
| [Fichiers](legio-cli/README.md#arborescences-et-transferts) | `legio ls --tree docs` |
| [Administration](legio-cli/README.md#administration-du-cluster) | `legio partitions --json` |
| [Calcul et applications](legio-cli/README.md#jobs-et-applications) | `legio jobs` |
| [Persistance](legio-cli/README.md#état-sauvegarde-et-restauration) | `legio persistence --json` |
| [Dataset](legio-cli/README.md#jobs-dataset-et-suivi-des-étapes) | `legio dataset run cities distinct` |

## Modules Java

Sur le chemin des modules, déclarez `requires io.fginc.legio;`. Le cœur exporte `io.fginc.legio`,
`io.fginc.legio.spi` et les contrats communs `io.fginc.legio.engine`. Voir aussi les [façades facultatives et leurs imports](docs/CAPACITES-DES-MEMBRES.md#façades-et-contrats). Pour les records privés sérialisés par réflexion,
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
vérifier les exports et le démarrage sans moteur. Les [essais des services](legio-service-test/README.md)
vérifient séparément la découverte de Streaming et de Fichiers. Les lanceurs et Jib conservent
le classpath. La console utilise le module agrégé `org.jline` requis par Picocli,
avec les fournisseurs de terminal FFM et exec. Le banc Docker requiert uniquement
java.net.http en plus de java.base. JMH ne produit aucun jar applicatif.

## Essayer

Prérequis : un JDK 25 ou plus récent.

```bash
./gradlew build                       # compile et lance les tests de cluster (réels, et simulés sur les graines 1 à 5)
./gradlew devInstall                  # une fois : met legio-console, legio-server… dans le PATH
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
| `legio-console` (après `./gradlew devInstall`) dans un terminal | oui : flèches, historique dans `~/.legio_history`, Ctrl-R, Tab | la console complète |
| `./gradlew console` | non : Gradle passe l'entrée par un tuyau, lignes lues telles quelles | essai rapide sans installation |
| `legio-console < commandes.txt` | non | script : les résultats seuls sur la sortie standard |
| `legio-console --ui` | oui, plus une page web locale | la console dans le navigateur, en membre lite ([détails](legio-console/README.md#interface-web)) |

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
`mv <de> <vers>`, `rm <chemin>`, `members`, `info` (voir [État du cluster](#état-du-cluster)).

Si le multicast est bloqué (Wi-Fi d'entreprise, macOS sans accès « Réseau local » pour Java), indiquez
les adresses : `LEGIO_SEEDS=192.168.0.10,192.168.0.11`.

Le calcul distribué dans la même console (`ClusterExecutor`, voir [Calcul distribué](#calcul-distribué)) :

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

**Lanceurs dans le PATH (développement).** `./gradlew devInstall` fait l'`installDist` des
applications et les relie (liens symboliques, macOS et Linux) dans `~/.local/bin`, ou dans le
répertoire donné par `-PbinDir=<répertoire>` ; un avertissement s'affiche s'il n'est pas dans le PATH.

| Commande | Module | Rôle |
|---|---|---|
| `legio-server` | `legio-server` | un nœud serveur, API HTTP |
| `legio-console` | `legio-console` | la console interactive (un nœud elle aussi) |
| `legio-demo [<nom>\|all\|--web]` | `legio-examples` | liste ou lance les démos ou leur galerie locale |
| `legio put\|get\|del\|info …` | `legio-cli` | la [ligne de commande](#ligne-de-commande), en JVM (le binaire natif se construit à part) |
| `legio-chaos <scénario> <durée> <graine>` | `legio-chaos` | scénarios de chaos ; l'image `legio-server` doit exister (`./gradlew :legio-server:jibDockerBuild`) |

Les liens pointent vers le checkout où la tâche a été lancée : après un `git pull`, `./gradlew
devInstall` (ou un simple `installDist`) suffit ; lancée depuis un autre worktree, elle repointe les
liens vers lui. Un fichier du même nom qui n'est pas un lien n'est jamais remplacé (la tâche échoue).
`./gradlew devUninstall` retire les liens. `./gradlew devInstall -Pnative` relie à la place les
programmes d'une release : le binaire natif de `legio` (il faut une GraalVM, voir
[`legio-cli`](legio-cli/README.md)), `legio-server` et `legio-console` avec leur propre Java.

Un nœud serveur, sans Docker :

```bash
./gradlew :legio-server:run                 # API HTTP sur 8080, ou le port libre suivant
curl -X PUT --data monde localhost:8080/maps/demo/bonjour
curl localhost:8080/maps/demo/bonjour
```

Plusieurs nœuds sur la même machine : `legio-server` (après `./gradlew devInstall`) dans plusieurs
terminaux. Les ports du
cluster (5701, 5702…) et de l'API (8080, 8081…) se décalent tout seuls ; le port pris est écrit
dans le log.

**Sous Windows** (`devInstall` demande des liens symboliques), les scripts de `scripts\windows\`
compilent ce qu'il faut au premier lancement et trouvent un JDK installé si `JAVA_HOME` est vide :

| Script | Rôle |
|---|---|
| `legio-server.bat` | un nœud serveur dans la fenêtre courante (Ctrl-C l'arrête proprement) |
| `legio-cluster.bat [N] [console]` | N serveurs (3 par défaut), chacun dans sa fenêtre, puis la console si demandée |
| `legio-console.bat` | la console interactive |

`set LEGIO_BUILD=1` recompile avant le lancement ; les autres `LEGIO_*` s'appliquent comme ailleurs.
Windows réserve au démarrage des plages de ports UDP (Hyper-V, WSL, Docker :
`netsh int ipv4 show excludedportrange protocol=udp`) et le port multicast 54327 y tombe souvent :
le nœud s'arrête alors sur `Cannot start discovery: Address already in use`. Les scripts
choisissent dans ce cas un autre port, le même pour tous les nœuds de la machine ; un nœud d'une
autre machine doit recevoir le même `LEGIO_MULTICAST_PORT` (ou passer par `LEGIO_SEEDS`).

Avec Docker :

```bash
./gradlew :legio-server:jibDockerBuild
export LEGIO_CLUSTER_SECRET="$(openssl rand -base64 32)"   # exigé : les nœuds sont sur un réseau Docker
docker compose -f docker/compose.yaml up -d          # 3 nœuds
curl -X PUT --data monde localhost:<port>/maps/demo/bonjour
curl localhost:<port d'un autre nœud>/maps/demo/bonjour
curl -X PUT --data 42 "localhost:<port>/maps/demo/jeton?ttl=30"   # expire dans 30 s
curl localhost:<port>/stats/demo                                  # statistiques de la map
```

L'image tourne en uid/gid 1000 ; compose la lance en lecture seule, sans capability, et ne publie
l'API que sur `127.0.0.1` (`docker compose -f docker/compose.yaml port --index 1 node 8080` donne le
port).

### Kubernetes

Le chart Helm [`charts/legio`](charts/legio/README.md) déploie un cluster `legio-server` : un
StatefulSet dont les pods se trouvent par un Service headless (`LEGIO_SEEDS`), un Service pour l'API
HTTP, un PodDisruptionBudget et des sondes sur `/health/live` et `/health/ready`.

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

Les maps restent en mémoire, sauf les [maps persistantes](#maps-persistantes) : donnez alors au
StatefulSet un volume pour le dossier de données. Les blocs des fichiers peuvent
aller sur un volume persistant par pod avec `--set files.store=disk` (voir
[le README du chart](charts/legio/README.md#blocs-sur-disque)).

### Paquets avec Java inclus

Les releases GitHub fournissent une archive par programme et par système
pour `legio-server` et `legio-console`. Décompressez l’archive où vous voulez. Java est inclus.

| Système | Archive | Programme |
|---|---|---|
| Windows x64 | `legio-server-<version>-windows-x64.zip` | `legio-server\legio-server.exe` |
| macOS arm64 | `legio-server-<version>-macos-arm64.tar.gz` | `legio-server.app/Contents/MacOS/legio-server` |
| Linux x64, arm64 (glibc) | `legio-server-<version>-linux-<arch>.tar.gz` | `legio-server/bin/legio-server` |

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
joints par le [workflow de publication](.github/workflows/release.yml), y compris `SHA256SUMS`.
Avec une version récente de GitHub CLI, vérifiez directement l’archive téléchargée en adaptant son nom.

```bash
gh attestation verify 'legio-server-<version>-linux-x64.tar.gz' \
  --repo fg1nc/legio --signer-workflow fg1nc/legio/.github/workflows/release.yml
```

Le fichier `SOURCE` indique le tag et le commit utilisés, y compris si le workflow a été relancé depuis
`main` après un échec. Vérifiez-le avec la même commande et comparez ces deux valeurs à la version visée.
Pour les publications antérieures, comparez l’empreinte de votre archive à celle de `SHA256SUMS`.

`./gradlew :legio-server:packageArchive :legio-console:packageArchive` construit les archives du système
courant dans `build/package`. Le JDK qui lance Gradle est celui du paquet, avec tous ses modules sauf `jdk.jlink`
et `jdk.jpackage` : une application déployée peut ainsi utiliser tout Java.

## Exemples

Pour utiliser Legio depuis une autre application, essayez la [bibliothèque Python](clients/python/README.md)
ou les [exemples HTTP en Python, Go, JavaScript, C#, Ruby et Swift](clients/README.md#essayer-en-local).

Le [catalogue des démos](legio-examples/README.md#démos) associe chaque commande à sa classe Java,
au comportement attendu et à sa durée indicative. Depuis la racine du dépôt, essayez par exemple

```bash
./gradlew demoWeb                      # explorer et lancer les démos dans le navigateur
./gradlew demo                         # lister les démos disponibles dans cette révision
./gradlew demo -Pdemo=rostra           # discuter et voter dans le navigateur sur trois nœuds
./gradlew demo -Pdemo=map              # écrire depuis un membre, lire depuis un autre
./gradlew demo -Pdemo=redundancy       # perdre puis rétablir une copie
./gradlew demo -Pdemo=payments         # additionner les paiements après l’arrêt du client
./gradlew demo -Pdemo=batch-monte-carlo # lire un million de résultats par pages
./gradlew demo -Pdemo=var-detached     # relire la VaR dans une nouvelle JVM
./gradlew demo -Pdemo=dataset-actions  # explorer un Dataset et reproduire un échantillon
./gradlew demo -Pdemo=sql-parquet      # charger un fichier Parquet sur trois nœuds et le résumer en SQL
./gradlew demo -Pdemo=doctor           # diagnostiquer un défaut de réplication
./gradlew demo -Pdemo=spring-cache     # partager @Cacheable entre deux instances Spring
```

[Rostra](legio-examples/README.md#rostra) ouvre le navigateur sur une discussion hébergée par
trois membres locaux. Ajoutez `--no-browser` pour ouvrir le lien vous-même. Pour une
[démo sur trois postes](legio-examples/README.md#sur-trois-postes-du-réseau-local), définissez
le même `LEGIO_CLUSTER_SECRET` sur chacun et lancez `./gradlew demo -Pdemo=rostra --lan`.
Chaque poste démarre alors un membre et découvre les autres par multicast.

Avec `-Pdemo=all`, Rostra vérifie la reprise d’une discussion et se termine. Pour cette suite,
préparez aussi l’environnement Python indiqué dans le catalogue pour Arrow.

## Configuration

Tout a une valeur par défaut. `legio-server` et `legio-console` acceptent chaque réglage du membre en
option, du même nom que sa variable : `LEGIO_PUBLIC_ADDRESS` devient `--public-address`. L'option
l'emporte sur la variable, qui l'emporte sur la valeur par défaut.

```bash
legio-server --seeds=198.51.100.20:5701 --public-address=203.0.113.10 --cluster-secret-file=cluster.secret
legio-console --cluster-name=demo --lite-member members   # les options d'abord, puis la commande
legio-server --help        # les options courantes ; --help-all les montre toutes
legio-server --version     # version, date de build, JVM ou natif ; de même pour legio-console et legio
```

- Un booléen s'écrit `--insecure` ou `--multicast=false`. Une option inconnue, répétée ou sans valeur
  arrête le lancement avant le démarrage du membre.
- Un secret ne se tape pas dans la commande, visible des autres utilisateurs de la machine : donnez son
  fichier (`--cluster-secret-file`, `--tls-keystore-password-file`, `--http-token-file`…). Une clé de
  chiffrement s'écrit `--key-file <id>=<fichier>`, une fois par clé.

Variables d'environnement lues par `LegioNode.start()` ; une variable
booléenne vaut `true` ou `false` (casse ignorée), et toute autre valeur (`1`, `yes`, `on`…), comme un
nombre illisible ou un réglage impossible (délai nul, port multicast hors de 1–65535, groupe qui
n'est pas une adresse multicast), fait refuser le démarrage avec le nom de la variable :

| Variable | Défaut | Rôle |
|---|---|---|
| `LEGIO_CLUSTER_NAME` | `legio` | Seuls les nœuds de même nom forment un cluster |
| `LEGIO_PORT` | `5701` | Premier port essayé (+1 si pris, jusqu'à +100) |
| `LEGIO_PUBLIC_ADDRESS` | détectée ; `127.0.0.1` si le nœud écoute sur la boucle locale | Nom d’hôte ASCII ou adresse IP annoncée aux autres nœuds, sans port, 253 caractères maximum. IPv6 accepte les crochets et l’identifiant de zone |
| `LEGIO_BIND_ADDRESS` | `127.0.0.1` sans secret ni TLS, sinon `0.0.0.0` | Adresse d'écoute du transport TCP ; `LEGIO_PUBLIC_ADDRESS` reste l'adresse annoncée. Sans secret ni TLS, une adresse hors boucle locale fait refuser le démarrage (voir [Sécurité](#sécurité)) |
| `LEGIO_INSECURE` | `false` | `true` : un nœud sans secret ni TLS peut écouter, s'annoncer et chercher ses seeds hors de la boucle locale. **Tout hôte qui atteint le port de cluster peut alors rejoindre le cluster, lire et modifier les maps et exécuter du code sur le nœud.** Avertissement au démarrage. Seulement `true` ou `false` |
| `LEGIO_SEEDS` | aucune | `hôte[:port]` séparés par des virgules ; désactive le multicast, sauf avec `LEGIO_MULTICAST=true` |
| `LEGIO_MULTICAST` | `true` sans seeds | Découverte multicast |
| `LEGIO_MULTICAST_GROUP` | `239.255.76.73` | Groupe de la découverte multicast ; sans effet si le multicast est coupé ; le même sur tous les nœuds |
| `LEGIO_MULTICAST_PORT` | `54327` | Port UDP de la découverte multicast ; sans effet si le multicast est coupé ; le même sur tous les nœuds |
| `LEGIO_BACKUP_COUNT` | `1` | Copies de secours de chaque entrée |
| `LEGIO_PARTITION_COUNT` | `271` | Identique sur tous les nœuds |
| `LEGIO_LITE_MEMBER` | `true` pour `legio-console`, `false` ailleurs | `true` : membre « lite », ne stocke aucune donnée |
| `LEGIO_CP_MEMBERS` | `0` | Membres CP du [mode CP](#mode-cp-raft) : 0 (coupé) ou au moins 3, de préférence impair ; le même sur tous les membres |
| `LEGIO_CP_VOTERS` | aucun | Votants CP fixes, à la place de `LEGIO_CP_MEMBERS` : au moins trois `LEGIO_NODE_ID` séparés par des virgules (`legio-0,legio-1,legio-2`), la même liste sur tous les membres. Sur `legio-server`, permet aussi la [reprise des lots](legio-batch/README.md#reprendre-un-lot-sur-un-autre-coordinateur) |
| `LEGIO_CP_SESSION_TTL_MS` | `30000` | Durée de vie de la session CP d'un membre après son dernier signe de vie ; à son terme, ses verrous et permis CP sont libérés |
| `LEGIO_CP_SNAPSHOT_ENTRIES` | `10000` | Entrées appliquées d'un groupe Raft avant qu'il prenne un snapshot et coupe son journal |
| `LEGIO_ZONE`, `LEGIO_RACK`, `LEGIO_HOST` | aucun | Où tourne le nœud : zone, baie, machine. Les copies d'une partition vont sur des hôtes, puis des baies et des zones différents (voir [Topologie](#topologie)) ; pris en compte quand tous les membres de données en déclarent une |
| `LEGIO_PROBE_INTERVAL_MS` | `1000` | Période de sondage : chaque nœud ping un membre par période |
| `LEGIO_PROBE_TIMEOUT_MS` | `500` | Attente d'une réponse au ping avant de demander à d'autres ; inférieure à la période |
| `LEGIO_INDIRECT_PROBES` | `3` | Membres qui pinguent à la place d'un nœud sans réponse directe |
| `LEGIO_SUSPICION_TIMEOUT_MS` | `5000` | Délai laissé à un membre suspecté pour se manifester avant d'être déclaré mort |
| `LEGIO_ANTI_ENTROPY_INTERVAL_MS` | `30000` | Pause entre deux tours de réparation des partitions en millisecondes, `0` désactive la tâche |
| `LEGIO_SYNC_INTERVAL_MS` | `5000` | Échange complet des listes de membres ; délai pour se retrouver après une coupure |
| `LEGIO_TASK_CONCURRENCY` | nombre de processeurs | Tâches du `ClusterExecutor` exécutées en même temps sur ce nœud |
| `LEGIO_BANNER` | `true` | Bannière ASCII au démarrage (version, date de build, cluster, membre ; dans le log du nœud ; `legio-console` l'affiche aussi à l'écran) |
| `LEGIO_LOG_COLOR` | `auto` | `never` : logs de `legio-server` et des démos sans couleurs (l'image Docker le fixe). Bannière et écran de la console : `auto` (terminal seulement, sans `NO_COLOR`), `always`, `never` |
| `LEGIO_JAVA_SERIALIZATION` | `true` | `false` : refuse la sérialisation Java des valeurs (voir [Sérialiseurs](#sérialiseurs)) |
| `LEGIO_JAVA_SERIALIZATION_ALLOW` | aucune | Classes acceptées par la désérialisation Java en plus du JDK (`java.base`), de Legio, des applications déployées et des types enregistrés, séparées par des virgules : `com.acme.Order`, `com.acme.*` (le paquet), `com.acme.**` (et ses sous-paquets), `com.acme.Order*`. La même liste sur tous les nœuds (voir [Sécurité](#sécurité)) |
| `preStopTimeoutSeconds` (Helm) | 30 | Attente de SAFE avant SIGTERM, de 1 à 300 s, inférieure au délai de terminaison. La disponibilité reste refusée tant que les copies manquent. |
| `LEGIO_PROTOCOL_VERSION` | 2 | Version TCP maximale. 2 négocie avec 1 ou 2. 1 force le format précédent. Les transports SPI personnalisés gèrent leur propre format. |
| `LEGIO_BASELINE_DELAY_MS` | 0 | Durée de réservation après départ ou panne. Évite de déplacer les données d’un nœud tué que son superviseur relance aussitôt. Utiliser le même délai et une identité stable par nœud. Les UUID absents figurent dans `info().reservedMembers()`, `/info` et la console. |
| `LEGIO_HTTP_TOKEN` (état) | selon configuration HTTP | Opérateur pour `GET /cluster/state` et `PUT /cluster/state?value=FROZEN`. Sans authentification configurée, `GET` est ouvert et `PUT` ne répond qu'à la boucle locale. |
| `LEGIO_DATA_DIR` | `~/.legio/<cluster>/node-<n>` | Dossier où le nœud garde son identité (`node.id`), verrouillé tant qu'il tourne. Par défaut, le premier `node-<n>` libre : plusieurs nœuds d'une machine ont chacun le leur |
| `LEGIO_NODE_ID` | aucun | Identifiant fixe du nœud, par exemple un nom de pod de StatefulSet. De 1 à 253 caractères parmi les lettres ASCII, les chiffres et `.`, `_`, `-`. Rien n’est écrit sur disque. Deux nœuds ne doivent jamais partager un identifiant |
| `LEGIO_PERSIST_IDENTITY` | `true` | `false` : nouvel identifiant à chaque démarrage, rien sur disque (tests) ; un processus redémarré est alors un nouveau membre |
| `LEGIO_PERSISTENT_MAPS` | aucune | Maps gardées sur disque d'un redémarrage à l'autre, noms ou motifs `*` séparés par des virgules (`orders,audit-*`) ; voir [Maps persistantes](#maps-persistantes) |
| `LEGIO_OFFHEAP_MAPS` | aucune | Maps gardées hors du tas Java, en mémoire native, noms ou motifs `*` séparés par des virgules (`sessions,cache-*`) ; demande le module `legio-offheap` ; voir [Stockage hors tas](#stockage-hors-tas) |
| `LEGIO_OFFHEAP_MAX_BYTES` | **sans limite** | Mémoire native au plus de ces maps par membre, copies primaires et de secours (`2g`, `512m`…). Hors du tas : prévoyez-la à côté de `-Xmx` et de la limite du conteneur. Sans limite, des maps qui grossissent font tuer le processus par le système (OOM) : réglez-la |
| `LEGIO_PERSISTENCE_DIR` | `<data dir>/maps` | Dossier des journaux et instantanés des maps persistantes, verrouillé tant que le nœud tourne ; obligatoire avec `LEGIO_NODE_ID` ou `LEGIO_PERSIST_IDENTITY=false` sans `LEGIO_DATA_DIR` |
| `LEGIO_PERSISTENCE_SYNC` | `interval` | `always` : une écriture rend la main une fois sur le disque (`fsync`) ; `interval` : le système la reçoit aussitôt, `fsync` toutes les `LEGIO_PERSISTENCE_SYNC_INTERVAL_MS` ; `none` : jamais de `fsync` |
| `LEGIO_PERSISTENCE_SYNC_INTERVAL_MS` | `100` | Période des `fsync` en mode `interval` |
| `LEGIO_PERSISTENCE_RECOVERY_TIMEOUT_MS` | `300000` | Attente des membres de données au redémarrage de tout le cluster ; ensuite, les partitions sans copie attendent l'accord d'un opérateur (voir [Maps persistantes](#maps-persistantes)) |
| `LEGIO_PERSISTENCE_LOG_BYTES` | `8m` | Octets de journal d'une partition au-delà desquels un instantané le remplace |
| `LEGIO_MAX_MESSAGE_BYTES` | `64m` | Taille au plus d'un message entre membres, de `16m` à `1g`, la même sur tous les nœuds. Copies, lots, événements, requêtes et shuffles voyagent par morceaux ; une entrée de map est limitée à un peu moins de la moitié, une tâche, son résultat et une commande CP à un peu moins du tout |
| `LEGIO_SHUFFLE_MEMORY` | `64m` | Sorties de shuffle gardées en mémoire avant de passer sur disque |
| `LEGIO_SHUFFLE_DIR` | répertoire temporaire | Dossier des sorties de shuffle passées sur disque |
| `LEGIO_DATASET_ADAPTIVE` | `true` | Adapte les étapes d'un job Dataset à la taille de leurs shuffles |
| `LEGIO_DATASET_TARGET_PARTITION_BYTES` | `64m` | Octets de petites partitions regroupées dans une tâche |
| `LEGIO_DATASET_SKEW_FACTOR`, `LEGIO_DATASET_SKEW_MIN_BYTES` | `5`, `64m` | Une partition est découpée au-delà de ce multiple de la taille médiane et de cette taille |
| `LEGIO_DATASET_SPECULATION` | `true` | Autorise une seconde copie des tâches en retard si le job déclare ses fonctions pures |
| `LEGIO_DATASET_MAX_SPECULATIVE_COPIES` | `LEGIO_TASK_CONCURRENCY` | Nombre maximal de copies spéculatives simultanées par tour d’exécution d’un job. La valeur par défaut permet de recopier d’un coup les tâches d’un membre bloqué. La valeur `0` désactive les copies. |
| `LEGIO_DATASET_SPECULATION_MULTIPLIER`, `LEGIO_DATASET_SPECULATION_QUANTILE`, `LEGIO_DATASET_SPECULATION_MIN_DELAY_MS` | `1.5`, `0.75`, `1000` | Une tâche est en retard au-delà de ce multiple de la durée médiane, une fois cette part de l'étape finie, et jamais avant ce délai |
| `LEGIO_STREAM_CHECKPOINT_INTERVAL_MS` | `0` | Temps entre deux checkpoints d'un flux, `0` pour aucun |
| `LEGIO_STREAM_CHECKPOINT_TIMEOUT_MS` | `60000` | Durée au plus d'un checkpoint |
| `LEGIO_BACKUP_DIR` | aucun | Dossier des sauvegardes des maps persistantes prises ou restaurées par nom (HTTP, `legio backup`) ; sans lui, elles sont refusées (voir [Maps persistantes](#maps-persistantes)) |
| `LEGIO_FILES_STORE` | `memory` | Où un nœud de données garde les blocs des fichiers : `memory` (tas Java) ou `disk` (`<data dir>/blocks`, conservés au redémarrage, voir [Blocs sur disque](#blocs-sur-disque)) |
| `LEGIO_FILES_DIR` | `<data dir>/blocks` | Dossier des blocs sur disque, verrouillé tant que le nœud tourne ; obligatoire avec `LEGIO_NODE_ID` ou `LEGIO_PERSIST_IDENTITY=false` sans `LEGIO_DATA_DIR` |
| `LEGIO_FILES_MAX_BYTES` | en mémoire : moitié du tas maximal ; sur disque : sans limite | Octets de blocs au plus sur ce nœud, copies primaires et de secours (`500g`, `2t`…, puissances de 1024) ; au-delà, l'écriture du fichier échoue et rien n'est publié |
| `LEGIO_FILES_MIN_COPIES` | toutes les copies possibles | Copies écrites, primaire compris, avant de confirmer un envoi ([garantie](#copies-dun-fichier)). `1` : un envoi passe même si sa copie de secours échoue. Au plus `LEGIO_BACKUP_COUNT + 1` ; la même valeur sur tous les nœuds |
| `LEGIO_FILES_SYNC` | `true` | `false` : une écriture de bloc rend la main sans attendre `fsync` (plus rapide ; une coupure de courant perd les dernières écritures de ce nœud, ses autres copies les gardent) |
| `LEGIO_FILES_SCRUB_RATE` | `8m` | Octets de blocs sur disque relus par seconde en tâche de fond pour trouver les blocs abîmés, `0` désactive (1 Tio relu en 36 h environ) |
| `LEGIO_KEY_CURRENT` | aucune | Identifiant de la clé des nouvelles écritures des maps chiffrées ; défini, active les clés lues dans l'environnement (voir [Chiffrement](#chiffrement)) |
| `LEGIO_KEY_<id>` | aucune | Clé AES-256 `<id>`, 32 octets en base64 (`openssl rand -base64 32`) |
| `LEGIO_HMAC_KEY` | aucune | Clé HMAC des clés de map chiffrées, 32 octets ou plus en base64 ; ne change jamais |
| `LEGIO_TRUST_DIR` | aucun | Module `legio-trust` et profil individuel [Trusted Nodes](docs/guides/trusted-nodes.md) avec mTLS obligatoire et contrôle des membres approuvés |
| `LEGIO_TLS_KEYSTORE` | aucun | Magasin PKCS12 de la clé et du certificat du nœud ; défini, active le mTLS entre nœuds (voir [Sécurité](#sécurité)) |
| `LEGIO_TLS_KEYSTORE_PASSWORD` | vide | Mot de passe du magasin de clés (et de la clé) |
| `LEGIO_TLS_TRUSTSTORE` | le magasin de clés | Magasin PKCS12 de l'autorité (CA) du cluster |
| `LEGIO_TLS_TRUSTSTORE_PASSWORD` | vide | Mot de passe du magasin de confiance |
| `LEGIO_TLS_PEER_VERIFICATION` | `ca` | `ca` : tout certificat signé par l'autorité ; `hostname` : il doit aussi nommer l'adresse annoncée du nœud appelé |
| `LEGIO_TLS_CERTIFICATE`, `LEGIO_TLS_PRIVATE_KEY`, `LEGIO_TLS_CA` | aucun | Le module `legio-pem` lit les trois fichiers PEM du certificat du nœud et de sa chaîne, de la clé privée non chiffrée et des autorités du cluster. Les trois ensemble, jamais avec un magasin |
| `LEGIO_TLS_RELOAD_INTERVAL_MS` | `60000` | Période de relecture des fichiers TLS, y compris ceux de `LEGIO_HTTP_TLS_…` ; `0` : seulement sur demande (voir [Renouveler les certificats](#renouveler-les-certificats)) |
| `LEGIO_CLUSTER_SECRET` | aucun | Secret que chaque nœud doit détenir pour rejoindre le cluster, 16 caractères au moins (`openssl rand -base64 32`) |
| `LEGIO_HTTP_PORT` | `8080`, ou le suivant libre | `legio-server` seulement : port de l'API HTTP. Non défini, un port occupé est sauté ; défini, ce port exactement |
| `LEGIO_JMX` | `false` | `legio-server` seulement. `true` enregistre le MXBean local (sans port JMX distant) ; `/metrics` reste |
| `LEGIO_<NOM>_FILE` | aucun | `legio-server` et `legio-console` : lit `LEGIO_<NOM>` (secret de cluster, jetons, mots de passe des magasins…) dans un fichier, hors de l'environnement du processus |
| `LEGIO_HTTP_ADVERTISE` | adresse annoncée et port lié | `legio-server` seulement : URL de la console publiée aux autres membres, pour les liens entre consoles. Une URL (`https://legio-0.example.com/`) gardée telle quelle, ou `hôte[:port]` (schéma de l'API, `https` avec `LEGIO_HTTP_TLS` ; port lié par défaut) |
| `LEGIO_UI` | `true` | `legio-server` seulement : `false` coupe la console web (`/` et `/ui/` répondent 404) ; l'API JSON reste |
| `LEGIO_UI_THEME` | `neutre` | `legio-server` et `legio-console --ui` : couleurs, polices et icône de la console web. Un nom inconnu arrête le démarrage |
| `LEGIO_HTTP_TLS` | `true` avec `LEGIO_TLS_KEYSTORE`, `LEGIO_TLS_CERTIFICATE` ou `LEGIO_TRUST_DIR` | `legio-server` seulement : API en HTTPS (TLS 1.3) |
| `LEGIO_HTTP_TLS_KEYSTORE`, `LEGIO_HTTP_TLS_KEYSTORE_PASSWORD` | le certificat du nœud | `legio-server` seulement : certificat HTTPS présenté aux clients de l'API |
| `LEGIO_HTTP_TLS_CERTIFICATE`, `LEGIO_HTTP_TLS_PRIVATE_KEY` | le certificat du nœud | `legio-server` seulement : le même en deux fichiers PEM, à la place du magasin |
| `LEGIO_HTTP_TOKEN` | aucun | `legio-server` seulement, jeton opérateur avec accès complet, 16 caractères au moins |
| `LEGIO_HTTP_CLIENTS` | absent | `legio-server` seulement, une ligne `nom:jeton:read=map,rw=autre` par client (jetons de 16 caractères au moins). `batch-read=id` et `batch-control=id` ouvrent un lot détaché |
| `LEGIO_EXTENSIONS` | absent | `legio-server` seulement. [Extensions installées](legio-server/README.md#extensions) à démarrer, par leur nom, séparées par des virgules |
| `LEGIO_BATCH_OBJECTS` | `durable-objects` | `legio-server` seulement : préfixe des maps qui gardent les JAR et les copies des [lots durables](legio-batch/README.md#lancer-sans-application-java), à déclarer dans `LEGIO_PERSISTENT_MAPS` |
| `LEGIO_HTTP_ALLOWED_HOSTS` | aucun | `legio-server` sans jeton seulement : noms d'hôte acceptés en plus des adresses IP, de `localhost` et des noms du serveur ; `*` pour tous |
| `LEGIO_HTTP_MAX_CONNECTIONS` | 512 | `legio-server` et `legio-console --ui` : connexions HTTP ouvertes à la fois ; une de plus est fermée aussitôt |
| `LEGIO_HTTP_MAX_KEY_BYTES` | 389 120 | `legio-server` accepte au plus ce nombre d’octets UTF-8 par clé de map dans le chemin après décodage. Au-delà, HTTP 414 |
| `LEGIO_HTTP_REQUEST_TIMEOUT` | 60 | `legio-server` et `legio-console --ui` : secondes pour recevoir une requête entière (en-têtes et corps, téléversement compris) ; au-delà, la connexion est fermée |
| `LEGIO_FILE_TREE` | `demo` | Arborescence par défaut des commandes de fichiers |
| `LEGIO_CONSOLE_LOG` | `legio-console.log` du dossier courant | `legio-console` seulement : fichier des logs du nœud (l'écran ne montre que les avertissements, `logs on` pour tout) |

Par code : `LegioNode.start(LegioConfig.builder().clusterName("prod").seeds("10.0.0.5").build())`.

### Logs

`legio-server` écrit ses logs sur la sortie d'erreur, une ligne par message (la console les écrit
dans un fichier, voir [Essayer](#essayer)) :
`2026-12-20 19:59:00.123 INFO  [main] io.fginc.legio.server.LegioServer - …`. Ils passent par slf4j et
Logback, configuré par `legio-server/src/main/resources/logback.xml` : horodatage atténué, niveau
coloré (`%highlight` : ERROR rouge gras, WARN rouge, INFO bleu) et nom du logger en cyan.
`LEGIO_LOG_COLOR=never` retire les couleurs ; l'image Docker le fixe, pour que `docker logs` et
Kubernetes gardent du texte brut. Une autre configuration :
`JAVA_OPTS=-Dlogback.configurationFile=mon-logback.xml`.

Une application qui embarque Legio garde son propre système de logs : le cœur logue par
`System.Logger`. Le membre minimal écrit une ligne au démarrage. Avec `legio-reports`, la bannière
peut être colorée (`LEGIO_LOG_COLOR=auto` dans un terminal sans `NO_COLOR`). `legio-server`, la console et les démos le relient à slf4j par
`slf4j-jdk-platform-logging`.

### Cohérence par opération

Avec [l’API commune](legio-api/README.md#maps-typées), indiquez le niveau de cohérence
à l’ouverture de la map avec `legio.map("commandes", Consistency.QUORUM)`.
Sur un membre, vous pouvez aussi le choisir pour chaque opération avec `withConsistency`.
L’exemple utilise `io.fginc.legio.LegioMap` et `io.fginc.legio.api.Consistency`.

```java
LegioMap<String, String> commandes = legio.memberMap("commandes");
commandes.withConsistency(Consistency.QUORUM).set("42", "payée");
String etat = commandes.withConsistency(Consistency.ALL).get("42");
```

Le niveau s’applique aux opérations sur une clé de la vue renvoyée. La map d’origine,
les parcours, `clear` et les statistiques gardent leur fonctionnement. Sans niveau explicite,
le primaire attend les tentatives de réplication, au plus `callTimeout / 2`, et tolère les échecs
de sauvegarde : une sauvegarde figée reçoit l'écriture plus tard.
Tous les membres doivent partager la même configuration de réplication et prendre en
charge les niveaux demandés.

| Niveau | Réponses nécessaires, primaire inclus | Pour deux sauvegardes |
|---|---|---|
| `ONE` | Primaire seul, réplication asynchrone | 1 |
| `QUORUM` | Majorité stricte des `1 + backupCount` copies configurées | 2 |
| `ALL` | Toutes les copies configurées | 3 |
| `AVAILABLE` | Toutes les copies que les membres présents permettent | 3, ou moins dans un cluster plus petit |

Le seuil reste fixe pendant une coupure. Une lecture renforcée répare les différences
observées selon la version la plus récente, suppressions comprises. Avec `set`, seule
l’écriture attend des accusés. Les opérations qui examinent une valeur précédente
la réconcilient avant de décider. En cas de `LegioException`, une écriture peut avoir
été appliquée partiellement. Relisez avant de décider de réessayer.
Le primaire refuse une tentative d’écriture si une version plus récente que l’horodatage
de départ existe déjà et si l’âge apparent de la tentative **atteint ou dépasse**
`callTimeout`. Il compare son horloge à la partie physique de l’horodatage d’envoi.
Avec un délai de 100 ms, 10 ms de trajet et un primaire en avance de 90 ms, ce refus
peut donc survenir avant l’expiration de l’appel. Avant d’appliquer une tentative aussi âgée,
le primaire interroge ses copies de secours : une version plus récente sur l’une d’elles la
fait refuser de même. Si aucune ne confirme qu’il est toujours le primaire de la partition,
il ne l’applique pas et l’appelant qui attend encore réessaie. Un membre figé puis déclaré mort
n’applique donc pas, à son réveil, les écritures que d’autres membres lui ont envoyées et qui
attendaient dans ses connexions, groupées ou non.
Le délai `callTimeout` vaut 5 s par défaut et doit atteindre au moins 1 ms. Le membre contrôle
ses minuteries tous les quarts de ce délai, avec un intervalle plafonné à 250 ms.
Un membre arrêté au moins `callTimeout` (`SIGSTOP`, pause du processus, minuteries bloquées,
tâches de calcul qui occupent tous les fils porteurs sans rendre la main)
n’écrit rien pendant `callTimeout` après son réveil. Comme point d’entrée ou comme primaire, il
refuse les écritures, `clear` et les lectures qui chargent depuis le store de la map
(`LegioException`, HTTP 503). Les requêtes reçues avant l’arrêt, que leurs appelants ont
abandonnées, ne sont donc pas appliquées avec une date du réveil. Les lectures simples restent
servies, éventuellement périmées jusqu’à la mise à jour de sa vue. Le délai se mesure depuis
le dernier contrôle. Un membre seul dans sa vue n’est pas concerné.
Sans copie de secours (`backupCount` à 0), le primaire ne peut interroger que sa propre copie. Sans version plus
récente et avec une copie de secours qui répond, le décalage seul ne déclenche pas ce refus.
Synchronisez les horloges bien en deçà de `callTimeout`.
Un délai HTTP plus court ne garantit pas l’annulation de l’écriture.

Sur les routes HTTP d’une entrée (`/maps/…` ou `/v1/maps/…/entries/…`), envoyez
`X-Legio-Consistency: QUORUM` pour demander le même seuil. Le serveur confirme le
niveau en réponse et renvoie HTTP 503 si le seuil ne peut pas être atteint.

**Réponse perdue.** Une opération sur une clé s'applique au plus une fois. Si le primaire est
injoignable avant l'envoi, l'appelant attend le primaire suivant. Si la requête est partie sans
réponse dans `callTimeout`, seules les lectures et les opérations `set` sans niveau explicite
repartent. Les opérations `put`, `putIfAbsent`,
`replace`, `remove`, `compute`, `merge` et `executeOnKey` lèvent une `UnknownOutcomeException`
(une `LegioException`) : l'écriture a pu être appliquée, relisez avant de réessayer. Un second envoi
répondrait d'après l'entrée que le premier a écrite (`putIfAbsent` rendrait sa propre valeur,
`merge` compterait deux fois). Pour `set`, chaque copie de la partition garde un reçu de
l'écriture : le primaire l'enregistre en l'appliquant et l'envoie aux sauvegardes avec la copie.
Une relance est reconnue, même après un remplacement, une suppression ou `clear`, et même si une
sauvegarde est devenue primaire entre-temps : elle répond comme la première tentative, n'écrit
rien et ne produit pas de second événement. `set` ne lève `UnknownOutcomeException` que si
aucune copie ne peut plus dire si la tentative perdue a été appliquée : reçu oublié (plus de 1 024
écritures dans la partition depuis, ou 2 × `operationTimeout` + `callTimeout` écoulés, 45 s par
défaut), copie revenue du disque après un redémarrage
sans autre copie, ou copie qui ne l'a jamais reçue (sauvegarde injoignable remise à niveau plus
tard, perte de toutes les copies).

<a id="arret-propre"></a>
**Arrêt propre.** `shutdown()` ne perd aucune réponse : le membre qui part répond aux écritures qu'il a
reçues, et l'appelant renvoie les autres au propriétaire suivant, car il sait qu'elles n'ont pas été
exécutées. Sur le membre qui part, les appels en cours se terminent et les nouveaux lèvent une
`LegioException` (« Legio node is stopped ») sans rien écrire. L'arrêt attend ces réponses au plus un
`callTimeout`. `UnknownOutcomeException` reste possible si un membre est figé pendant l'arrêt, si une
opération dure plus que `callTimeout` ou si le membre qui part ne prend pas en charge cet arrêt propre.
Lors d’une mise à jour progressive, cette dernière limite subsiste jusqu’au remplacement du dernier
membre concerné. Une écriture à niveau `QUORUM` ou `ALL` peut toujours lever `NotEnoughCopiesException` tant que la copie
partie n'est pas remplacée.

**Valeurs comparées par `equals`.** `replace(k, ancienne, nouvelle)` et `remove(k, v)` comparent
d'abord les octets sérialisés sur le primaire ; s'ils diffèrent, le primaire rend la valeur qu'il a
trouvée, comparée par `equals` dans la JVM, puis remplacée seulement si l'entrée garde ces octets. Une
valeur dont la sérialisation n'est pas unique (un `HashSet` dans un objet `Serializable`, un
ensemble dans un autre ordre) se compare donc comme en Java, et `compute` et `merge` se terminent.
Une valeur différente donne `false` sans aller-retour de plus.

Les envois manqués sont rejoués depuis la mémoire du primaire. Si le primaire tombe avant
la réplication, `ONE` peut perdre une écriture. Les seuils ne remplacent pas un consensus.
Essayez `./gradlew demo -Pdemo=consistency`.

### Parcours et écritures en lot

```java
MapPage<Map.Entry<String, Order>> page = orders.page(null, 500);   // 500 entrées au plus
while (page.hasNext()) {
    page = orders.page(page.next(), 500);                          // la suite, d'où l'on s'était arrêté
}
for (Order o : orders.values()) { … }                              // même lecture, page par page
orders.putAll(nouvelles);                                          // une requête par membre (≈ 1 Mio par envoi)
```

- **Par pages.** `entrySet()`, `keySet()`, `values()` et leurs itérateurs lisent la map page par
  page pendant qu'on les parcourt : 100 entrées d'abord, puis quatre fois plus à chaque page,
  jusqu'à 10 000. `page(curseur, limite)` donne une page à la fois et le curseur de la suivante
  (`next()`, `null` à la fin), un texte opaque à repasser tel quel, même à un autre membre ou par
  HTTP. Une page peut compter moins d'entrées que la limite et avoir une suite (elle s'arrête avant
  une partition pas encore lisible) : seul `next() == null` marque la fin. Seule la page en cours
  est en mémoire dans la JVM, et chaque membre en envoie au plus une.
  L'ordre est celui des partitions, puis des octets des clés, pas celui des clés. Une entrée
  présente du début à la fin du parcours est lue exactement une fois, même si des partitions
  changent de membre entre deux pages ; une entrée écrite ou supprimée pendant le parcours peut
  l'être ou non. `size()` d'une vue est `size()` de la map. `describePage(curseur, limite, filtre)`
  fait de même avec le rendu texte des consoles et ne garde que les entrées que le filtre accepte.
- **`putAll`** regroupe les entrées par partition et par membre : une requête par membre et
  par envoi d'environ 1 Mio de clés et de valeurs, au lieu d'une par clé. Chaque clé est écrite comme par
  `set` : atomique à elle seule, pas l'ensemble de l'appel, et sans lire l'ancienne valeur. Comme
  `set`, une réponse perdue fait renvoyer le lot sans niveau explicite : une clé déjà écrite par la
  première tentative n'est pas réécrite (pas de second événement), et une tentative en retard
  n'écrase pas une écriture plus récente, y compris après un changement de primaire. Une clé
  dont le résultat est incertain (mêmes cas que `set`) fait lever `UnknownOutcomeException` pour
  le lot. Avec un niveau (`withConsistency`), cette exception intervient dès qu'une réponse est
  perdue. Une partie des entrées a pu être écrite.

### Expiration, taille maximale et statistiques

Chaque map peut avoir ses réglages (`MapConfig`), donnés par code et identiques sur tous les nœuds :

```java
LegioConfig config = LegioConfig.builder()
        .map("sessions", MapConfig.builder().maxIdle(Duration.ofMinutes(30)).build())
        .map("cache-*", MapConfig.builder()                  // toute map dont le nom commence par cache-
                .timeToLive(Duration.ofMinutes(5))
                .maxSize(100_000)
                .evictionPolicy(EvictionPolicy.LFU)
                .build())
        .build();

LegioMap<String, Token> tokens = legio.memberMap("tokens");
tokens.put("t-1", token, Duration.ofSeconds(30));       // TTL de cette entrée
tokens.set("t-2", token, Duration.ofSeconds(30));       // idem, sans renvoyer l'ancienne valeur
tokens.putIfAbsent("t-3", token, Duration.ofMinutes(1));
MapStats stats = tokens.stats();                          // somme sur le cluster ; localStats() : ce nœud
```

| Réglage | Défaut | Rôle |
|---|---|---|
| `timeToLive` | `0` (jamais) | Durée de vie d'une entrée écrite sans TTL. Chaque écriture sans TTL repart de ce délai |
| `maxIdle` | `0` (jamais) | Une entrée ni lue ni écrite pendant ce délai expire |
| `maxSize` | `0` (sans limite) | Entrées gardées comme primaire par chaque membre de données |
| `evictionPolicy` | `LRU` | Entrée évincée au-delà de `maxSize` : `LRU`, `LFU` ou votre `EvictionPolicy` |
| `storage` | `HEAP` | `OFF_HEAP` : entrées en mémoire native, hors du tas (module `legio-offheap` ; voir [Stockage hors tas](#stockage-hors-tas)) |
| `encrypted` | `false` | Chiffre la map dans la JVM qui écrit (voir [Chiffrement](#chiffrement)) |
| `encryptKeys` | `true` | Map chiffrée : stocke le HMAC des clés au lieu des clés ; `false` les laisse en clair |
| `store` | aucun | Stockage externe derrière la map (`MapStoreConfig`, voir [Map devant une base de données](#map-devant-une-base-de-données)) |
| `index(attribut, type)` | aucun | Index local d'un attribut des valeurs, `HASH` (égalité) ou `SORTED` (égalité et intervalles), pour les [requêtes](#requêtes) ; refusé sur une map chiffrée |
| `nearCache(NearCacheConfig)` | aucun | Cache local des entrées lues, dans la JVM qui lit (voir [Near cache](#near-cache)) |
| `minClusterSize` | `0` (sans protection) | Membres de données qu'un membre doit voir pour servir les opérations protégées de la map ([protection split brain](#protection-split-brain)) |
| `quorumOn` | `WRITES` | Opérations protégées par `minClusterSize` : `WRITES`, `READS` ou `READS_AND_WRITES` |
| `conflictResolver` | `latestWins()` | Règle qui départage deux copies divergentes d'une entrée : `ConflictResolver.highest(ordre)`, `merging(fusion)` ou la vôtre ([conflits entre copies](#conflits-entre-copies)) ; refusé sur une map chiffrée |

Un nom de map peut finir par `*` (`"cache-*"`, `"*"` pour toutes) ; le nom exact l'emporte, puis le
motif le plus long. `put(k, v, Duration.ZERO)` écrit une entrée qui n'expire jamais, quel que soit
le TTL de la map. Les motifs ne s'appliquent pas aux maps réservées de Legio (nom commençant
par `__legio`, comme celles des fichiers) : un `"*"` avec TTL ou taille maximale n'efface pas de
fichiers.

- **TTL** : l'instant d'expiration est fixé par le primaire à l'écriture et copié avec l'entrée ;
  primaire et copies sont d'accord, y compris après la panne du primaire. Gardez les horloges
  synchronisées (NTP) bien en deçà du plus petit TTL utilisé.
- **Inactivité** : les lectures sont suivies par le primaire de la clé. Après une reprise (panne,
  départ), le nouveau primaire compte l'inactivité à partir de sa reprise : une entrée inactive peut
  alors vivre jusqu'à `maxIdle` de plus, jamais de moins.
- Une entrée expirée est invisible tout de suite pour toutes les opérations (`get`, `size`,
  `putIfAbsent`…) ; une purge de fond la retire ensuite, au rythme de 10 000 entrées par seconde et
  par membre au plus (quelques secondes pour une petite map). Elle saute les maps qui respectent
  leur limite de taille et n’ont ni durée de vie ni suppression récente.
- **Éviction** : approximative, comme Redis ou Hazelcast. Le primaire tire 15 entrées au hasard et
  évince celle que désigne la politique. La limite est tenue par partition (`maxSize` divisé par le
  nombre de partitions primaires du membre, avec un minimum d’une entrée par partition).
  Après une migration, un membre peut dépasser temporairement sa limite. La purge de fond
  applique progressivement la même politique d’éviction, même sans nouvelle écriture.
  Choisissez `maxSize` bien plus grand que le nombre de partitions (271). Réservez l’éviction aux
  caches. Si une copie de secours manque l’avis d’éviction pendant une coupure réseau, elle peut
  encore détenir la valeur. À la reconnexion, la comparaison des copies peut réintroduire cette
  valeur sur le primaire, même sans nouvelle écriture de l’application.
- **Statistiques** (`MapStats`) : entrées (primaires et copies), mémoire estimée, lectures trouvées
  ou non, écritures, suppressions, expirations, évictions, traitements (entry processors),
  événements envoyés aux écouteurs, écouteurs enregistrés. Les compteurs sont tenus par le primaire
  qui exécute l'opération, depuis le démarrage du nœud.

### Écritures vérifiées par type

Une map partagée par plusieurs applications ou langages peut contenir, pour une même clé, une
valeur d'un autre type que celui que l'appelant manipule. `putChecked`, `replaceChecked` et
`removeChecked` n'écrivent que si la valeur en place est du type donné :

```java
LegioMap<String, String> labels = legio.memberMap("labels");
labels.putChecked("k", "texte", String.class);                       // ClassCastException si "k" vaut 42
labels.putChecked("k", "texte", String.class, Duration.ofMinutes(5)); // avec TTL, jamais null
labels.replaceChecked("k", "autre", String.class);                   // null si la clé est absente
labels.removeChecked("k", String.class);
```

- **Atomicité.** La valeur est lue sur le primaire (jamais dans le [near cache](#near-cache)),
  vérifiée dans la JVM, puis l'écriture n'est appliquée que si l'entrée contient encore exactement
  les octets vérifiés. Si une autre écriture passe entre les deux, la nouvelle valeur est vérifiée à
  son tour, au plus 100 fois ; au-delà, `LegioException` et rien n'est écrit.
- **Refus.** `ClassCastException`, sans rien écrire, quand la valeur en place est d'un autre type
  ou ne peut pas être lue dans cette JVM (classe absente, sérialisation Java désactivée).
- **Coût.** Un aller-retour de plus qu'un `put` pour modifier une valeur existante.
- `ReplicatedMap` a `putChecked` et `removeChecked`, vérifiés sur la copie locale.

Les routes texte du serveur (`/maps`, `/map-ops`, `/replicated`) et les consoles s'en servent avec
`String.class` (voir [`legio-server`](legio-server/README.md)).

### Map devant une base de données

Une map peut être adossée à un stockage externe (base de données, service) par deux interfaces de
`io.fginc.legio.spi`, sans dépendance : `MapLoader<K, V>` (`load`, `loadAll`, `loadAllKeys`) pour lire
ce que la map n'a pas, et `MapStore<K, V>` (`store`, `delete`, `storeAll`, `deleteAll`) pour y
renvoyer les écritures. La démo `mapstore` en donne une implémentation JDBC (`JdbcMapStore`) sur H2.

```java
LegioConfig config = LegioConfig.builder()
        .map("accounts", MapConfig.builder()
                .store(MapStoreConfig.builder(new AccountsTable(dataSource)).build())   // write-through
                .build())
        .map("visits", MapConfig.builder()
                .store(MapStoreConfig.builder(new VisitsTable(dataSource))
                        .writeDelay(Duration.ofSeconds(2))                              // write-behind
                        .writeBatchSize(500)
                        .build())
                .build())
        .build();
accounts.get("alice");      // absente de la mémoire : chargée depuis la table sur son primaire
accounts.loadAll();         // charge toutes les clés de loadAllKeys(), par lots, sur leurs primaires
```

| Réglage (`MapStoreConfig`) | Défaut | Rôle |
|---|---|---|
| `builder(impl)` | — | Un `MapLoader` (lecture seule) ou un `MapStore` (écritures aussi), présent sur chaque membre de données |
| `writeDelay` | `0` | `0` : écriture immédiate (write-through) ; positif : écriture différée (write-behind) d'au moins ce délai |
| `writeBatchSize` | `500` | Entrées au plus par appel `storeAll` / `deleteAll` en écriture différée |

- **Où.** Le stockage est appelé par le **primaire** de la clé, jamais par la JVM qui appelle : sa
  classe doit être sur chaque membre de données, avec la même configuration. Il reçoit les clés et
  valeurs de l'application (une clé d'affinité telle quelle).
- **Lecture à la demande (read-through).** Une opération qui ne trouve pas de valeur vivante en
  mémoire (jamais lue, supprimée, expirée, évincée) et qui a besoin de la valeur courante (toutes
  sauf `set`) appelle `load` hors du verrou de partition, puis garde la valeur comme une entrée
  (TTL de la map), copiée aux sauvegardes, sans événement et sans la réécrire dans le stockage. Si
  la mémoire a changé pendant le chargement, il recommence. Une absence n'est pas retenue : relire
  une clé inexistante rappelle `load`. Un lot (`executeOnKeys`, `loadAll`) charge ses clés
  manquantes d'un seul `loadAll` par partition. Un échec du chargement fait échouer l'opération.
  Si la clé et la valeur chargée dépassent ensemble la limite de taille d'une entrée, la map
  refuse le chargement et ne conserve pas cette valeur.
- **Écriture immédiate (write-through, `writeDelay` à 0).** Le primaire appelle `store` ou `delete`
  sous le verrou de partition, après avoir vérifié la taille de l'entrée et avant tout changement en
  mémoire. Une entrée trop grande est donc refusée sans modifier le stockage externe. Si
  le stockage lève une exception, la map ne change pas, aucun événement ne part, l'appel échoue
  avec le message du stockage et n'est pas rejoué. Une écriture acquittée a donc atteint le
  stockage. Toute opération de la partition attend l’appel. Gardez un stockage rapide ou
  choisissez l’écriture différée.

  **Une écriture refusée faute de place peut déjà être en base.** Si `store` réussit puis que le
  primaire ne peut pas conserver la nouvelle entrée en mémoire, l’appel échoue et la base conserve
  la valeur écrite. Une panne après `store` peut aussi laisser la base en avance. Une fois la place
  disponible, une lecture qui ne trouve pas la clé en mémoire peut charger cette valeur. Vérifiez
  donc la base avant de réessayer une opération qui dépend de la valeur précédente.
- **Écriture différée (write-behind).** L'écriture se termine en mémoire tout de suite et la clé
  entre dans la file de sa partition avec sa nouvelle valeur ; une écriture suivante de la même
  clé remplace la valeur en attente et garde sa place (regroupement). Chaque membre stocke les clés
  dont il est primaire au moins `writeDelay` après leur première écriture en attente, les plus
  anciennes d'abord, par lots de `writeBatchSize`. Un lot en échec reste en file et repart après
  `writeDelay`, doublé à chaque échec jusqu'à une minute. Une clé ayant une écriture en attente
  n'est jamais chargée : sa valeur en attente est la valeur courante.
- **Garanties de l'écriture différée.** La file est une map ordinaire,
  `__legio.mapstore/<map>`, de mêmes clés : elle est écrite sous le même verrou que la valeur,
  copiée aux sauvegardes avec chaque écriture, déplacée par les migrations et comparée par
  l'anti-entropie. Une écriture en attente survit donc à ce qui fait survivre la valeur elle-même
  (panne du primaire, départ, rééquilibrage). **Au moins une fois** (un lot rejoué, ou réécrit par
  un nouveau primaire après une panne, peut arriver deux fois : `store` doit être un upsert,
  `delete` d'une clé absente sans effet) et **dans l'ordre par clé** ; le stockage finit avec la
  dernière valeur de chaque clé. Un arrêt propre attend la fin d'un lot en cours (au plus
  `operationTimeout`) puis stocke toute la file de ses partitions. Un lot qui aboutit après que sa
  partition a changé de primaire (rééquilibrage) a pu arriver après la valeur plus récente écrite
  par le nouveau primaire : le membre demande alors au primaire du moment de remettre en file la
  valeur courante de ces clés, que le stockage reçoit de nouveau. Une map
  protégée par `minClusterSize` garde sa file sur un membre sans quorum ([protection split
  brain](#protection-split-brain)). Chaque membre tient en mémoire, par partition servie, l'ordre
  des échéances de la file : un passage (toutes les 100 ms) ne lit que les clés dues, pas les
  marqueurs des clés déjà stockées. Limites :
  un appel encore en cours sur un membre **tombé** peut arriver après la nouvelle écriture du
  primaire suivant ; la console montre la file (`__legio.mapstore/<map>`, une entrée par clé en
  attente).
- **Expiration, éviction, `clear()`** ne retirent que la mémoire, jamais du stockage ; un accès
  suivant recharge la clé.
- **Traitements, écouteurs.** Un traitement (`executeOnKey`) voit la valeur chargée et son écriture
  part au stockage comme un `put`. Les écouteurs reçoivent les écritures, pas les chargements.
- **Map chiffrée.** Les membres n'ont pas les clés de chiffrement : le stockage reçoit les octets
  stockés, `byte[]` pour la clé (HMAC, ou clé sérialisée si les clés restent en clair) et `byte[]`
  pour la valeur scellée, et doit rendre exactement ces octets. La base ne voit jamais de clair.
  Mettez `encrypted(true)` dans la `MapConfig` de cette map sur chaque membre de données.

### Maps persistantes

Pour un membre embarqué, ajoutez [`io.fginc.legio:legio-persistence`](legio-persistence/README.md)
sur chaque membre de données. Le serveur et la console l’incluent déjà.

Sur un système de fichiers POSIX, Legio crée les nouveaux répertoires de stockage avec les droits
`0700` et leurs fichiers avec les droits `0600`, sous réserve des restrictions du système.
Cela couvre les journaux et instantanés des maps et de Raft, les blocs et les sauvegardes, les
fichiers de shuffle des datasets qui débordent sur disque, et l'identité du nœud (`node.id`, son
verrou et leur dossier). Les fichiers que vous demandez d'écrire (`FileStreamSink`, sinks CSV et
Parquet, téléchargements) gardent les droits habituels, selon l'umask.
Les chemins existants gardent leurs permissions. Lors d’une mise à jour, vérifiez leurs droits
et utilisez le même compte pour accéder aux données ou transférez-en la propriété.

Une map persistante survit à l'arrêt de ses nœuds, même brutal (`kill -9`, coupure de courant). Le
choix se fait map par map, sur chaque membre de données :

```java
LegioConfig.builder()
        .persistentMaps("orders", "audit-*")                    // LEGIO_PERSISTENT_MAPS
        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)    // LEGIO_PERSISTENCE_SYNC
        .mapConfig("invoices", MapConfig.builder().persistent(true).build())
        .build();
```

Chaque membre de données écrit les copies qu'il détient (primaires et secours) dans
`<data dir>/maps` : un journal par partition, où chaque changement est ajouté (avec une somme de
contrôle CRC32C) avant d'être appliqué en mémoire, puis un instantané de la partition quand le
journal dépasse `persistenceLogBytes` ; l'instantané remplace les journaux qu'il couvre. Si un
instantané ne peut pas être écrit (disque plein), le suivant de la partition attend 1 s, puis deux
fois plus après chaque échec, jusqu'à 1 min. Au
démarrage, le nœud relit instantanés et journaux avant de rejoindre le cluster.

- **Garanties selon `persistenceSync`.** `always` : une écriture confirmée est sur le disque de
  chacune de ses copies ; une coupure de courant n'en perd aucune. `interval` (défaut) : le système
  reçoit l'écriture aussitôt, sauf pendant le `fsync` périodique du journal de sa partition, où
  elle attend en mémoire pour ne pas bloquer l'écrivain et part dès la fin du `fsync` ; un
  `kill -9` ne perd donc que les écritures faites pendant ce `fsync` (quelques millisecondes). Une
  coupure de courant peut perdre les écritures des derniers `persistenceSyncInterval` (100 ms) plus
  la durée d'un `fsync`. `none` : seul le système décide ; une coupure de courant peut tout perdre
  depuis le dernier instantané, jamais l'instantané lui-même (il est synchronisé avant que ses
  journaux soient supprimés).
- **Disque en panne.** Si un `fsync` échoue, le membre ne fait plus confiance à ses journaux : il
  refuse toute écriture des maps persistantes (erreur `Refused` qui cite la cause) jusqu'à son
  redémarrage, et le journalise en `ERROR`. Les lectures continuent. Une écriture refusée ainsi
  ne revient pas au redémarrage. Le bilan de redondance porte sur des partitions entières.
  Tant que le membre refuse ces écritures, ses copies ne comptent plus comme actives
  dans `clusterInfo()`, même si le disque a retrouvé de la place. Les partitions concernées
  maintiennent le cluster en `AT_RISK`. La première erreur de synchronisation conserve sa
  trace. Si les refus continuent, le journal émet au plus un rappel par minute.
  Vérifiez le disque, redémarrez le membre concerné et attendez le retour à `SAFE`
  avant d’arrêter le suivant.
- **Fin de journal coupée, octets abîmés.** Un enregistrement coupé à la fin d'un journal (coupure
  pendant l'écriture) est ignoré. Un enregistrement abîmé ailleurs arrête la relecture de sa
  partition à cet endroit. Le membre signale les partitions touchées. Le stockage tente de
  déplacer le journal endommagé et les suivants dans `maps/corrupt/`. Si le déplacement échoue,
  il tente de supprimer le fichier. Consultez les avertissements pour connaître le chemin de
  chaque fichier déplacé, les suppressions réussies et les échecs des deux opérations.
  Si le nettoyage reste impossible, le démarrage peut échouer. Après la reprise, les autres
  copies disponibles complètent les données au rattrapage.
- **Redémarrage d'un nœud.** Le membre enregistre sur disque son premier signe de vie avant
  de servir des écritures, même si le processus s'arrête avant la première mise à jour périodique.
  Au redémarrage, il retrouve ses copies et rattrape les autres membres (la dernière
  écriture gagne). Si le cluster a tourné sans lui plus longtemps que `tombstoneTtl` (10 min par
  défaut), il jette ses données comme pour les [blocs sur disque](#blocs-sur-disque) : les
  suppressions faites pendant son absence pourraient être oubliées des autres, et ses entrées
  reviendraient. Tant qu'il n'a pas décidé, il ne donne ni ne reçoit aucune copie. `clear()` d'une
  map persistante laisse une marque de suppression par entrée, comme `remove` : un membre absent
  pendant le `clear()` et revenu dans le délai ne fait pas revenir les entrées.
- **Arrêt de tout le cluster.** Chaque membre note sur disque les membres de données avec qui il
  tourne (sa « ligne de base » ; un membre mort y reste une minute, un départ propre en sort tout
  de suite). Au redémarrage, quelle que soit la durée de l'arrêt, il attend ces membres sans
  occuper de partition : tant qu'aucun n'est revenu, aucune map n'est servie, et les maps
  persistantes ne le sont qu'une fois tous revenus. Chaque copie tire alors celles de tous les
  membres, propriétaires ou non, avant la première lecture : une lecture ne rend jamais une version
  plus ancienne qu'une écriture confirmée, même si le premier membre revenu est celui qui s'était
  arrêté le premier. Un membre dont les données ont plus de `tombstoneTtl` de retard sur le plus
  récent des autres les jette, que ceux-ci attendent encore ou soient déjà prêts à servir. Pendant `tombstoneTtl` après la reprise, les marques de suppression
  des maps persistantes ne sont pas purgées, le temps que toutes les copies se rejoignent.
- **Machine remplacée.** Après un arrêt de tout le cluster, un membre au répertoire de données vide
  peut démarrer avec les autres. Donnez-lui le même `nodeId` que l'ancien, sinon les autres attendent
  l'ancien jusqu'à `persistenceRecoveryTimeout`. Il cesse de servir les maps persistantes dès qu'il
  voit un membre qui relit ses données, puis en reçoit les copies. Démarré seul, il ne peut pas savoir
  que d'autres ont des données : il sert des maps vides. N'ouvrez donc pas l'application tant que les
  autres ne sont pas là, et démarrez-les dans les cinq minutes. Les horloges des machines doivent être
  à l'heure.
- **Membres absents.** Après `persistenceRecoveryTimeout` (5 min, `LEGIO_PERSISTENCE_RECOVERY_TIMEOUT_MS`),
  les présents servent sans les absents. Les partitions dont toutes les copies étaient sur des
  absents, ou sur des machines revenues avec un disque vide, sont perdues. Tous les membres les
  refusent alors : leurs opérations échouent avec un message qui nomme ceux qui les détenaient. Le
  refus survit au redémarrage des membres. Il cesse seul dès qu'un de ces détenteurs revient avec son
  disque : il garde ses copies, même anciennes, et les autres les reprennent avant de servir ces
  partitions. Sinon un opérateur accepte la perte, sur n'importe quel membre qui garde des maps
  persistantes : `legio.acceptDataLoss()` ou `POST /cluster/persistence/accept-loss` ; elles
  repartent vides. Une sauvegarde est refusée tant qu'il reste des partitions perdues. `legio.persistence()` et `GET /cluster/persistence` donnent l'étape (`RECOVERING`,
  `WAITING`, `SERVING`), les membres attendus, les partitions perdues et l'échéance.
- **Sauvegarde et restauration.** En mode embarqué, ajoutez [`legio-backup`](legio-backup/README.md)
  au membre qui lance l’opération. Le serveur et la console l’incluent déjà.
  `legio.backupMaps(dir)` écrit une copie cohérente de toutes les
  maps persistantes du cluster dans un dossier neuf ou vide du membre qui l'appelle : le cluster
  passe `PASSIVE` le temps de la copie (les écritures sont refusées), puis revient à son état ; la
  sauvegarde contient toutes les écritures confirmées avant elle et aucune après. Si le membre qui
  sauvegarde meurt, quitte le cluster ou redémarre pendant la copie, les autres membres remettent
  le cluster dans son état d'avant. Une seule sauvegarde à la fois : une seconde, lancée depuis un
  autre membre, est refusée. Les files d'écriture différée (`MapStore` en write-behind) ne sont ni
  sauvegardées ni restaurées : une écriture encore en attente au moment de la sauvegarde est dans
  la map sauvegardée, mais une restauration ne la renvoie pas à la base externe. Un fichier par
  partition (enregistrements vérifiés par CRC32C), puis un manifeste écrit en dernier.
  Si un primaire est encore en cours de synchronisation ou que sa copie est incomplète,
  la sauvegarde échoue sans publier de manifeste. Attendez la fin de la migration et recommencez
  dans un dossier vide.
  La restauration contrôle tous les fichiers avant la première écriture. Gardez le dossier intact
  pendant les deux lectures. Une panne pendant la seconde lecture ou l'envoi peut laisser des
  données partiellement restaurées. Le message indique les partitions confirmées et celles qui ont
  pu être appliquées. Après correction de la cause, relancez la restauration.
  `legio.restoreMaps(dir)` fusionne la sauvegarde dans un cluster de même nombre de partitions,
  comme une migration : dans un cluster vide, les maps redeviennent ce que la sauvegarde contient ;
  dans un cluster qui tourne, une entrée écrite depuis garde sa version plus récente, et une entrée
  supprimée depuis (`remove`, `clear()`) reste supprimée tant que sa marque de suppression est
  gardée, soit `tombstoneTtl`. Au-delà, la marque est purgée et la restauration ramène la version
  de la sauvegarde. Pour retrouver exactement une sauvegarde, restaurez dans un cluster neuf.
  Avant toute écriture, la restauration vérifie que chaque map du manifeste est persistante sur
  la cible. Une seule map incompatible fait échouer toute la restauration. Pour importer
  volontairement ces maps en mémoire seule, utilisez en Java
  `legio.restoreMaps(dir, RestoreMode.ALLOW_VOLATILE_MAPS)`. Ces maps seront perdues après un
  redémarrage complet et exclues de la prochaine sauvegarde.
  Par nom, sous `LEGIO_BACKUP_DIR` : `legio.backupMaps("nightly")`, `POST
  /cluster/persistence/backup?name=nightly` (nom par défaut `backup-<heure UTC>`), `POST
  /cluster/persistence/restore?name=nightly`, `legio backup nightly`, `legio restore nightly` ;
  dans la console, `backup <dossier>` et `restore <dossier>`. Une map chiffrée est sauvegardée
  scellée : la restaurer demande les mêmes clés.
- **Suivi.** `GET /cluster/persistence` et la commande `persistence` de la console donnent aussi le
  journal du membre : octets de journal et d'instantanés, `fsync` (nombre, durée totale et plus
  longue), instantanés écrits et date du dernier, entrées relues au démarrage et durée. `/metrics`
  les expose en `legio_persistence_*` (`phase`, `lost_partitions`, `log_bytes`, `snapshot_bytes`,
  `syncs_total`, `sync_seconds_total`, `sync_max_seconds`, `snapshots_total`,
  `last_snapshot_timestamp_seconds`, `recovery_seconds`).
- **Règles de conflit.** Les copies se rejoignent par les mêmes fusions que les migrations : une map
  qui a son [`ConflictResolver`](#conflits-entre-copies) le voit appelé sur les versions concurrentes.
- **Expiration, éviction.** Une entrée garde son heure d'expiration absolue ; `maxIdle` repart du
  redémarrage (les lectures ne sont pas journalisées). Le journal local enregistre les expirations
  et les évictions. Le membre qui a enregistré une éviction écarte la clé à la relecture du journal.
  Une autre copie qui a manqué l’éviction peut encore la réintroduire après une coupure réseau.
- **Index, écouteurs, near cache.** Les index sont reconstruits à la première requête ; la relecture
  ne déclenche aucun écouteur.
- **Map devant une base, map chiffrée.** La file d'écriture différée d'une map persistante
  (`__legio.mapstore/<map>`) est persistante avec elle. Une map chiffrée est écrite scellée : le
  disque ne voit jamais de clair.
- **Maps internes.** Les motifs ne désignent jamais les maps `__legio.*` ; les métadonnées des
  fichiers restent donc en mémoire.

Mesures sur un Apple M4 Pro (3 nœuds dans une JVM, une copie de secours, valeurs de 100 octets) :

| `persistenceSync` | 1 client | 16 clients |
|---|---|---|
| map non persistante | 7 200 écritures/s | 70 700/s |
| `none` | 6 000/s | 62 700/s |
| `interval` | 1 000/s, p99 18 ms | 50 700/s, p99 0,5 ms |
| `always` | 92/s, p50 9 ms | 275/s, p50 51 ms |

Sur macOS, `fsync` vide aussi le cache du disque (`F_FULLFSYNC`, 4 à 12 ms) et bloque les écritures
du même fichier pendant ce temps. En `interval`, les écritures d'une partition dont le journal est
en cours de `fsync` attendent donc en mémoire au lieu de bloquer (la ligne `interval` du tableau
date d'avant) : au niveau du journal seul (un membre, 271 partitions, valeurs de 100 octets,
machine partagée chargée), `interval` passe de 2 900 à 8 900 écritures/s à 31 000 à 36 000 pour un
client, et de 36 000 à 57 000 à 126 000 à 345 000 pour 16, autant ou plus que `none`. Relecture au démarrage : un million d'entrées (154 Mo) en 1 s.

### Stockage hors tas

Le module [`legio-offheap`](legio-offheap/README.md) (API Foreign Function & Memory)
garde les entrées des maps choisies en mémoire native : le ramasse-miettes ne les voit plus, et un
membre tient des gigaoctets d’entrées avec un petit tas. Ajoutez le module (`io.fginc.legio:legio-offheap`,
déjà dans `legio-server` et son image), puis nommez les maps, map par map :

```java
LegioConfig.builder()
        .map("sessions", MapConfig.builder()
                .storage(MapConfig.Storage.OFF_HEAP)       // hors tas
                .maxSize(5_000_000)                        // évince à la limite au lieu de refuser
                .build())
        .offHeapMaps("cache-*")                            // LEGIO_OFFHEAP_MAPS
        .offHeapMaxBytes(4L << 30)                         // LEGIO_OFFHEAP_MAX_BYTES : 4 Gio par membre
        .build();
```

Les autres maps restent dans le tas. Le cœur trouve le store par `ServiceLoader` ; sans le module, un
nœud à qui l’on demande des maps hors tas refuse de démarrer en disant ce qui manque.
Donnez le même réglage à tous les membres de données. Les lectures copient la valeur dans le tas,
comme d’habitude ; une map hors tas peut aussi être [persistante](#maps-persistantes).

**Limite.** `LEGIO_OFFHEAP_MAX_BYTES` borne la mémoire native de ces maps sur un membre (copies
primaires et de secours). **Par défaut il n’y a pas de limite** : cette mémoire n’est pas dans le tas,
`-Xmx` ne la borne pas, et seule la mémoire de la machine ou du conteneur l’arrête (le processus est
alors tué). Réglez-la, et laissez-lui la place à côté du tas (dans Kubernetes, voir
`offHeap.maxBytes` du [chart](charts/legio/README.md#maps-hors-tas)). Passé 7/8 de la limite, chaque
écriture dans une map qui a un `maxSize` évince deux entrées de sa partition ; à la limite, elle
évince dans sa partition jusqu’à trouver la place. Une map sans `maxSize` refuse alors l’écriture
(`LegioException` : « Off-heap store full … give *map* a maxSize … or raise LEGIO_OFFHEAP_MAX_BYTES ») ;
un retrait passe toujours. `ClusterInfo` (table `OFF-HEAP`), `/info`, la console web (carte « Hors tas »)
et les métriques `legio_offheap_used_bytes`, `legio_offheap_reserved_bytes`, `legio_offheap_max_bytes`
montrent la mémoire de chaque membre. Démo : `./gradlew :legio-examples:run -Pdemo=offheap`.

**Persistance et refus.** Quand une map hors tas est persistante, le membre réserve la place
avant de journaliser la nouvelle valeur. Une tentative refusée faute de place n’est donc pas
rejouée au redémarrage. Si le membre doit évincer une entrée avant de réessayer, l’éviction est
journalisée avant la nouvelle valeur. Le [MapStore en écriture directe](#map-devant-une-base-de-données)
écrit toujours dans la base avant le stockage local.

**Reprise d’un ancien journal.** Les versions qui journalisaient avant de réserver la mémoire
ont pu enregistrer une valeur refusée sans la distinguer d’une écriture acceptée. La mise à jour
ne peut pas identifier ces enregistrements a posteriori. Si un membre a refusé une écriture hors
tas sur une map persistante, avant de le remettre en service, procédez ainsi.

1. Membre arrêté, conservez une copie complète de son répertoire de données et de son répertoire
   de persistance si celui-ci est distinct.
2. Contrôlez les clés concernées sur une copie isolée du cluster et de ses clients, à partir des
   écritures confirmées par l’application. Relever la limite peut permettre le démarrage tout en
   rendant visible une valeur refusée.
3. En cas d’écart, restaurez une [sauvegarde](#maps-persistantes) vérifiée dans un cluster vide du
   même nombre de partitions. Une restauration par fusion peut conserver une valeur rejetée de
   version plus récente. Rejouez les écritures confirmées depuis cette sauvegarde. Sans source
   fiable, gardez le membre isolé pour réconciliation. Ne tronquez pas le journal, qui peut aussi
   contenir des écritures valides ultérieures.

Mesuré sur 10 millions d’entrées (valeurs de 128 octets) : 4 Mio de tas au lieu de 3 Go, 235 octets
par entrée au lieu de 319, et en 30 s de lectures et d’écritures des pauses de 12 ms au plus
(0,1 s au total) au lieu de 300 ms (3 s au total), pour un débit du même ordre. Le nœud rend la
mémoire à son arrêt. `OffHeapPartitionStore` reste utilisable seul, comme `partitionStore` de toutes
les maps d’un nœud.

### Traitements sur le primaire (entry processors)

Un `EntryProcessor` est du code envoyé au primaire de la clé, qui lit et modifie l'entrée sur place,
sous le verrou de sa partition : une lecture-modification-écriture atomique en un seul aller-retour,
sans boucle de compare-and-set ni valeur qui fait l'aller et le retour.

```java
LegioMap<String, Integer> stock = legio.memberMap("stock");
int left = stock.executeOnKey("apples", entry -> {
    int n = entry.exists() ? entry.value() : 0;
    if (n == 0) throw new IllegalStateException("plus de pommes");  // rien n'est écrit, l'exception revient ici
    entry.setValue(n - 1);                                          // gardé au retour, puis copié aux sauvegardes
    return n - 1;                                                   // renvoyé à l'appelant
});
Map<String, Integer> some = stock.executeOnKeys(Set.of("pears", "plums"), processor);  // une requête par membre
Map<String, Integer> all = stock.executeOnEntries(processor);                          // chaque entrée, sur son primaire
```

- **Où.** Sur le primaire, verrou de partition tenu : aucune autre écriture de la partition ne passe
  entre la lecture et l'écriture. Gardez le traitement court ; il ne doit ni attendre ni appeler le
  cluster (pas d'opération de map dedans). Les sauvegardes reçoivent la **valeur écrite**, avec
  l'époque du primaire, jamais le traitement. Le niveau de cohérence de la map (`withConsistency`)
  s'applique comme pour un `put` : `QUORUM` et `ALL` réconcilient les copies avant le traitement et
  attendent leurs accusés après.
- **Code.** Comme une tâche (`Mandatum`) : sérialisation Java, variables capturées comprises. Le
  primaire désérialise le traitement, la clé et la valeur : leurs classes doivent être sur son
  classpath, ou venir d'une application déployée (`legio.applications().processor("billing-v1", p)`).
  Un processeur déployé exige `legio-compute` sur chaque primaire potentiel.
  Le résultat revient par le sérialiseur configuré.
- **Échecs.** Une exception du traitement n'écrit rien et est relancée chez l'appelant (une
  exception vérifiée enveloppée dans une `LegioException`). `executeOnKey` exécute le traitement au
  plus une fois : si sa réponse se perd (primaire tombé après l'avoir appliqué, ou muet pendant
  `callTimeout`), l'appelant lève une `UnknownOutcomeException` au lieu de le relancer.
  `executeOnKeys` et `executeOnEntries` non plus : chaque membre traite sa part pendant au plus un
  quart de `callTimeout`, rend ce qui est fait et la suite repart aussitôt, à partir de la clé où
  il s'est arrêté (un lot de plusieurs millions d'entrées ne fait donc pas expirer l'appel). Un
  membre qui a reçu sa part et ne répond pas fait lever une `UnknownOutcomeException` ; seule une
  part qui n'a pas pu partir est renvoyée.
- **Plusieurs clés.** `executeOnKeys` traite chaque clé, présente ou non, atomiquement pour elle
  seule ; `executeOnEntries` visite chaque partition une fois sur son primaire du moment (une entrée
  supprimée avant son tour est sautée, une entrée ajoutée pendant le parcours peut l'être ou non). Les
  résultats `null` ne sont pas dans la map rendue. Si le traitement échoue sur certaines clés, les
  autres gardent leurs changements et la méthode lève une `LegioException` (première cause, les
  suivantes en `suppressed`).
- **Map chiffrée** : refusé avant tout envoi, les membres n'ont pas la clé.
- `MapStats.processorRuns()` compte les traitements exécutés par chaque primaire (console web :
  carte « Traitements »).

### Clés d'affinité

Une clé tombe dans la partition que donnent ses octets, la même dans toutes les maps. Une clé qui
implémente `AffinityKey` va là où va son affinité : les commandes d'un client rejoignent le client,
dans la même partition, donc sur le même primaire et les mêmes sauvegardes. Un traitement, une tâche
`submitToKeyOwner` ou un `executeOnKeys` sur des clés liées restent alors sur un seul membre.

```java
record OrderKey(String orderId, String customerId) implements AffinityKey {
    public Object affinityKey() { return customerId; }
}
customers.put("C-7", customer);                      // partition de "C-7"
orders.put(new OrderKey("O-1", "C-7"), order);       // même partition
orders.partitionOf(new OrderKey("O-1", "C-7"));      // == customers.partitionOf("C-7")
orders.ownerOf(new OrderKey("O-1", "C-7"));          // primaire du moment (Optional<Member>)
executor.submitToKeyOwner("customers", "C-7", ctx -> /* lit les commandes de C-7 en local */);
```

- **Règles.** Seuls comptent les octets de l'affinité, sérialisée comme une clé : une clé simple égale
  à l'affinité (`"C-7"`) est dans la même partition. Une affinité qui est elle-même une `AffinityKey`
  est suivie (au plus 16 étapes ; une boucle est refusée). `null` : pas d'affinité. Deux clés ne sont
  égales que si leurs octets le sont ; l'affinité ne choisit que la partition. Beaucoup de clés pour
  une seule affinité font une grosse partition : prenez une affinité aux nombreuses valeurs (un client,
  pas un pays).
- **Stockage.** La clé est stockée derrière un en-tête de 9 octets (`0x3D`, le hachage de placement
  et son complément), lu par tous les membres sans les classes de l'application. Les autres clés ne
  changent pas. Un sérialiseur remplacé (`LegioConfig.Builder.serializer`) ne doit pas écrire de clé
  qui commence ainsi (le sérialiseur intégré n'en écrit jamais).
- **Map chiffrée** qui protège ses clés : l'en-tête porte un HMAC du hachage de l'affinité, le même
  dans toutes les maps. Les clés d'affinités égales restent ensemble entre maps chiffrées ; une clé
  simple d'une telle map ne les rejoint pas (son HMAC dépend de la map). Les membres voient quelles
  entrées partagent une affinité, jamais laquelle.
- Pas encore de transaction sur plusieurs clés : l'affinité en est la condition, pas la garantie.

### Requêtes

Pour un premier cluster embarqué, ajoutez [`legio-query`](legio-query/README.md)
à l’appelant et à chaque membre de données. Le serveur et la console l’incluent.
Le cœur seul suffit pour les opérations sur clé et les parcours simples.

Une requête s'exécute **là où sont les données** : chaque membre de données teste, en parallèle des
autres, les entrées dont il est primaire, et ne renvoie que ce qu'on lui demande. Rien d'autre ne
traverse le réseau : ni les entrées qui ne correspondent pas, ni, pour une projection ou une
agrégation, les entrées elles-mêmes.

```java
import io.fginc.legio.query.Aggregators;
import static io.fginc.legio.query.Predicates.*;

LegioMap<String, Person> people = legio.memberMap("people");
Collection<Person> adults = people.values((id, p) -> p.age() >= 18);           // n'importe quel code
Set<String> parisians    = people.keySet(equal("city", "Paris"));             // peut utiliser un index
Set<Map.Entry<String, Person>> young = people.entrySet(and(equal("city", "Lyon"), between("age", 18, 25)));
List<String> names       = people.project(Projection.attribute("name"), greaterThan("age", 90));
long count               = people.aggregate(Aggregators.count(), in("city", "Lille", "Brest"));
double meanAge           = people.aggregate(Aggregators.avg("age"));
Map<String, Long> byCity = people.aggregate(Aggregators.groupBy("city", Aggregators.count()));
```

- **Prédicats.** Une lambda `EntryPredicate` (clé, valeur) teste n'importe quoi ; les conditions de
  `Predicates` (`equal`, `notEqual`, `in`, `greaterThan`, `greaterOrEqual`, `lessThan`, `lessOrEqual`,
  `between`, `and`, `or`, `not`) nomment un **attribut** : composant de record, getter (`name()`,
  `getName()`, `isName()`), champ public ou clé d'une `Map`, chemin pointé pour un objet imbriqué
  (`"address.city"`), `"__key"` pour la clé, `"this"` pour la valeur. Les nombres se comparent par
  leur valeur quel que soit leur type (`30`, `30L` et `30.0` sont égaux), exactement, sauf un attribut
  `double` (ou `float`, élargi en `double`) face à une constante décimale qu'aucun `double` ne porte
  (`new BigDecimal("0.1")`) : elle est d'abord arrondie au `double` le plus proche, comme `==` et `<` en
  Java le verraient ; un `BigDecimal` ou un `long` reste comparé exactement ; les autres valeurs par leur
  ordre naturel, contre une valeur de la même classe seulement ; un attribut `null` ne vérifie
  aucune condition (donc vérifie son `not`).
- **Projections et agrégations.** `project` renvoie une valeur par entrée retenue, calculée sur son
  primaire (`Projection.attribute("name")` ou une lambda). `aggregate` replie les entrées de chaque
  partition sur son primaire et combine ici un résultat partiel par partition : `Aggregators.count`,
  `longSum`, `doubleSum`, `avg`, `min`, `max`, `distinct`, `groupBy(attribut, agrégateur)`, ou votre
  `Aggregator` (zéro, ajout, combinaison, résultat). Les entrées dont l'attribut est `null` sont
  ignorées (sauf par `count`).
- **Index.** Déclarés par map sur chaque membre (`MapConfig.builder().index("city", IndexType.HASH)`,
  `.index("age", IndexType.SORTED)`). Chaque membre indexe les partitions dont il est primaire : il les
  construit dans la seconde où il le devient (ou à la première requête qui en a besoin), les tient à
  jour à chaque changement de la partition (écriture, suppression, expiration, éviction, copie reçue
  en migration), et les oublie quand la partition part. Une condition `equal`/`in` utilise un index
  hash ou trié, un intervalle un index trié ; `and` croise les index de ses conditions, `or` réunit
  ceux de toutes ses branches. L'index ne donne que des candidats, que la requête teste en entier :
  sans index, les réponses sont les mêmes, par parcours. Coût : chaque écriture d'une map indexée
  désérialise la valeur sur son primaire.
- **Ce que voit une requête.** Chaque partition est lue une fois, à un instant, sur le membre qui en
  est le primaire actif (un primaire qui se synchronise après une migration est attendu). Une partition
  dont le primaire a changé avant d'être lue est redemandée à son nouveau primaire, jusqu'à
  `operationTimeout` : le résultat couvre chaque partition exactement une fois, même pendant une panne
  ou une migration. Ce n'est pas un instantané de toute la map : une écriture faite pendant la requête
  peut y être ou non. Une réponse de membre reste bornée (8 Mo, ou la moitié de `callTimeout`) : les
  partitions restantes sont redemandées aussitôt.
- **Code.** Comme un traitement : sérialisation Java, variables capturées comprises ; les membres
  désérialisent le prédicat, la projection ou l'agrégateur, les clés et les valeurs : leurs classes
  doivent être sur leur classpath. Les valeurs projetées et les résultats partiels reviennent par le
  sérialiseur configuré. Une exception du code fait échouer la requête et est relancée chez l'appelant.
  Le code doit être une fonction pure de l'entrée : il peut tourner sur n'importe quel membre.
- **Map chiffrée** : requêtes refusées avant tout envoi (les membres n'ont que des valeurs scellées),
  index refusés à la configuration. Lisez les entrées (`entrySet()`) et filtrez dans votre JVM.
- Démo `queries` : sur trois nœuds et 40 000 produits, `category = tools` (5 000 résultats) répond en
  ~4 ms avec l'index contre ~16 ms en parcours, et `tools` entre 1 et 5 (200 résultats) en ~2 ms
  contre ~16 ms.

### Écouteurs d'entrées

Un écouteur est prévenu de chaque changement d'une map, où qu'il soit fait :

```java
LegioMap<String, Integer> stock = legio.memberMap("stock");
ListenerRegistration registration = stock.addEntryListener(new EntryListener<>() {
    @Override
    public void onEvent(EntryEvent<String, Integer> e) {      // ADDED, UPDATED, REMOVED, EXPIRED, EVICTED
        log.info("{} {} : {} -> {}", e.type(), e.key(), e.oldValue(), e.newValue());
    }

    @Override
    public void onLost(EventsLost loss) {                     // des événements d'une partition ne viendront pas
        log.warn("{} événement(s) perdus sur la partition {}", loss.count(), loss.partition());
    }
}, true);                                                     // true : avec l'ancienne et la nouvelle valeur
registration.close();

stock.addLocalEntryListener(e -> recompute(e.key()), false);  // les clés dont ce nœud est primaire
```

- **D'où.** Le primaire de la clé publie l'événement quand il fait le changement : écriture,
  suppression, expiration (purge ou lecture d'une entrée expirée), éviction. `addEntryListener`
  reçoit ceux de toute la map, par le réseau ; `addLocalEntryListener` ceux des partitions dont son
  nœud est primaire, sans réseau, au moment du changement (rien sur un membre « lite »).
- **Ordre et livraison.** L'écouteur est appelé sur un thread de son nœud, un événement après
  l'autre, dans l'ordre des changements de chaque clé. Chaque événement a une place dans le flux de
  sa partition (époque du primaire, numéro) : un événement reçu deux fois est écarté, un événement
  en retard est attendu (`callTimeout`), et ceux qui ne viendront pas sont signalés par `onLost`.
  Rien n'est perdu en silence, sauf l'événement d'une écriture que son primaire n'a ni envoyé ni
  répliqué avant de tomber en panne : l'écriture est perdue avec lui.
- **Changement de primaire.** Un départ ou une arrivée ne perd rien : le membre qui part envoie ses
  derniers événements avant de quitter, et celui qui prend une partition reçoit les abonnements
  avec la copie. Après une panne, le nouveau primaire repart de la dernière place qu'il connaît
  (copiée avec les écritures) : l'écouteur reçoit la suite, ou un `onLost` pour l'écart.
- **Au moins une fois.** Une écriture relancée après un changement de primaire (le client n'a pas
  eu de réponse) produit un deuxième événement, avec la même nouvelle valeur.
- **Files bornées.** Le primaire garde au plus 10 000 événements et 64 Mio de clés et valeurs par
  abonné injoignable ou lent ; au delà, les plus anciens sont retirés et l'abonné reçoit `onLost`
  pour chaque partition touchée, même si elle ne change plus. Côté abonné, un écouteur qui a
  10 000 appels ou 64 Mio en retard n'accuse plus les lots reçus : le primaire les garde, puis
  signale ce qu'il a dû retirer. Un écouteur local en retard d'autant reçoit `onLost` pour les
  événements qu'il n'a pas pu garder, une fois rattrapé.
- **Map chiffrée.** Les événements partent scellés et sont ouverts dans la JVM de l'écouteur, qui a
  les clés : il reçoit les clés et valeurs en clair. Avec `encryptKeys` (par défaut), la clé
  d'origine n'est que dans la valeur scellée : les événements transportent donc la valeur même si
  l'écouteur ne la demande pas (elle ne lui est pas remise).
- **Statistiques.** `MapStats.events()` compte les événements envoyés (un par écouteur atteint),
  `MapStats.listeners()` les écouteurs enregistrés ; la console web les affiche.
- **Limites.** `clear()` ne publie pas d'événement par entrée. Une partition qui change de primaire
  pendant l'enregistrement de l'écouteur commence à son premier événement reçu. Une entrée expirée
  remarquée par une copie pendant une synchronisation, ou purgée par une copie de secours, ne publie
  rien. Pas encore de filtre par prédicat (avec les requêtes).

### Near cache

Un membre embarqué qui configure un cache local doit ajouter [`io.fginc.legio:legio-nearcache`](legio-nearcache/README.md).
Le starter Spring Boot le fournit déjà.

Une application qui lit une map bien plus qu'elle ne l'écrit (un membre « lite », un référentiel de
prix, de droits, de paramètres) garde dans sa mémoire les entrées qu'elle a lues : la lecture
suivante ne passe plus par le réseau. Le réglage ne concerne que les JVM qui lisent ; les membres de
données n'en ont pas besoin.

```java
LegioConfig.builder()
    .liteMember(true)
    .map("catalogue", MapConfig.builder()
        .nearCache(NearCacheConfig.builder().maxSize(50_000).build())
        .build())

LegioMap<String, Produit> catalogue = legio.memberMap("catalogue");
catalogue.get("p7");                                   // primaire, puis gardé ici
catalogue.get("p7");                                   // mémoire locale, sans réseau
NearCacheStats stats = catalogue.nearCacheStats();     // succès, échecs, invalidations, remises à zéro
```

| Réglage (`NearCacheConfig`) | Défaut | Rôle |
|---|---|---|
| `maxSize` | `10 000` | Entrées gardées ; au-delà, éviction |
| `evictionPolicy` | `LRU` | La moins récemment lue de sa partition part ; `LFU` ou votre `EvictionPolicy` choisit parmi les 16 moins récentes de la partition |
| `timeToLive` | `5 min` | Durée maximale d'une entrée dans le cache depuis sa lecture ; `0` : sans limite |
| `maxIdle` | `0` (jamais) | Une entrée non relue dans le cache pendant ce délai part |
| `cacheMisses` | `false` | Retient aussi les clés absentes |
| `invalidateOnChange` | `true` | Abonne la JVM aux changements. Avec `false`, `timeToLive` devient obligatoire et la durée de vie de la valeur reste respectée. |

- **Ce qui passe par le cache.** `get` et `containsKey` d'une clé, au niveau par défaut ou `ONE`.
  `QUORUM` et `ALL`, les requêtes, `entrySet`, `size`, les traitements et les statistiques vont
  toujours aux membres, comme la lecture qui décide une [écriture vérifiée](#écritures-vérifiées-par-type)
  ou la comparaison de `replace(k, ancienne, nouvelle)` et `remove(k, v)` d'une map chiffrée. Un succès du cache ne compte pas comme une lecture sur le primaire
  (`MapStats.hits`, durée d'inactivité, éviction LRU de la map).
- **Expiration.** Le primaire indique la durée de vie restante de la valeur, limitée par le
  délai d’inactivité de la map. Le cache la décompte dès le départ de la requête et vérifie
  aussi ses propres limites. Une lecture locale ne prolonge pas l’échéance fixée par le primaire.
  Si l’ancien primaire ne communique aucune durée, la JVM retourne la valeur sans la garder.
- **Invalidation.** À la première lecture, la JVM s'abonne au flux d'événements de la map (le même
  que les [écouteurs](#écouteurs-dentrées), sans les valeurs). Chaque changement fait par un
  primaire (écriture, suppression, expiration, éviction, traitement, `clear`) retire la clé du
  cache, en général en moins d'une milliseconde sur un réseau local. Toute la partition est retirée
  quand le flux montre un trou, quand un nouveau primaire prend la partition, quand un primaire
  fusionne des copies (retour d'une coupure réseau, comparaison des copies, réparation à la
  lecture) et quand la map est vidée. Une écriture faite par la JVM retire sa propre copie avant de
  partir et au retour : elle relit ce qu'elle a écrit.
- **Course lecture/écriture.** Une lecture réserve sa clé avant de partir ; une invalidation qui
  arrive avant la réponse annule la réservation, et la valeur lue n'est pas gardée. Une réponse
  d'un primaire d'une époque plus ancienne que celle du flux (table en retard) n'est pas gardée.
- **Garantie.** Cohérence finale : une lecture servie par le cache renvoie une valeur que la map a
  eue, éventuellement en retard. Le retard est borné par l'arrivée de l'invalidation, ou de la
  remise à zéro de la partition (au plus `callTimeout` après le retour du flux, réenregistré chaque
  seconde) ; et, quoi qu'il arrive, par `timeToLive`, filet pour une perte qu'aucun flux ne
  montre (un primaire qui tombe avec une écriture ni répliquée ni annoncée, un `clear` pendant une
  migration). Pas de lecture monotone d'une JVM à l'autre.
- **Map chiffrée.** Le cache est sous la couche de chiffrement : il garde les valeurs scellées et
  les HMAC des clés, jamais le texte en clair ; chaque succès rouvre la valeur (AES-GCM).
- **Protection split brain.** Une map qui protège ses lectures (`quorumOn` `READS` ou
  `READS_AND_WRITES`) ne sert rien depuis le cache tant que la JVM ne voit pas `minClusterSize`
  membres de données : le cache de la map est vidé et la lecture échoue en `QuorumException`, comme
  sans near cache. Avec `WRITES` (défaut), les lectures ne sont pas protégées et le cache sert.
- **MapLoader.** Le cache est au-dessus du chemin de lecture normal : une valeur chargée par le
  primaire est gardée comme une autre. Un chargement ne publie pas d'événement : avec
  `cacheMisses`, une clé retenue absente puis chargée ailleurs (ligne ajoutée à la base sans passer
  par Legio, `loadAll` lancé par une autre JVM) n'est vue qu'après `timeToLive`.
- **Statistiques.** `nearCacheStats()` : entrées, octets, succès, échecs, invalidations, remises à
  zéro de partitions, évictions, expirations, et `hitRatio()`.
- **Limites.** Valeurs gardées sérialisées : chaque succès désérialise (pas encore d'option
  « objets tels quels » pour des valeurs immuables). Une partition dont deux membres se disent
  primaires après une coupure (époques en désaccord) n'est plus gardée en cache jusqu'à la prochaine
  prise de la partition : ses lectures vont au primaire.

### Chiffrement

Dans une application embarquée, ajoutez [`io.fginc.legio:legio-crypto`](legio-crypto/README.md)
si vous fournissez un `KeyProvider` ou définissez `LEGIO_KEY_CURRENT`.

Une map ou une arborescence de fichiers peut être chiffrée **de bout en bout** : chaque valeur est
scellée en AES-256-GCM dans la JVM qui l'écrit, avant de partir sur le réseau, et ouverte dans la
JVM qui la lit. Les nœuds qui la stockent (copies de secours, transferts, réparations) ne voient que du
chiffré et n'ont jamais la clé : un `legio-server` qui ne fait que stocker n'a besoin ni des clés ni
du réglage. Le module utilise le JDK (`javax.crypto`) sans dépendance tierce.

```java
LegioConfig config = LegioConfig.builder()
        .keyProvider(KeyProvider.fromEnvironment())                       // LEGIO_KEY_<id>, LEGIO_KEY_CURRENT, LEGIO_HMAC_KEY
        .map("patients", MapConfig.builder().encrypted(true).build())
        .map("jetons-*", MapConfig.builder().encrypted(true).encryptKeys(false).build())
        .service(LegioFiles.SERVICE)
        .storagePolicy("coffre", FileTreeConfig.builder().encrypted(true).build())
        .build();
```

```bash
export LEGIO_KEY_K2026=$(openssl rand -base64 32)
export LEGIO_KEY_CURRENT=k2026
export LEGIO_HMAC_KEY=$(openssl rand -base64 32)
```

- **Clés** (`spi.KeyProvider`) : variables d'environnement (ci-dessus), keystore PKCS12
  (`KeyProvider.fromKeyStore(chemin, motDePasse, "k2026")` : une entrée de clé secrète par
  identifiant, plus l'entrée `hmac` ; `keytool -genseckey -storetype PKCS12 -keyalg AES -keysize 256
  -alias k2026`), ou `KeyProvider.builder()` pour des clés obtenues par l'application (Vault, KMS…), ou
  votre implémentation. Les identifiants (lettres, chiffres, `.`, `_`, `-`, 64 au plus) sont mis en
  minuscules par les sources fournies. Une clé manquante ou de mauvaise longueur fait échouer le
  démarrage du nœud, avec un message qui nomme la variable ou l'identifiant, jamais la clé. Legio ne
  journalise ni n'envoie jamais une clé.
- **Rotation** : chaque valeur chiffrée porte l'identifiant de sa clé. Ajoutez la nouvelle clé,
  faites-en la clé courante, gardez l'ancienne : les nouvelles écritures prennent la nouvelle clé et
  les anciennes valeurs restent lisibles. Une valeur n'est rechiffrée que quand elle est réécrite.
  Une JVM qui n'a pas une clé le dit en la nommant. Changez la clé courante bien avant
  2<sup>32</sup> écritures (nonce aléatoire de 96 bits).
- **Clés de map** : par défaut, les nœuds stockent HMAC-SHA256(nom de la map, clé), identique sur
  toutes les JVM, donc le placement et l'égalité fonctionnent ; la clé d'origine voyage chiffrée avec
  la valeur, et `keySet()`, `entrySet()`, l'itération et sa suppression rendent les vraies clés. La
  clé HMAC ne tourne **jamais** : la changer rend toutes les clés déjà écrites introuvables.
  `encryptKeys(false)` laisse les clés en clair (`localKeySet()` marche alors, et chaque valeur est
  plus petite).
- **Opérations** : toutes celles de `LegioMap`, y compris `putIfAbsent`, `replace(k, ancienne,
  nouvelle)`, `remove(k, v)`, `compute` et `merge`. Le chiffré étant aléatoire, les comparaisons se
  font sur les valeurs en clair dans la JVM qui appelle : elle lit la valeur stockée, la compare,
  puis remplace sur le primaire **exactement ces octets-là** (compare-and-set) ; si une autre écriture
  est passée entre-temps, elle relit. Ces opérations restent atomiques ; elles coûtent un aller-retour
  de plus. Si la réponse du remplacement se perd, elles lèvent `UnknownOutcomeException` plutôt que de
  rendre `false` pour un remplacement peut-être fait.
- **Calcul sur les nœuds** : refusé, puisque les nœuds n'ont pas la clé. `aggregate` et
  `submitToKeyOwner` sur une map chiffrée, `TaskContext.map` d'une map chiffrée et `localKeySet()`
  d'une map aux clés chiffrées lèvent une `LegioException` qui nomme la map. Le refus de
  `TaskContext.map` dépend du réglage du membre qui exécute la tâche ; sur un membre sans ce réglage,
  lire une valeur chiffrée échoue quand même (« The stored value is encrypted »), et une clé chiffrée
  n'y est pas trouvée.
- **Fichiers** : dans une arborescence chiffrée, chaque bloc de 4 Mio, les métadonnées (taille, dates)
  et les chemins eux-mêmes (HMAC) sont chiffrés. Lister un répertoire, déplacer, lire en flux et
  `java.nio.file` marchent comme avant.
- **Expiration, éviction, statistiques, `info()`** : inchangées, elles ne lisent pas les valeurs.
- **Toutes les JVM qui lisent ou écrivent la map** doivent avoir le même réglage et les clés ; une JVM
  avec le réglage qui lit une valeur écrite en clair le signale aussi.

Ce qui n'est **pas** caché aux nœuds : les noms des maps et des arborescences, le nombre d'entrées,
de fichiers et de blocs, la taille de chaque valeur (celle du clair plus 35 octets environ) et de
chaque bloc, les TTL, et
qui lit ou écrit quelle entrée (même clé, même HMAC), et quand. Le chiffrement ne protège pas non
plus contre un nœud qui efface ou rejoue une ancienne valeur d'une même clé : il détecte une valeur
modifiée, ou déplacée vers une autre clé ou une autre map, pas une valeur remplacée par une version
antérieure.

Coût mesuré (record de commande de 210 octets en mémoire, nœud seul, donc sans réseau) : 35 octets
de plus par valeur (en-tête, nonce de 12 octets, tag de 16 octets), 68 avec les clés chiffrées
(HMAC de 32 octets et clé d'origine dans la valeur) ; environ 1 à 1,5 µs de plus par `set` ou `get`,
et `merge` passe de 2 à 5–7 µs (un aller-retour de plus). Sur un vrai réseau, une opération coûte
bien plus que le chiffrement.

### Sécurité

Pour **autoriser chaque nœud individuellement**, suivez le [guide Trusted Nodes](docs/guides/trusted-nodes.md).
Une invitation à usage unique et une approbation manuelle donnent au membre son certificat.
La console d’administration permet de l’isoler, de le rétablir ou de le révoquer.
Ce mode optionnel demande une autorité en ligne. Après dix secondes sans renouvellement,
les membres cessent d’accepter les échanges entre eux.

**Un membre du cluster peut exécuter du code sur les autres** : c'est le principe des tâches, des
traitements sur le primaire et des applications déployées. Sans secret de cluster ni TLS, rien ne
distingue un membre d'un autre hôte : **tout hôte du réseau qui atteint le port de cluster (5701)
peut rejoindre le cluster, lire et modifier toutes les maps, et exécuter du code sur les nœuds.**

D'où la règle de démarrage :

- **Sans secret ni TLS, un nœud reste sur sa machine.** Il écoute sur `127.0.0.1` et s'annonce à
  cette adresse ; ses annonces multicast ne sortent pas de la machine. `LegioNode.start()` marche tel quel
  pour plusieurs nœuds d'un même poste (démos, tests).
- **Sans secret, y compris avec TLS seul**, les annonces multicast ne sont pas signées : n'importe
  quel hôte du réseau local peut en émettre, et le nœud l'écrit en avertissement au démarrage. La
  découverte conserve au plus 16 adresses par hôte et 1 024 en tout ; la plus ancienne fait place à
  la nouvelle, et un vrai membre, qui s'annonce chaque seconde, reste parmi les plus récentes. Pour
  authentifier les annonces, donnez un secret au cluster. Hors boucle locale, l'adresse annoncée
  doit être l'IPv4 source du datagramme.
  Pour annoncer un nom DNS ou une autre adresse, utilisez `LEGIO_SEEDS` avec le multicast
  désactivé. En boucle locale, les annonces locales vers une adresse de boucle locale ou
  `localhost` restent acceptées, même si le système utilise la carte réseau pour le multicast.
- **Sans secret ni TLS, un nœud qui écouterait, s'annoncerait ou chercherait un seed hors de la
  boucle locale refuse de démarrer** (`LEGIO_BIND_ADDRESS=0.0.0.0`, `LEGIO_PUBLIC_ADDRESS=10.0.0.5`,
  `LEGIO_SEEDS=node`…), avec un message qui dit quoi régler.
- **Avec un secret ou TLS**, il écoute sur toutes les interfaces, comme avant.
- **`LEGIO_INSECURE=true`** (ou `.insecure(true)`) lève le refus sur un réseau où chaque hôte est de
  confiance. Le nœud écoute alors sur toutes les interfaces et écrit au démarrage un avertissement :
  tout hôte qui atteint le port peut exécuter du code.

La règle vaut pour le transport TCP intégré ; un `TransportFactory` personnalisé choisit lui-même où
il écoute. L'API HTTP de `legio-server` garde son port sur toutes les interfaces : protégez-la par
ses jetons (plus bas).

Pour la production, deux protections indépendantes, à donner **à tous les nœuds** du cluster :

- **mTLS entre nœuds** (`LEGIO_TLS_KEYSTORE`…, ou `LegioConfig.builder().tls(TlsConfig…)`) : chaque
  connexion est en TLS 1.3 seulement, et chaque côté présente un certificat que l'autre accepte
  (certificat client exigé). Deux magasins PKCS12 : celui du nœud (clé privée et chaîne de
  certificats) et celui de l'autorité du cluster. Un nœud en TLS refuse un pair en clair, et
  inversement, avec une ligne de log qui dit quoi corriger.
- **Secret de cluster** (`LEGIO_CLUSTER_SECRET`, ou `.clusterSecret(…)`) : à l'ouverture d'une
  connexion, les deux nœuds prouvent qu'ils le détiennent sans l'envoyer (défi-réponse HMAC-SHA256
  sur deux nonces aléatoires, une preuve par sens, impossible à rejouer sur une autre connexion). Un
  nœud au mauvais secret, ou sans secret, est refusé et ne rejoint pas le cluster ; il est journalisé
  une fois (avertissement), les tentatives suivantes en debug. Les annonces multicast portent un tag
  HMAC (jamais le secret) : celles d'un nœud au mauvais secret sont ignorées.

Dans tous les cas, un message mal formé (longueur annoncée plus grande que ce qu'il contient) est
refusé avant toute allocation, et l'index des stores utilise un hachage à graine : des clés choisies
pour entrer en collision ne ralentissent pas les opérations. Un message entre membres est limité à
`LEGIO_MAX_MESSAGE_BYTES` (64 Mio par défaut) : une trame annoncée plus grande ferme la connexion
sans être lue, et une valeur, une tâche, un résultat ou une commande CP trop gros est refusé avec un
message clair.

```bash
export LEGIO_TLS_KEYSTORE=/etc/legio/tls/node.p12 LEGIO_TLS_KEYSTORE_PASSWORD=…
export LEGIO_TLS_TRUSTSTORE=/etc/legio/tls/truststore.p12 LEGIO_TLS_TRUSTSTORE_PASSWORD=…
export LEGIO_CLUSTER_SECRET="$(openssl rand -base64 32)"   # le même partout
```

```java
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .tls(TlsConfig.builder()
                .keyStore(Path.of("node.p12"), password)
                .trustStore(Path.of("truststore.p12"), password)
                .build())
        .clusterSecret(System.getenv("LEGIO_CLUSTER_SECRET"))
        .build());
```

**Fichiers PEM.** Le serveur et la console incluent [`legio-pem`](legio-pem/README.md).
Dans une application embarquée, ajoutez `runtimeOnly("io.fginc.legio:legio-pem:$version")`
avec la même version que le cœur. Pour le mTLS, indiquez les trois fichiers produits
par défaut par cert-manager.

```bash
export LEGIO_TLS_CERTIFICATE=/etc/legio/tls/tls.crt LEGIO_TLS_PRIVATE_KEY=/etc/legio/tls/tls.key
export LEGIO_TLS_CA=/etc/legio/tls/ca.crt
```

En Java : `TlsConfig.builder().pem(certificat, clé, autorités)`. `tls.crt` contient le certificat du nœud, puis les
autorités intermédiaires ; `ca.crt` peut contenir plusieurs autorités. La clé est en PKCS#8, PKCS#1 (RSA) ou SEC 1 (EC).
Une clé PEM chiffrée est refusée : utilisez alors un magasin PKCS12. Ces variables sont des chemins, sans forme `_FILE`.
Donner un magasin et des fichiers PEM à la fois empêche le démarrage. Des membres en PEM et en PKCS12 peuvent former le même
cluster. Pour Kubernetes, voir [l'exemple cert-manager](charts/legio/README.md#certificats-de-cert-manager).

**Vérification des pairs.** Par défaut (`ca`), un certificat est accepté s'il est signé par une
autorité du magasin de confiance, quels que soient les noms qu'il porte : les certificats de
cluster portent rarement l'adresse de chaque pod. N'importe quel détenteur d'un tel certificat
peut alors se connecter : **utilisez une autorité dédiée au cluster**, jamais une autorité publique
ni celle de toute l'entreprise, et ajoutez le secret de cluster (un certificat volé ne suffit plus).
`hostname` exige en plus que le certificat d'un nœud appelé nomme l'adresse qu'il annonce
(`LEGIO_PUBLIC_ADDRESS`, en nom DNS ou en IP) ; le nœud qui accepte une connexion ne vérifie que la
chaîne, l'adresse de l'appelant ne prouvant rien. Dans Kubernetes, le chart annonce alors chaque pod
par son nom DNS `<pod>.<service headless>.<namespace>.svc.<domaine>`, qu'un certificat générique
couvre.

> **Secret sans TLS : authentifié, pas chiffré.** Sans TLS, le secret empêche un nœud étranger de
> rejoindre le cluster, mais **tout le trafic reste en clair** : n'importe qui sur le chemin réseau
> le lit, et peut y glisser des messages une fois la connexion ouverte, donc exécuter du code sur le
> nœud. Le nœud le rappelle au démarrage par un avertissement : ajoutez TLS dès que le réseau
> n'est pas sûr. Un intrus qui se connecte voit aussi une preuve par connexion, à partir de laquelle
> un secret court se devine hors ligne : d'où les 16 caractères minimum, et un secret aléatoire.

**Désérialisation Java : liste d'autorisation.** Les tâches, traitements, requêtes et erreurs
envoyés entre nœuds, et les valeurs écrites en sérialisation Java, ne sont lus que si chacune de
leurs classes est autorisée : les paquets exportés de `java.base`, les classes de Legio
(`io.fginc.legio.**`), celles des [applications déployées](#calcul-distribué), les types donnés à
`registerType` ou `typeSerializer`, et la liste `LEGIO_JAVA_SERIALIZATION_ALLOW`
(`.javaSerializationAllow("com.acme.**")`). Toute autre classe est refusée avant d'être créée, avec
une erreur qui la nomme : une bibliothèque présente sur le class path ne peut pas servir à exécuter
du code par des octets forgés. Une application dont les tâches (lambdas comprises) ou les valeurs
sérialisables sont dans ses propres paquets les ajoute, la même liste sur tous les nœuds :

```bash
export LEGIO_JAVA_SERIALIZATION_ALLOW=com.acme.**
```

Autorisez vos paquets, jamais une bibliothèque entière. La lecture refuse aussi un tableau qui
annonce plus d'éléments que le flux n'a d'octets et plus de 256 niveaux d'objets imbriqués : quelques
octets ne peuvent pas réclamer des gigaoctets. Ces bornes n'empêchent pas tout graphe coûteux (des
ensembles imbriqués qui partagent leurs éléments) : ne lisez que des octets de confiance. Un filtre
de la JVM (`jdk.serialFilter`) s'applique en plus. Les tâches d'un hôte qui n'est pas dans la vue des membres sont refusées ;
sans secret ni TLS, cette identité est seulement déclarée : seul le secret prouve qui se connecte.

**API HTTP de `legio-server`.** Elle passe en HTTPS (TLS 1.3) dès que les nœuds sont en TLS, avec le
même certificat, ou un autre (`LEGIO_HTTP_TLS_KEYSTORE`, ou `LEGIO_HTTP_TLS_CERTIFICATE` et `LEGIO_HTTP_TLS_PRIVATE_KEY` en PEM) signé par une autorité que ses clients
connaissent ; `LEGIO_HTTP_TLS=false` la laisse en HTTP. La présence de `LEGIO_HTTP_TOKEN` ou de `LEGIO_HTTP_CLIENTS` exige
`Authorization: Bearer <jeton>` (comparé en temps constant, sinon 401) sur toutes les routes sauf
`/health/live`, `/health/ready` et `/health/safe/…`, laissées ouvertes pour les sondes. Un jeton
compte au moins 16 caractères (le serveur refuse de démarrer sinon) : aucun frein ne ralentit les
essais, seule la longueur protège ; tirez-le au hasard (`openssl rand -hex 32`). Une variable de
jeton ou son fichier présents mais vides arrêtent aussi le serveur, au lieu de servir l'API sans
jeton. Avant toute authentification, une requête doit arriver en entier dans
`LEGIO_HTTP_REQUEST_TIMEOUT` secondes et le serveur garde au plus `LEGIO_HTTP_MAX_CONNECTIONS`
connexions : des connexions laissées à moitié ne peuvent plus épuiser les descripteurs du processus,
partagés avec le port de cluster.

**Sans jeton**, l'API n'a pas de contrôle d'accès ; elle refuse pourtant ce qu'un navigateur
pourrait relayer pour un autre site : un `Host` qui ne nomme pas le serveur (adresse IP,
`localhost`, ses noms, ou `LEGIO_HTTP_ALLOWED_HOSTS`), une écriture dont l'`Origin` est un autre
site, et les écritures d'administration venues d'une autre machine (état, attributs, persistance,
retrait d'application) ou relayées par un proxy inverse (`Forwarded`, `X-Forwarded-For`,
`X-Real-IP`). Un relais sans en-tête, comme `kubectl port-forward`, passe pour un appel local. Voir [legio-server](legio-server/README.md#sans-jeton).

```bash
curl --cacert ca.pem -H "Authorization: Bearer $LEGIO_HTTP_TOKEN" https://node-1:8080/members
```

**Droits des clients HTTP.** Configurez les mêmes identités sur tous les serveurs et utilisez
HTTPS. Les jetons sont des secrets indépendants du secret de cluster. Exemple de configuration
avec deux jetons aléatoires (conservez-les dans votre gestionnaire de secrets) :

```bash
lecteur=$(openssl rand -hex 32)
vendeur=$(openssl rand -hex 32)
export LEGIO_HTTP_CLIENTS="lecteur:$lecteur:read=prix
vendeur:$vendeur:rw=prix,read=produits"
```

- Une ligne par identité ASCII (lettres, chiffres, point, tiret, soulignement). `operator` est
  réservé. Les jetons sont uniques, en ASCII visible sans deux-points ni espaces. Le serveur
  refuse une liste vide, un doublon ou une règle invalide au démarrage.
- Les noms de map sont exacts et sensibles à la casse, sans virgule, astérisque ni espaces
  aux extrémités. Le préfixe `__legio` est réservé. `read` permet les lectures, le listage
  des entrées et les statistiques ; une lecture ne crée jamais une file ni un topic. `rw` ajoute les modifications et suppressions, qui peuvent
  renvoyer la valeur précédente. Tout autre accès est refusé avec HTTP 403.
- `batch-read` et `batch-control` portent sur l’identifiant exact d’un
  [lot détaché](legio-batch/README.md#piloter-depuis-une-autre-jvm). Le contrôle comprend la lecture.
  Ces droits n’ouvrent aucune map.
- `/api/maps` filtre les noms selon l’identité. Le jeton opérateur facultatif `LEGIO_HTTP_TOKEN`
  permet aussi l’accès aux routes globales, aux fichiers et à la console web. Sans les deux
  variables, le serveur conserve son fonctionnement sans contrôle d’accès.
- Utilisez `Nuntius.connect(uri, jeton)` depuis Java. La démo `./gradlew demo -Pdemo=client-rights`
  montre une lecture autorisée puis une écriture refusée. Redémarrez les serveurs pour changer
  les droits. Ces contrôles s’appliquent aux clients HTTP, les membres du cluster sont de confiance.

Le chart Helm monte les magasins et les secrets depuis des Secrets Kubernetes existants (valeurs
`security.*`, voir [son README](charts/legio/README.md#sécurité)). Démonstration :
`./gradlew demo -Pdemo=secure-cluster`.

Coût mesuré (2 nœuds sur la boucle locale, `put` de 100 octets avec copie synchrone, médiane de
5 séries, machine partagée très chargée) : une nouvelle connexion coûte environ 0,5 ms en clair et
2,5 à 3,5 ms en TLS (une fois par pair, puis à chaque renouvellement de la liaison, au plus une fois par heure hors changement de certificat) ; le secret n'ajoute rien
après l'ouverture. Par opération, `put` ≈ 280 µs en clair contre 255 à 305 µs avec TLS et/ou secret
(médianes p50 et moyenne), `get` distant ≈ 75 à 110 µs dans tous les modes : l'écart dû au
chiffrement (AES-GCM, quelques µs par trame) reste sous le bruit de mesure de cette machine.

#### Renouveler les certificats

Remplacez le magasin PKCS12, ou les fichiers PEM, sur chaque membre : **aucun redémarrage n'est nécessaire**. Chaque membre
relit ses magasins toutes les minutes (`LEGIO_TLS_RELOAD_INTERVAL_MS`) et compare leur contenu, ce qui
fonctionne aussi avec un Secret Kubernetes ou un disque réseau. L'API HTTPS de `legio-server` suit
de la même façon. Écrivez le nouveau fichier à côté, puis renommez-le :

```bash
cp node-2027.p12 /etc/legio/tls/node.p12.new && mv -f /etc/legio/tls/node.p12.new /etc/legio/tls/node.p12
curl --cacert ca.pem -X POST -H "Authorization: Bearer $LEGIO_HTTP_TOKEN" https://node-1:8080/cluster/tls   # facultatif : tout de suite
```

En Java, `legio.reloadTls()` relit les magasins sans attendre, et `legio.reloadTls(TlsConfig)` en fournit
d'autres : pour une application qui ne reçoit pas ses certificats par des fichiers, ou pour changer le mot
de passe. `legio.followTls(TlsConfig)` donne à un serveur de l'application un `SSLContext` qui suit ses magasins.
Un `TransportFactory` personnalisé qui utilise son propre `SSLContext` n'est pas concerné.

**Connexions ouvertes.** Une nouvelle connexion, entrante ou sortante, prend le nouveau certificat dès le
rechargement. Le membre renouvelle ensuite, une par une, les liaisons qu'il a ouvertes : la nouvelle s'ouvre
d'abord, puis l'ancienne ne prend plus de requête et se ferme après la dernière réponse attendue. Aucune requête n'est
coupée ni rejouée. Les liaisons ouvertes par les autres membres sont renouvelées par eux, au plus tard une heure après
leur ouverture. **Un ancien certificat peut donc rester en service un peu plus d'une heure**
après le rechargement du dernier membre, plus la durée d'une requête encore en cours. Pour finir tout de suite,
appelez `POST /cluster/tls` une seconde fois sur chaque membre quand tous ont rechargé. Si un pair refuse le nouveau
certificat, l'ancienne liaison reste ouverte et le refus est journalisé. Les connexions HTTPS ouvertes gardent leur
certificat jusqu'à leur fermeture.

**Remplacement refusé.** Un magasin illisible ou à moitié écrit, un mauvais mot de passe, une clé qui ne
correspond pas au certificat, un certificat expiré ou pas encore valide, ou que le magasin de confiance du membre
n'accepte pas : le membre garde le certificat en service, l'écrit une fois dans le journal (sans mot de passe) et
réessaie à chaque relecture. `legio_tls_reload_failing` vaut alors 1 et `GET /cluster/tls` donne la raison.
Tous les fichiers sont lus ensemble : un remplacement en cours ne donne jamais un mélange d'ancien et de nouveau.
Des fichiers PEM copiés un par un sont refusés jusqu'à ce que la clé corresponde au certificat. Au démarrage, une clé
qui ne correspond pas au certificat arrête le membre ; un certificat expiré ou non accepté ne l'arrête pas.
Le mot de passe est lu au démarrage : gardez le même. En mode `hostname`, l'adresse nommée par le nouveau certificat n'est
pas vérifiée ici, ce sont les autres membres qui le refusent.

**Échéance.** `legio_tls_certificate_expiry_timestamp_seconds` donne la date du certificat en service
([métriques](legio-metrics/README.md#suivre-les-certificats)). Le journal avertit au dernier cinquième de la
validité (30 jours au plus), au dernier vingtième (7 jours au plus), puis à l'expiration.

**Changer d'autorité.** Terminez chaque étape sur **tous** les membres avant la suivante. Un membre peut
redémarrer entre deux étapes.

1. Magasin de confiance avec l'ancienne **et** la nouvelle autorité.
2. Magasin de clés avec un certificat de la nouvelle autorité.
3. Magasin de confiance avec la nouvelle autorité seule. Un membre dont le certificat vient encore de l'ancienne refuse cette étape.

En PEM, le magasin de confiance est `ca.crt`, le magasin de clés `tls.crt` et `tls.key`.
Si un seul magasin sert aux deux rôles, il doit contenir les deux autorités aux étapes 1 et 2.

**Clé compromise.** Le rechargement ne suffit pas : l'ancien certificat reste valable pour l'autorité, et les
connexions déjà ouvertes par celui qui détient la clé ne sont pas coupées. Changez d'autorité avec les trois étapes
ci-dessus, sans attendre entre elles grâce à `POST /cluster/tls`, puis **redémarrez les membres un par un** : un redémarrage ferme
toutes ses connexions, et la clé volée ne permet plus d'en ouvrir. Si le secret de cluster a pu fuiter aussi,
il ne se change qu'en arrêtant tout le cluster.

Avec [Trusted Nodes](docs/guides/trusted-nodes.md), le certificat est l'identité approuvée par l'autorité du
profil : il n'est pas rechargé, une nouvelle identité s'obtient par invitation.

### Réparation en arrière-plan

Le primaire compare périodiquement sa copie de chaque partition aux sauvegardes actives.
Si les racines de Merkle sont identiques, les nœuds ne transfèrent aucune entrée.
Sinon, ils échangent les données des seules plages dont les empreintes diffèrent,
y compris les suppressions encore conservées. Les nœuds travaillent sur les octets
stockés, même pour les maps chiffrées.

`LegioConfig.builder().antiEntropyInterval(Duration.ofSeconds(30))` règle la pause
après chaque tour. Utilisez `Duration.ZERO` pour arrêter les comparaisons périodiques.
Un tour tourne sur son propre fil, jamais deux à la fois. Chaque nœud garde les empreintes de sa
dernière comparaison : un tour ne relit et ne hache que les plages modifiées depuis, et ne lit
rien d'une partition sans écriture. Une fois tous les dix tours, chaque partition est hachée en
entier des deux côtés, ce qui rattrape aussi une entrée changée dans le stockage sans passer par
Legio (disque abîmé, fichier modifié à la main) : comptez dix intervalles pour cette réparation.
Sous écritures continues, les plages touchées sont rehachées à chaque tour. Prévoyez un délai
de conservation des suppressions supérieur aux coupures et au temps de réparation.
Une valeur dont aucune copie ne subsiste ne peut pas être reconstituée.

Lancez `./gradlew demo -Pdemo=merkle` pour observer le retour d’une entrée perdue
sur une sauvegarde sans lecture de la map.

### Protection split brain

Sans réglage, les deux côtés d'une coupure réseau continuent d'écrire, et le retour fusionne les
copies, la dernière écriture gagnant clé par clé. Pour une map qui ne doit pas diverger,
`minClusterSize` exige un nombre minimal de membres de données : un membre qui en voit moins refuse
les opérations protégées de la map avec une `QuorumException`.

```java
LegioConfig config = LegioConfig.builder()
        .map("orders", MapConfig.builder().minClusterSize(3).build())           // écritures protégées
        .map("accounts", MapConfig.builder()
                .minClusterSize(3)
                .quorumOn(MapConfig.QuorumOn.READS_AND_WRITES)                 // lectures aussi
                .build())
        .build();

LegioMap<String, Order> orders = legio.memberMap("orders");
orders.hasQuorum();                    // false : ce membre voit moins de 3 membres de données
try {
    orders.put("o-1", order);
} catch (QuorumException e) {          // rien n'a été écrit ; e.seen(), e.required(), e.map()
    ...
}
```

- **Ce que voit un membre** : les membres de données de sa propre liste (les membres lite ne
  comptent pas), vivants ou suspects, lui compris : ceux où la table des partitions place les
  copies. Un membre en sort une fois déclaré mort, et y revient dès qu'on l'entend de nouveau.
  S'il cesse de répondre, il est déclaré mort après `suspicionTimeout` (5 s) : ce délai évite déjà de
  compter absent un membre en pause GC. Si son processus est tué, sa machine refuse les connexions :
  il est déclaré mort en une seconde environ quand des requêtes lui sont destinées.
- **Choisir N** : la majorité stricte des membres de données (3 sur 5, 2 sur 3) : deux côtés d'une
  coupure ne peuvent pas l'avoir à la fois. La map refuse aussi tant que N membres n'ont pas rejoint
  le cluster au démarrage, et dès que les membres arrêtés font descendre le compte sous N.
- **Ce qui est refusé** (`quorumOn`) : `WRITES` (défaut) protège toute modification, `clear()` et
  les traitements (même ceux qui ne font que lire) ; `READS` protège `get`, `containsKey`, `size`,
  l'itération et les [requêtes](#requêtes), ainsi que les succès du [near cache](#near-cache) ;
  `READS_AND_WRITES` les deux. Jamais refusés : les
  statistiques, `localKeySet()`, les écouteurs, et le trafic interne (copies de secours, migrations,
  indices, réparations Merkle, expiration).
- **Qui vérifie** : l'appelant, avant d'envoyer et à chaque nouvelle tentative (`QuorumException`,
  rien n'est envoyé) ; puis le primaire qui applique l'opération, sous le verrou de partition. Un
  primaire sans quorum refuse une opération sur une clé (`LegioException` : « refused: the primary
  … sees 2 data members, the map needs 3 ») ; pour un lot, une requête ou `size`/`clear`, il renvoie
  ses partitions, et l'appelant échoue en `QuorumException` dès que sa propre vue manque de membres,
  sinon au bout de `operationTimeout`.
- **Garantie** : une opération protégée ne s'applique que sur un membre qui voit au moins N membres
  de données au moment où il l'applique. Avec N à la majorité stricte, une fois la coupure
  constatée, le côté minoritaire n'acquitte aucune écriture d'une map protégée, et au retour la map
  contient exactement les écritures du côté majoritaire.
- **Fenêtre de détection** : pendant les premières secondes d'une coupure, jusqu'à ce que chaque
  côté ait déclaré l'autre mort, les deux côtés se comptent encore et acceptent les écritures ; le
  retour les fusionne comme celles d'une map sans protection. Un `suspicionTimeout` plus court
  réduit la fenêtre, au prix de fausses morts sur un réseau lent. Une garantie stricte demandera le
  mode CP (Raft), plus tard.
- **Avec le reste** : `PASSIVE` refuse les écritures avant tout compte ; `FROZEN` ne change pas le
  compte (il suit la liste des membres, pas la table gelée) ; un membre absent dont la
  réservation (`LEGIO_BASELINE_DELAY_MS`) garde les partitions ne compte pas ; les niveaux
  `QUORUM` et `ALL` comptent les copies d'une partition, ce réglage les membres du cluster : les
  deux s'ajoutent.
- **Maps non protégées** : au retour d'une coupure, les copies se fusionnent (transfert des copies,
  puis comparaison Merkle de fond) et, pour chaque clé écrite des deux côtés, la version au plus grand
  horodatage HLC gagne : l'écriture de l'autre côté est perdue sans erreur, sauf si la map a son
  propre [résolveur de conflits](#conflits-entre-copies).
- **Stockage externe** ([MapStore](#map-devant-une-base-de-données)) : un membre sans quorum pour les
  écritures ne vide pas la file d'écriture différée de la map, même à l'arrêt : l'autre côté a pu
  stocker des valeurs plus récentes des mêmes clés. La file reste copiée et se vide au retour, une
  fois fusionnée. Il ne charge pas non plus une clé pour une opération qu'il refuse.
- **Observer** : `LegioMap.hasQuorum()`, `ClusterInfo.quorums()` (tableau `QUORUM` de `info`,
  champ `quorums` de `GET /info`), carte « Quorum » de la console web, jauges
  `legio_quorum_protected` et `legio_quorum_missing`, et un avertissement dans les logs
  (`Quorum lost for map orders: this member sees 2 data members, it needs 3`).
- Donnez le même réglage à tous les membres : chacun applique le sien. Aucun message réseau ne
  change, mais un membre d'une version antérieure ne vérifie rien quand il est primaire : mettez tous
  les membres à jour avant de compter sur la protection.

`./gradlew demo -Pdemo=split-brain` coupe cinq nœuds 2 | 3 : le côté à deux refuse les écritures de
`orders` et lit encore, le côté à trois écrit, et au retour tous lisent ses valeurs.

### Conflits entre copies

Les copies d'une entrée divergent après une coupure sans protection, pendant les secondes où une
panne n'est pas encore constatée, ou quand une copie a manqué des écritures. Par défaut, la dernière
écriture gagne (plus grand HLC). Un `ConflictResolver` par map choisit autrement :

```java
LegioConfig config = LegioConfig.builder()
        .map("carts", MapConfig.builder()
                .conflictResolver(ConflictResolver.<String, Set<String>>merging((a, b) -> {
                    Set<String> all = new TreeSet<>(a);                // union des deux paniers
                    all.addAll(b);
                    return all;
                }))
                .build())
        .map("bids", MapConfig.builder()
                .conflictResolver(ConflictResolver.<String, Integer>highest(Integer::compare)) // la plus forte enchère
                .build())
        .build();
```

- **Où il s'applique** : partout où deux copies se rencontrent : transfert des copies d'une partition
  (retour d'une coupure, reprise après une panne, arrivée d'un nœud), passation d'une copie par un
  membre qui la quitte, comparaison Merkle de fond, read repair des lectures `QUORUM` et `ALL`. Une
  écriture du primaire envoyée à ses copies de secours n'est pas un conflit : elle remplace la copie,
  comme toute écriture remplace la valeur sur laquelle elle a été faite.
- **Règles du résolveur** : `resolve(clé, plusAncienne, plusRécente)` reçoit les deux versions
  vivantes et différentes (valeur, HLC, auteur), toujours dans cet ordre (HLC, puis auteur), et rend
  la valeur à garder. Il doit être **associatif**, **idempotent** et **déterministe** (ni horloge, ni
  hasard, ni état du membre), et sa valeur doit se sérialiser pareil sur chaque membre (collections
  triées, records) : les copies se rencontrent deux à deux, dans n'importe quel ordre, parfois
  plusieurs fois. Une union, un maximum, des compteurs par membre conviennent ; une moyenne non.
  La commutativité n'est pas demandée : Legio passe toujours les deux versions dans le même ordre.
- **Version du résultat** : une valeur égale (`equals`) à l'une des deux garde sa version ; une
  valeur nouvelle prend la version et l'expiration de la plus récente, si bien qu'une écriture
  postérieure la remplace toujours. Le résultat dépend donc de l'ensemble des copies, pas de leur
  ordre de rencontre. Si le résolveur lève une exception, ou qu'une valeur ne se lit pas, la dernière
  écriture gagne et un avertissement est journalisé.
- **Suppressions** : un résolveur ne voit pas les suppressions. Avec un résolveur, une valeur
  vivante l'emporte sur une suppression, quelle que soit leur date (la suppression est la valeur
  vide de la fusion), sauf la marque d'expiration de la même écriture, qui gagne. Une clé supprimée
  d'un côté d'une coupure revient donc si l'autre côté la garde ; de même, une écriture qui
  réduit la valeur (retirer un article) se fusionne avec une copie qui ne l'a pas vue. Les
  écritures qui ne font que grandir la valeur (`merge`, `compute`) ne perdent rien ; pour retirer
  dans une valeur fusionnée, gardez le retrait dans la valeur (ensemble à retraits observés).
- **Effets** : une fusion qui change la copie d'un membre ne publie aucun événement d'entrée (les
  [écouteurs](#écouteurs-dentrées) ne la voient pas) ; elle envoie aux abonnés le `RESET` de la
  partition, si bien que les [near caches](#near-cache) l'oublient. Les [index](#requêtes) voient
  la valeur fusionnée. Pour une map à écriture différée ([MapStore](#map-devant-une-base-de-données)),
  la valeur gardée est mise dans la file et stockée ; en écriture immédiate, elle n'atteint le
  stockage qu'à la prochaine écriture de la clé.
- **Coût** : sans résolveur (ou avec `latestWins()` nommé), rien ne change, au pas près ; avec, seules
  les copies qui diffèrent désérialisent les deux valeurs, sous le verrou de la partition : gardez
  le résolveur rapide et n'appelez pas le cluster depuis lui.
- **Limites** : donnez le même résolveur à tous les membres de données, qui ont besoin des classes
  des valeurs ; un membre sans résolveur garde la dernière écriture et les copies peuvent rester
  différentes. Une map chiffrée ne peut pas en avoir (les membres ne voient que des valeurs
  scellées) : `MapConfig.build()` le refuse. `ReplicatedMap` garde la dernière écriture ; compteurs et
  ensembles CRDT ont leur propre fusion. Aucun message réseau ne change.

`./gradlew demo -Pdemo=conflicts` remplit le même panier des deux côtés d'une coupure : au retour,
la map avec résolveur garde tous les articles, celle sans résolveur le dernier panier seulement.

### État du cluster

Lire avec `legio.clusterState()` ou `state` dans legio-console. Utiliser `legio.setClusterState(ClusterState.FROZEN)` ou `state FROZEN` pour suspendre les migrations, `PASSIVE` pour interdire aussi les écritures et `ACTIVE` pour reprendre. Attendre la diffusion sur chaque membre avant intervention. Le réglage est en mémoire. Tous les membres doivent être à la version qui le comprend : un membre plus ancien l'ignore.

Les données de `ClusterInfo` sont toujours disponibles. Pour afficher le tableau ci-dessous,
ajoutez `runtimeOnly("io.fginc.legio:legio-reports:$legioVersion")` au membre embarqué.
Sans ce module, `toString()` donne un identifiant court comme `ClusterInfo[shop]`.

```java
System.out.println(legio.clusterInfo().join());
```

```
Cluster 'shop', version <version>, 271 partitions, 1 backup, redundancy SAFE
  MEMBER                           ROLE  STATE  PRIMARIES  BACKUPS  ENTRIES     BYTES  BACKUP ENTRIES  BACKUP BYTES  BLOCKS  BLOCK BYTES
  10.0.0.11:5701 (3f2a9c1e) local  data  ALIVE        136      135      512  48.0 KiB             498      46.7 KiB       2     10.0 KiB
  10.0.0.12:5701 (7b0d44a2)        data  ALIVE        135      136      498  46.7 KiB             512      48.0 KiB       2     10.0 KiB
  10.0.0.13:5701 (c91e0b5f)        lite  ALIVE          0        0        0       0 B               0           0 B       0          0 B
  MAP     ENTRIES     BYTES
  orders     1010  94.7 KiB
```

- `legio.info()` répond tout de suite, sans réseau : membres, table des partitions et stockage du
  nœud local seulement (`?` pour les autres). `legio.clusterInfo()` demande en plus à chaque membre
  de données ce qu'il stocke et l'état de ses copies ; un membre qui ne répond pas dans
  `callTimeout` est affiché `?`, ses copies comptent comme manquantes, et l'appel n'échoue pas.
- **Redondance** : `SAFE` quand chaque partition a ses `LEGIO_BACKUP_COUNT + 1` copies `ACTIVE` ;
  `AT_RISK` avec le nombre de partitions qui en ont moins (trop peu de membres de données, membre
  absent ou muet, copie encore `SYNCING`), et le nombre de blocs de fichiers auxquels il manque une
  copie (`blocksAtRisk`, [détails](#copies-dun-fichier)) ; `NO_DATA_MEMBER` sans membre de données.
- **Copies et époques** : chaque `PartitionInfo` donne l'époque de la partition (elle augmente à
  chaque changement de ses copies) et l'état de chaque copie connue (`copies`) : `SYNCING`
  (récupère ses données), `ACTIVE`, `LEAVING` (ancien détenteur qui transmet encore). Chaque
  `MemberInfo` donne la génération du membre (heure de démarrage de son processus, plus grande à
  chaque redémarrage) et son incarnation.
- Les entrées et octets (clés et valeurs sérialisées, suppressions exclues) sont comptés sur les
  copies primaires (`ENTRIES`, `BYTES`, et les maps) et sur les copies de secours à part.
- `BLOCKS` et `BLOCK BYTES` : blocs des fichiers que garde le membre, copies primaires et de secours,
  déjà comptés dans les colonnes précédentes (voir [Statistiques des blocs](#statistiques-des-blocs)).
- Le résultat est fait de records immuables (`ClusterInfo`, `MemberInfo`, `PartitionInfo`,
  `MapInfo`, `MigrationInfo`) ; le détail par partition (primaire et copies) est dans
  `ClusterInfo.partitions()`, pas dans le tableau. Libellés en anglais, comme les logs.
- `legio-server` : `curl localhost:8080/info` en JSON, `curl 'localhost:8080/info?format=text'` en tableau.
- Dans les deux consoles, `info` interroge tous les membres. Les alias `info --cluster` et
  `info -c` restent disponibles. La console embarquée interactive affiche un résumé local au démarrage.

### Métriques et traces

Chaque `legio-server` expose `GET /metrics` sur son port HTTP, au format texte Prometheus 0.0.4.
Pour un serveur local sans authentification, essayez `curl http://localhost:8080/metrics`.
Si les jetons sont activés, utilisez le jeton opérateur dans l’en-tête `Authorization: Bearer …`
sur HTTPS. Les jetons limités à des maps ne permettent pas cette lecture. Un nœud peut aussi
[envoyer ces mesures par OTLP](docs/guides/metriques-grafana.md).

Configurez une cible par nœud. Ces mesures ne portent aucun nom de map ou de lot ni aucune clé.
Pour obtenir le nombre total d’entrées primaires, utilisez `sum(legio_primary_entries)` sur les
nœuds d’un même cluster. Les copies de secours sont comptées séparément.

| Jauges | Portée |
|---|---|
| `legio_ready` | Nœud prêt (1) ou non (0) |
| `legio_members_alive`, `legio_members_suspect` | Membres vus par ce nœud |
| `legio_partitions_at_risk`, `legio_migrations` | Partitions à risque et migrations vues par ce nœud |
| `legio_file_blocks_at_risk` | Blocs de fichiers sans toutes leurs copies, dans les partitions primaires de ce nœud : à additionner sur les nœuds ([détails](#copies-dun-fichier)) |
| `legio_primary_partitions`, `legio_backup_partitions` | Partitions détenues localement |
| `legio_primary_entries`, `legio_backup_entries` | Entrées locales |
| `legio_primary_bytes`, `legio_backup_bytes` | Octets des clés et valeurs sérialisées locales |
| `legio_quorum_protected`, `legio_quorum_missing` | Réglages de map avec `minClusterSize`, et ceux dont ce nœud ne voit pas le minimum : leurs opérations protégées sont refusées ici ([protection split brain](#protection-split-brain)) ; alerter sur `legio_quorum_missing > 0` |
| `legio_offheap_used_bytes`, `legio_offheap_reserved_bytes`, `legio_offheap_max_bytes` | Mémoire native des [maps hors tas](#stockage-hors-tas) de ce nœud : occupée par les entrées, réservée (ce que le processus prend à côté du tas), limite ; absentes sans map hors tas, la limite aussi sans `LEGIO_OFFHEAP_MAX_BYTES` |
| `legio_file_blocks`, `legio_file_block_bytes` | Blocs des fichiers gardés par ce nœud (copies primaires et de secours, déjà comptés ci-dessus) et leurs octets : sur disque avec `LEGIO_FILES_STORE=disk` ([statistiques](#statistiques-des-blocs)) |
| `legio_batch_running` | Lots coordonnés et durables que ce nœud calcule en ce moment |
| `legio_batch_unsaved_indices` | Indices calculés pour ces lots et pas encore enregistrés |
| `legio_batch_idle_seconds` | Temps depuis le dernier enregistrement du plus lent de ces lots, 0 sans lot |
| `legio_batch_saved_indices_total`, `legio_batch_failed_indices_total`, `legio_batch_redone_indices_total` | Compteurs de ce nœud : indices enregistrés, enregistrés en échec, recalculés après une interruption (au plus) |
| `legio_batch_spare_machines` | Machines qui peuvent encore s’arrêter sans bloquer les lots durables. 0 : plus de marge. Négatif : les lots attendent |
| `legio_voters_absent` | Votants CP fixes que ce nœud ne voit pas |

Les lignes `legio_batch_…` et `legio_voters_absent` n’existent que sur les nœuds qui ont le service des lots : un
`legio-server` avec `LEGIO_CP_VOTERS`, ou un membre avec `Batch.COORDINATION`. [Alertes prêtes à copier](docs/guides/metriques-grafana.md#surveiller-les-lots-durables).

Dans JConsole, connectez-vous au processus local et lisez l’attribut `Snapshot` du MXBean
`io.fginc.legio:type=Node,id="<uuid>"`. L’enregistrement n’ouvre aucun port JMX distant.
En mode embarqué, gardez le résultat de `new NodeMetrics(node).register()` dans un
`try` avec ressources et fermez-le avant le nœud (module `io.fginc.legio.metrics`).

Pour tracer les opérations sur une clé, ajoutez `legio-otel` (module `io.fginc.legio.otel`).
Passez l’instance OpenTelemetry de l’application au constructeur de l’adaptateur.

```java
var config = LegioConfig.builder()
        .mapTracer(new io.fginc.legio.otel.OpenTelemetryMapTracer(openTelemetry))
        .build();
```

Un appel produit un span côté appelant, par exemple `legio.map.Put`, rattaché au contexte
courant et englobant les nouvelles tentatives de routage. Un échec du routage le marque
`ERROR`. Aucune clé, valeur ou exception n’est exportée. L’application choisit le SDK,
l’échantillonnage et l’exporteur. La démo `./gradlew demo -Pdemo=metrics` utilise un exporteur
en mémoire, sans collecteur externe.

`legio-server` peut [envoyer ces traces par OTLP](docs/guides/traces-grafana.md) sans code, une opération sur cent par
défaut, et les rattacher à la trace de l’appelant HTTP.

### Console web

**Legio Observatory** s’ouvre sur `http://<nœud>:8080/` pour chaque serveur. La page est
en lecture seule. Le jar contient aussi les styles, les scripts et les icônes. Avec
`LEGIO_UI=false`, la page et ses mesures locales sont désactivées.

![Legio Observatory sur trois serveurs et une console](docs/images/observatory-clair.jpg)

Le menu de gauche a six entrées, identiques sur le serveur et sur la console.

| Menu | Onglets |
|---|---|
| **Accueil** | État du cluster en une phrase, courbe, derniers événements, répartition des données |
| **Membres** | Liste, Liaisons, Flux, Consensus, et sur la console Redémarrage et Accès |
| **Partitions** | Grille, Équilibre, Transferts |
| **Données** | Maps, Fichiers, et sur la console Structures |
| **Calculs** | Jobs, Tâches, Lots, et sur la console Lancer et Applications |
| **Journal** | Événements observés, avec recherche et export |

Dans **Membres**, cliquez sur un membre pour ouvrir son volet : **Résumé**, **Ressources**,
**Copies** et, sur la console, **Maintenance**. **Copies** montre où sont ses copies de secours ;
**Ses partitions** limite la grille à celles dont il héberge le primaire ou une copie.
Fermez le volet avec la croix ou Échap. **Ctrl K** ou **⌘ K** permet de chercher une page,
un membre, une map applicative ou une partition, par exemple `#270`.

Le bouton **En direct** suspend ou reprend le rafraîchissement toutes les deux secondes.
Le mode clair ou sombre suit celui du système jusqu’au premier choix en bas du menu.
Le graphique affiche jusqu’à 10 minutes, 1 heure ou 24 heures de mesures recueillies
dans cet onglet. À la réouverture, la page récupère aussi les 720 derniers relevés
du service web (environ une heure) et jusqu’à 500 événements dans **Journal**.
Le [guide de l’historique](docs/guides/incidents.md) précise le périmètre et les interruptions.

- **Lectures et écritures** donnent le débit, les erreurs par seconde et les
  latences p50, p95 et p99 des maps sur 30 secondes. Le lien au-dessus de la courbe choisit
  **Java + HTTP**, **Java direct** ou **HTTP**, puis le cluster ou un membre appelant.
  Le [guide de mesure](docs/guides/observatory-http.md) explique la couverture,
  les estimations de latence et la série historique **HTTP du service**.
- **Mémoire JVM** donne le tas utilisé. Le CPU du processus est rapporté au nombre de
  processeurs disponibles. Le graphique reste local. Le volet du membre donne les
  [mesures de la JVM sélectionnée](docs/guides/observatory-jvm.md), même distante.
  Un tiret indique une valeur indisponible.
- **Transferts en cours** compte les copies en cours de transfert vues par le nœud.
  `SAFE` décrit la redondance des données, indépendamment de la latence des lectures.

Dans **Membres**, le type suit l’adresse : c’est le lanceur annoncé par l’attribut `legio.type`
(`Server` ou `Console`). La valeur par défaut `Embedded` désigne une application embarquée
ou un ancien membre qui ne publie pas cet attribut. Le type est indicatif et ne confère
aucun droit. Le rôle, à côté, indique si le membre héberge des données (`données` ou `lite`).
Avec quatre serveurs et une console sans option, vous verrez quatre serveurs de données
et une console lite. Ouvrir Observatory dans un navigateur ne crée aucun membre.

Dans **Membres**, **Ouvrir** affiche la même page sur un autre membre. Dans **Liaisons**,
cliquez sur son adresse. Le serveur propose aussi un sélecteur en haut du menu.
Le nœud courant porte la mention « ce nœud ». Les membres morts ou partis n’ont pas de lien.

- `legio-server` publie son adresse web dans l’attribut `http.url` une fois le port HTTP lié.
  Il utilise son adresse annoncée (`LEGIO_PUBLIC_ADDRESS` ou détectée) et le port réellement pris,
  ou `LEGIO_HTTP_ADVERTISE` derrière un proxy, un NAT ou dans Kubernetes.
- [`legio-console --ui`](legio-console/README.md#interface-web) publie l’adresse de sa page
  dans `legio.console.url`, sans jeton, même en mode lite. Ouvrez d’abord la session dans le
  même navigateur avec le lien de lancement. Sans `--ui`, le membre n’a pas de page web.

- **Membres** : état, partitions primaires, copies, entrées et volume. **Toutes les colonnes** ajoute
  le détail du stockage. Sous la liste : copies de secours, quorum (maps protégées par `minClusterSize`),
  placement et membres réservés.
- **Partitions** : grille des 271 partitions colorées par primaire, en transfert hachurées, copies
  manquantes encadrées de rouge. Un clic donne le primaire et les copies. La case **Numéros** affiche
  le numéro de chaque partition. L’onglet **Équilibre**
  [compare le nombre de primaires, le volume et l’activité](docs/guides/observatory-partitions.md)
  et donne accès aux partitions les plus chargées.
- **Maps** : entrées, taille, statistiques (lectures, écritures, expirations, évictions), entrées
  triées par clé avec filtre et pages de 50, lecture d'une clé (`string`, `long`, `int`, `uuid`).
  Les valeurs sont rendues depuis leur forme stockée, sans les classes de l'application :
  `Order[id=42, city="Lyon", lines=[Line[sku="A-1", quantity=2]]]`. Une map chiffrée côté client est
  marquée « chiffré » : sans ses clés, le nœud ne montre ni les valeurs ni les clés (des HMAC).
- **Fichiers** : arborescences de `LegioFiles.on(legio, nom)`, répertoires, téléchargement.
- **Calculs** : les jobs en cours et ceux terminés depuis moins de 10 minutes. Sélectionnez
  une étape dans le graphe pour consulter les relances et accéder aux partitions lentes.
  L’onglet **Lots** montre, pour chaque lot durable, [ce qui est enregistré et ce qu’un arrêt coûterait](legio-batch/README.md#suivre-un-lot-et-mesurer-le-risque).

Dans **Membres → Flux**, saisissez le nom d’une map, le type et la clé, puis cliquez sur
**Suivre**. Le schéma indique la partition, le primaire et les secours prévus. Lancez une
lecture ou une écriture depuis une autre console pour voir les compteurs évoluer. En cas de
changement de primaire, le diagramme TCP suit le nouveau membre. Ses débits incluent tout
le trafic mesuré entre les membres. [Essayer le suivi et interpréter les mesures](docs/guides/observatory-flux.md).

Dans **Membres → Liaisons**, le nœud qui sert la page voit les autres membres par
groupes de huit. Chaque fiche donne le rôle, l’état SWIM et, si déclarés, la zone, le rack et
l’hôte. Pour chaque paire primaire/secours, « ici » compte les partitions dont le nœud local
héberge le secours et « chez ce pair » celles dont il est primaire. Ce décompte décrit le
placement prévu. L’onglet **Partitions** indique si une copie est encore en cours de synchronisation.

Les pointillés gris indiquent que le nœud connaît le pair. **Tester les liaisons** lance un
[ping direct par pair affiché](legio-server/README.md#diagnostic-réseau) en état `ALIVE` ou
`SUSPECT`. Un trait vert indique une réponse, un trait rouge discontinu un échec du test.
La durée mesure l’aller-retour depuis le nœud, traitement compris. L’heure de départ et les
résultats restent visibles une minute. Le rafraîchissement ne relance aucun test. Pour tester
le sens inverse, ouvrez la console du pair via son adresse et relancez le test depuis ce membre.

Ici, un des serveurs est figé : son ping échoue alors que les autres membres répondent.

![Des pings réussis et un échec depuis le même nœud](docs/images/console-network.png)

![Primaire et copie de la partition sélectionnée](docs/images/observatory-partitions.jpg)

Démo : `./gradlew demo -Pdemo=web-console -Pserve=600` (trois membres, des commandes, une map
chiffrée et des fichiers ; la console reste ouverte 600 s, son adresse est affichée). Pour un outil
local ou une démo, `HttpApi.local(legio)` (module `legio-server`) sert la même API et la même console
sur la boucle locale, sans authentification.

Sur `legio-server`, utilisez `https://` lorsque TLS est actif. Si les droits HTTP sont actifs
(`LEGIO_HTTP_TOKEN` ou `LEGIO_HTTP_CLIENTS`), la console (`/` et `/ui/`) et les routes globales
(`/info`, `/members`, `/metrics`, `/cluster/state`, `/cluster/persistence`, `/api/files`, `/api/network`, `/api/observatory`, `/api/datasets`, `/applications`) exigent le jeton
opérateur dans l’en-tête `Authorization: Bearer <jeton>` ; les sondes `/health/…` restent ouvertes.
`/api/maps`, que la console appelle pour la page **Données**, suit les droits par map de l'identité : un
client de `LEGIO_HTTP_CLIENTS` y voit ses maps, mais la console elle-même lui répond 403.
La console ne propose pas de formulaire de connexion. Il faut donc fournir cet en-tête à chaque
requête, par exemple via un proxy qui authentifie lui-même les utilisateurs.

API JSON (en lecture seule, utilisable par des outils ; erreurs en `{"error":"..."}`) :

| Route | Réponse |
|---|---|
| `GET /info` | État du cluster : membres, partitions, transferts, maps (voir [État du cluster](#état-du-cluster)) |
| `GET /api/maps` | `{"complete":true,"maps":[{"name":"orders","entries":1010,"bytes":96973,"system":false}]}` ; `system` pour les maps internes `__legio…` |
| `GET /api/maps/<map>` | `{"name":"orders","stats":{"entries":…,"backupEntries":…,"memoryBytes":…,"hits":…,"misses":…,"hitRatio":…,"puts":…,"removals":…,"expirations":…,"evictions":…}}` |
| `GET /api/maps/<map>/entries?offset=0&limit=50&q=texte&cursor=…` | Page d'entrées prises dans l'ordre de lecture de la map (partition, puis clé stockée) et triées par clé dans la page, `q` filtre les clés qui le contiennent : `{"total":1010,"matched":1010,"offset":0,"limit":50,"encrypted":false,"next":"AAAAAwE…","entries":[{"key":"\"A-42\"","value":"Order[…]","keyBytes":6,"valueBytes":40,"encrypted":false,"error":null,"truncated":false}]}` ; `matched` vaut `null` avec `q` si la requête utilise un curseur ou si la lecture n’atteint pas la fin de la map ; `next`, à repasser en `cursor`, donne la page suivante (`null` à la fin) ; `limit` ≤ 500, texte coupé à 2 000 caractères |
| `GET /api/maps/<map>/entry?key=A-42&type=string` | Une entrée, lue sur son primaire (compte comme une lecture), ou 404 ; `type` : `string`, `long`, `int`, `uuid` |
| `GET /api/files` | `{"trees":["docs"]}` |
| `GET /api/datasets/jobs` | `{"jobs":[{"id":"…","submitter":"<uuid>","coordinator":"<uuid>","status":"RUNNING","submitted":"2026-12-21T10:15:30.123Z","updated":"…","done":6,"tasks":10,"error":null,"stages":[{"id":0,"description":"6 slices → shuffle 0 (hash, 4 partitions)","partitions":6,"tasks":6,"done":6,"doneBy":[{"uuid":"…","host":"10.0.0.11","port":5701,"tasks":3}]}]}]}` ; `datasets.jobs()`, les plus récents d'abord |
| `GET /api/files/<arbre>?path=rapports/2026` | `{"tree":"docs","path":"rapports/2026","entries":[{"name":"q4.pdf","path":"rapports/2026/q4.pdf","directory":false,"size":18342,"modified":"2026-12-20T10:15:30Z"}]}` |
| `GET /api/files/<arbre>/download?path=rapports/2026/q4.pdf` | Le fichier, en flux |
| `GET /api/files/<arbre>/stats` | `{"tree":"docs","stats":{"fileBlocks":9,"storedBlocks":4,"sharedBlocks":3,"pendingGenerations":0,"deduplicationRatio":2.25}}` ([statistiques des blocs](#statistiques-des-blocs)) |

Une page d'entrées lit la map page par page, jamais entière : elle lit les entrées qu'elle saute
(`offset`) et celles qu'elle rend. Pour aller loin dans une grosse map, repassez `next` en
`cursor` plutôt qu'un grand `offset` ; un filtre qui retient peu d'entrées peut lire loin.

### Topologie

Chaque nœud peut dire où il tourne : sa zone (centre de données, zone de disponibilité), sa baie
dans la zone, et sa machine (l'hôte, ou le nœud Kubernetes). Les copies d'une partition vont alors
sur des hôtes différents, puis des baies et des zones différentes, autant que les membres le
permettent : avec `LEGIO_BACKUP_COUNT=1` et au moins deux zones, la perte d'une zone entière
n'emporte qu'une copie de chaque partition.

```bash
LEGIO_ZONE=eu-west-1a LEGIO_HOST=machine-7 java -jar legio-server.jar
```

```java
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .topology(Topology.of("eu-west-1a", "machine-7"))   // ou new Topology(zone, baie, hôte)
        .build());
```

- **Sans chef.** Chaque membre calcule la même table depuis la même liste de membres : le primaire
  reste le premier du classement par rendezvous hashing, chaque copie de secours est le mieux classé
  des membres qui partagent le moins d'hôtes, puis de baies, puis de zones avec les copies déjà
  choisies. Les primaires ne bougent donc pas quand la topologie est déclarée.
- **Sans topologie, rien ne change** : la table est exactement celle d'avant. Une seule zone avec des
  hôtes distincts donne aussi la même table.
- **Tous ou personne.** La topologie ne compte que si tous les membres de données en déclarent une.
  Sinon elle est ignorée (`info().placement().undeclared()` nomme les membres sans topologie, un
  avertissement est logué).
- **Placement dégradé.** Avec moins de zones (ou d'hôtes) que de copies, deux copies partagent
  forcément une zone : la partition est comptée dans `placement().degradedPartitions()`, un
  avertissement est logué, et le placement reste le meilleur possible (hôtes distincts d'abord). Une
  seule zone déclarée n'est pas une dégradation.
- **Où le voir** : colonne `TOPOLOGY` et ligne `Placement:` de `info()` / commande `info` de la
  console, `placement` et `topology` dans `GET /info`, carte « Topologie » de la console web,
  métriques `legio_placement_topology_aware`, `legio_placement_degraded_partitions`,
  `legio_placement_undeclared_members`, `legio_topology_zones`, `legio_topology_hosts`.
- La topologie voyage dans l'attribut de membre réservé `legio.topology` ; elle compte dans les 32
  attributs d'un membre. La changer déplace des copies, comme l'arrivée d'un membre.
- Kubernetes : le chart Helm déclare le nœud de chaque pod comme hôte, et sa zone quand le label
  `topology.kubernetes.io/zone` est sur le pod (voir [le chart](charts/legio/README.md#topologie)).
- Limite : des zones de tailles très différentes chargent plus les membres des petites zones. Avec
  deux zones, dont une d'un seul membre, ce membre reçoit une copie de presque chaque partition :
  gardez des zones de tailles voisines.

Démo : `./gradlew :legio-examples:run -Pdemo=topology`.

### Membre « lite »

Un membre « lite » fait partie du cluster (liste des membres, table des partitions) et envoie chaque
opération directement au nœud qui possède la clé, mais ne stocke aucune partition : son démarrage
et son arrêt ne déplacent aucune donnée. C'est le bon choix pour une application qui redémarre
souvent (déploiements, autoscaling) : elle embarque Legio en membre « lite »
(`LegioConfig.builder().liteMember(true)`), et les données vivent sur des membres de données stables,
par exemple des conteneurs `legio-server`. `legio.localMember().lite()` indique le rôle du nœud.

Il faut au moins un membre de données : dans un cluster qui n'a que des membres « lite », chaque
opération échoue au bout de `operationTimeout` avec « No data member in the cluster ».

### Mode CP (Raft)

Pour les structures CP, installez [`legio-cp`](legio-cp/README.md) sur tous les votants et tous
les membres appelants. Avec la sélection automatique, cela comprend tous les membres de données
susceptibles de remplacer un votant. Le serveur et la console incluent ce module.
Chaque membre configuré avec `cpMemberCount` positif ou `cpVoters` doit disposer de
[`legio-raft`](legio-raft/README.md). Les modules `legio-cp` et `legio-coordination`
l’apportent à l’exécution. Sur un votant de stockage qui réplique uniquement le
registre des moteurs, ajoutez `legio-raft` au cœur. Le stockage sans CP reste inchangé.

Le reste de Legio privilégie la disponibilité (AP) : pendant une coupure réseau, chaque côté continue
d'écrire et les copies se réconcilient après. Le mode CP sert là où deux membres ne doivent jamais
être en désaccord, par exemple un verrou qui protège une ressource externe : ses structures restent
justes malgré les pannes et les coupures, au prix d'une majorité de membres CP joignables. Sans
majorité, elles sont indisponibles, jamais fausses.

```java
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .cpMemberCount(3) // ou LEGIO_CP_MEMBERS=3, la même valeur sur tous les membres
        .build());
legio.cp().enabled();     // true
legio.cp().groups();      // les groupes Raft vus par ce membre : rôle, terme, leader, membres CP
```

Pour choisir les votants par identifiant, utilisez `cpVoters("A", "B", "D")` ou
`LEGIO_CP_VOTERS=A,B,D` sur chaque membre. Ce mode inclut les membres sans partitions et fixe la composition des groupes.
Il active le registre utilisé par [les jobs Dataset avec reprise](legio-dataset/README.md#reprendre-un-job-après-la-perte-de-c).
Tous les votants doivent se rencontrer à la formation. Aucun remplaçant automatique
ne prend la place d’un votant perdu. Les règles suivantes décrivent le mode automatique.

- **Membres CP.** Les `cpMemberCount` premiers membres de données arrivés dans le cluster (ordre de
  démarrage, puis uuid) tiennent les groupes Raft ; les autres membres, « lite » compris, utilisent
  les structures en envoyant chaque opération au leader. 3 membres CP supportent la perte d'un, 5 celle
  de deux.
- **Formation.** Les groupes se forment quand les premiers membres sont d'accord sur leur liste
  depuis une seconde et que tous les membres de données ont annoncé leur identifiant Raft (attribut
  réservé `legio.cp`, invisible dans `memberAttributes()`). Un membre qui a vu des groupes formés
  les rejoint et n'en forme jamais d'autres, même redémarré sur son disque : une coupure qui isole les
  membres CP laisse l'autre côté sans groupes, donc sans écriture CP, jusqu'au retour du réseau.
  Démarrer les membres CP ensemble, sur un réseau sans coupure : des membres qui n'ont jamais vu de
  formation (deux moitiés de cluster démarrées séparées, par exemple) forment leurs propres groupes.
- **Panne.** Un leader perdu est remplacé en 1 à 2 s par élection (avec pré-vote : un membre isolé
  ne trouble pas les autres en revenant). Un membre CP mort ou parti est retiré, puis remplacé par
  le premier membre de données qui ne l'est pas, un changement à la fois.
- **Disque.** Avec des [maps persistantes](#maps-persistantes), le terme, le vote et le journal de
  chaque groupe vont sous `<persistenceDir>/raft`, synchronisés avant chaque réponse : un membre CP
  redémarré reprend sa place. Sans disque, un membre redémarré revient vide, comme un nouveau membre,
  et le membre perdu est remplacé. Une écriture interrompue en fin de journal (coupure de courant
  avant l'accusé) est ignorée au redémarrage ; tout autre dégât (CRC faux au milieu du journal, fichier
  de vote ou de snapshot illisible) et toute erreur d'écriture ou de synchronisation arrêtent le
  groupe sur ce membre, pour de bon : il ne vote plus, n'accuse plus, ne mène plus, son rôle dans
  `legio.cp().groups()` devient `FAILED` et le journal dit pourquoi (niveau ERROR). Les autres membres
  CP continuent sans lui ; réparer le disque, puis redémarrer le membre.
- **Snapshots.** Toutes les `LEGIO_CP_SNAPSHOT_ENTRIES` entrées, un groupe prend un snapshot de son
  état et coupe son journal ; un membre en retard le reçoit par morceaux de 64 Kio.

Démo : `./gradlew demo -Pdemo=cp-raft`.

#### Verrous, compteurs et sémaphores CP

Avec des membres CP (`cpMemberCount`), `legio.cp()` donne trois structures tenues par Raft,
utilisables depuis tout membre (membre CP ou non) ; sans membres CP, ces méthodes lèvent
`IllegalStateException` :

```java
CpSubsystem cp = legio.cp();

FencedLock lock = cp.lock("commandes");
long jeton = lock.lock();                // jeton de fencing, strictement croissant
try {
    stockage.ecrire(enregistrement, jeton); // le stockage refuse un jeton plus petit que le plus grand vu
} finally {
    lock.unlock();
}

CpAtomicLong numeros = cp.atomicLong("numeros");
long n = numeros.incrementAndGet();      // get, set, addAndGet, getAndAdd, compareAndSet

CpSemaphore connexions = cp.semaphore("connexions");
connexions.init(10);                     // le premier init gagne, les autres ne changent rien
if (connexions.tryAcquire(1, Duration.ofSeconds(2))) {
    try { /* ... */ } finally { connexions.release(1); }
}
```

- **Jeton de fencing.** Aucun verrou ne garantit que son détenteur le tient encore quand il agit :
  une longue pause GC ou une coupure réseau peut lui faire perdre le verrou pendant qu'il croit le
  tenir. `lock()` rend donc un jeton (l'index Raft de la commande qui accorde le verrou) qui croît
  strictement d'un propriétaire au suivant : passez-le à chaque écriture vers la ressource gardée,
  qui retient le plus grand jeton vu et refuse les plus petits. `tryLock(Duration)` rend
  `FencedLock.INVALID_FENCE` (0) si le verrou reste pris.
- **Réentrant** pour le même thread du même membre (même jeton, un `unlock()` par `lock()`).
- **Sessions CP.** Les verrous et les permis appartiennent à la session CP du membre, ouverte au
  premier usage et entretenue en arrière-plan (un heartbeat tous les tiers du TTL, tant que le
  membre tient quelque chose ou s'en est servi depuis moins d'un TTL). Si le membre meurt ou reste
  coupé de la majorité des membres CP pendant `cpSessionTtl` (30 s par défaut,
  `LEGIO_CP_SESSION_TTL_MS`), la session expire : ses verrous sont libres, ses permis reviennent au
  sémaphore, et un `unlock()` tardif lève `IllegalMonitorStateException`. Un arrêt propre
  (`shutdown()`) ferme la session tout de suite. Une élection de leader n'expire aucune session :
  le temps sans leader ne compte pas. Le TTL se mesure sur le temps du journal Raft, que chaque
  leader fait avancer avec son horloge monotone : une horloge murale réglée en avance ou en
  retard (à la main, par NTP) ne fige ni n'accélère l'expiration. Un `lock()` ou un `acquire()` qui échoue (délai dépassé alors
  que la commande a pu s'appliquer, thread interrompu) ne laisse rien de pris : le membre rend en
  arrière-plan ce qui a pu lui être accordé. La session porte un secret tiré au hasard : un autre
  membre ne peut pas libérer ses verrous.
- **Une seule application.** Chaque commande porte (session, séquence) : une commande renvoyée
  après un échec (le leader est tombé avant de répondre) est appliquée une fois.
- **Coût.** Chaque écriture est une commande Raft (un aller-retour vers la majorité) ; `get()`,
  `isLocked()` et `availablePermits()` sont des lectures linéarisables sans entrée de journal. Un
  thread qui attend un verrou ou des permis prend place dans une file, dans le groupe : une seule
  commande, quelle que soit l'attente, et il est servi dans l'ordre d'arrivée dès que le verrou ou
  les permis se libèrent (pas de sondage).

`./gradlew demo -Pdemo=cp-lock` : deux membres se disputent un verrou qui garde une ressource ; le
détenteur est tué (`kill -9`), l'autre obtient le verrou après le TTL avec un jeton plus grand, et la
ressource refuse l'écriture retardée qui porte l'ancien jeton.

#### Maps CP et transactions

`legio.cp().map(nom)` donne une `CpMap<K, V>` : une petite map répliquée par Raft, que tous les
membres voient pareil. Ce n'est pas une `LegioMap` (qui reste AP et répartie) : chaque membre CP
tient la map entière en mémoire et chaque écriture passe par le leader, donc à réserver aux petites
données qui ne doivent jamais diverger (soldes, configuration, attributions).

```java
CpMap<String, Long> comptes = legio.cp().map("comptes");
comptes.put("alice", 100L);                  // rend l'ancienne valeur
comptes.compareAndSet("bob", null, 0L);      // null attendu : clé absente
comptes.transact(tx -> {                     // plusieurs clés, tout ou rien
    long a = tx.get("alice");
    tx.put("alice", a - 10);
    tx.put("bob", tx.get("bob") + 10);
});
```

- **Opérations.** `get`, `containsKey`, `size` et `keySet` sont des lectures linéarisables (ReadIndex,
  sans entrée de journal) ; `put`, `remove` et `compareAndSet` sont des écritures. Clés et valeurs
  passent par le sérialiseur du nœud ; deux valeurs sont égales quand leurs octets le sont.
- **Transactions optimistes.** Chaque lecture d'une transaction rapporte la valeur et la version de
  la clé (l'index du journal qui l'a écrite) ; les écritures restent dans la transaction. À la fin,
  une seule commande porte les versions lues et les écritures : le groupe l'applique entière si
  aucune version n'a changé, sinon la refuse entière, et la transaction recommence après une courte
  pause aléatoire, jusqu'à 20 fois (`transactAndGet(essais, ...)`), puis lève
  `CpConflictException`. Les transactions sont sérialisables. Une transaction qui ne fait que lire
  ne passe pas par le journal.
- **Pièges.** La fonction peut tourner plusieurs fois : pas d'effet de bord. Une exception l'annule
  (rien n'est appliqué) et remonte. Ses lectures peuvent venir d'instants différents : si elles
  semblent incohérentes, la validation échoue et elle recommence ; n'agir qu'après son retour.
- **Plusieurs maps.** Toutes les maps CP vivent dans le même groupe Raft (`legio.cp.maps`) :
  `tx.on(autreMap)` étend la transaction à une autre map, validée avec elle.
- **Idempotence.** Chaque écriture porte un identifiant de transaction. Sans réponse à temps, elle
  est soumise de nouveau avec le même identifiant (3 fois) et le groupe ne l'applique qu'une fois ;
  il garde la réponse 5 minutes, dans la limite de 10 000 réponses et 4 Mio (la réponse d'un `put`
  contient la valeur remplacée). Au-delà, les plus anciennes sont oubliées : une soumission répétée
  dont la réponse a pu être oubliée n'applique rien. Dans ce cas, et si aucune soumission n'obtient
  de réponse, la `LegioException` dit que l'écriture a pu être appliquée ou non : relire avant de
  recommencer.

Démo : `./gradlew demo -Pdemo=cp-transactions`.

### Sérialiseurs

Clés et valeurs sont écrites dans un format compact : un identifiant de type (1 octet en général),
puis la valeur, entiers en longueur variable. Seule la JVM qui lit une valeur la désérialise ; les
nœuds qui la stockent n'ont pas besoin de ses classes.

| Valeurs | Format |
|---|---|
| `null`, `Boolean`, `Byte`, `Short`, `Character`, `Integer`, `Long`, `Float`, `Double`, `String`, `byte[]` | Compact, intégré |
| `UUID`, `BigInteger`, `BigDecimal`, `Instant`, `LocalDate`, `LocalTime`, `LocalDateTime`, `OffsetDateTime`, `ZonedDateTime`, `Duration`, `Period`, `Optional` | Compact, intégré |
| Toute `List`, tout `Set`, toute `Map` de valeurs supportées | Relues en `ArrayList`, `LinkedHashSet`, `LinkedHashMap` (ordre d'itération gardé) |
| Records et enums | Compact, sans sérialisation Java ; nom de classe dans les octets, ou identifiant si enregistré |
| Classe avec un `TypeSerializer` enregistré | Ce qu'écrit le sérialiseur, précédé de son identifiant |
| Autre objet `Serializable` | Sérialisation Java, si elle n'est pas désactivée |

```java
LegioConfig config = LegioConfig.builder()
        .registerType(Order.class, 100)          // record : identifiant stable au lieu du nom de classe
        .registerType(Status.class, 101)         // enum : écrit par nom de constante
        .typeSerializer(new MoneySerializer())   // autre classe : TypeSerializer<Money>, identifiant 102
        .javaSerialization(false)                // refuse la sérialisation Java, à l'écriture et à la lecture
        .build();
```

- **Identifiants** : à partir de 64 (en dessous, réservés à Legio), un octet jusqu'à 127. Chaque JVM
  qui lit ou écrit le type doit l'enregistrer avec le même identifiant. Un identifiant fait partie
  du format stocké : ne le réutilisez jamais pour un autre type. Un identifiant inconnu à la lecture
  donne une erreur qui le nomme.
- **Records sans enregistrement** : écrits avec leur nom de classe complet, rechargé à la lecture par
  le chargeur de classes du thread puis celui de Legio. Renommer ou déplacer la classe rend les
  valeurs déjà écrites illisibles ; enregistrer un identifiant l'évite et économise les octets du nom.
- **Évolution d'un record** : chaque composant est écrit avec son nom et sa longueur ; la lecture
  associe par nom et passe par le constructeur canonique (qui peut compléter ou refuser des valeurs).
  - composant ajouté depuis l'écriture : `null`, `0` ou `false` ;
  - composant retiré : ignoré, même si son type n'existe plus chez le lecteur ;
  - composants réordonnés : sans effet ;
  - composant **renommé** : c'est un retrait plus un ajout, la valeur est perdue ;
  - composant dont le **type change** : erreur à la lecture qui nomme le composant (gardez l'ancien
    nom pour l'ancien type, donnez un nom nouveau au nouveau).
- **Enums** : écrits par nom de constante ; ajouter ou réordonner des constantes est sans risque,
  renommer ou retirer une constante encore stockée donne une erreur à la lecture.
- **Accès** : dans une application modulaire, un record non public doit être dans un paquet ouvert
  au module `io.fginc.legio` (`opens ... to io.fginc.legio`).
- **Profondeur** : 256 niveaux d'imbrication au plus (collections, `Optional`, records, types
  enregistrés). Au-delà, l'écriture échoue, et des octets plus profonds sont refusés à la lecture.
- **Clés** : deux clés sont égales si leurs octets le sont. Évitez `HashSet` et `HashMap` comme clés
  (l'ordre d'itération, donc les octets, peut différer pour deux valeurs égales).
- **Sérialisation Java** : en dernier recours pour les objets `Serializable` sans autre format.
  `javaSerialization(false)` (ou `LEGIO_JAVA_SERIALIZATION=false`) la refuse : l'écriture échoue avec
  le nom de la classe, la lecture d'une valeur écrite ainsi aussi. Cela tient aussi la
  désérialisation Java, et le code qu'elle peut exécuter, hors de la JVM. Activée, la lecture
  n'accepte que les classes de sa liste d'autorisation : le JDK (`java.base`), Legio, les types
  enregistrés et `LEGIO_JAVA_SERIALIZATION_ALLOW` (voir [Sécurité](#sécurité)).
- **Rendu texte** (`Serializer.describe`, utilisé par la console web et `LegioMap.describeEntries()`) :
  avec [legio-reports](legio-reports/README.md), le sérialiseur par défaut lit la structure stockée sans charger de classe ni exécuter de code
  d'application (records et enums nommés par leur nom simple, valeurs Java sérialisées par leur seul
  nom de classe) ; un type à `TypeSerializer` enregistré sur la JVM est lu par lui et montré par son
  `toString()`. Un sérialiseur personnalisé rend par défaut `fromBytes(...).toString()`.

Pour une commande typique (record de 6 composants, 3 lignes, `BigDecimal`, `UUID`, enum) : 215 octets
enregistrée, 304 sans enregistrement, 1 030 en sérialisation Java ; écriture puis lecture en
1,2 µs, 2,3 µs et 15 µs.

### Calcul distribué

Pour un membre embarqué, ajoutez [`legio-compute`](legio-compute/README.md) et
activez le moteur avec `LegioConfig.builder().service(ClusterExecutor.SERVICE).build()`.
Le serveur et la console activent Dataset, qui demande aussi le calcul.
Pour utiliser seulement `legio.compute().query(...)` ou `legio.applications()`,
la présence du module suffit. Elle ne rend pas le membre éligible à l’exécution des tâches.
Pour les jobs nommés, activez le service sur tous les membres de données.

`legio.executor()` exécute des tâches sur les membres du cluster. Il n'y a pas de driver : n'importe
quel membre, « lite » compris, soumet une tâche et suit son résultat. Une tâche est un `Mandatum<R>`,
une lambda sérialisable qui reçoit un `TaskContext` (le nœud qui l'exécute, ses maps).

```java
ClusterExecutor executor = legio.executor();

CompletableFuture<Integer> n = executor.submit(ctx -> ctx.map("orders").size());   // un exécuteur disponible
CompletableFuture<Member> m = executor.submitToMember(member, TaskContext::member); // ce membre-là
Map<Member, CompletableFuture<String>> all = executor.broadcast(ctx -> ctx.member().host());

// Sur le primaire de la clé : la lecture et l'écriture de la clé ne passent pas par le réseau.
CompletableFuture<Order> o = executor.submitToKeyOwner("orders", "A-42",
        ctx -> ctx.<String, Order>map("orders").get("A-42"));

// Les clés dont ce membre est primaire, lues dans sa mémoire : par exemple dans une tâche diffusée.
CompletableFuture<Integer> local = executor.submitToMember(member, ctx -> ctx.map("orders").localKeySet().size());

// Map/reduce : la fonction tourne sur le primaire de chaque partition, sans transférer les entrées ;
// les résultats par partition sont combinés ici.
PartitionMapper<String, Integer, Long> sum = entries -> entries.mapToLong(Map.Entry::getValue).sum();
long total = executor.aggregate("scores", sum, Long::sum).join();
```

- **Placement.** `submit` répartit les tâches entre les exécuteurs annoncés, y compris les
  membres « lite » actifs. `submitToKeyOwner` exige que le primaire dispose du calcul.
  Une agrégation préfère le primaire et peut lire ses entrées à distance.
- **Exécution.** Chaque tâche tourne sur son propre thread virtuel, jamais sur un thread du transport ;
  au plus `LEGIO_TASK_CONCURRENCY` tâches à la fois par nœud, les autres attendent leur tour. Quand
  tous les créneaux sont pris, les files en attente passent à tour de rôle : une par dataset ou par
  lot, et une pour l'ensemble des appels simples (`submit`, `aggregate`, `broadcast`) d'un même membre.
  Une tâche qui attend une sous-tâche avec `get()` ou `join()` rend son créneau pendant l'attente. Ce
  n'est pas le cas avec `CompletableFuture.allOf` : attendez alors chaque future séparément.
- **Pannes.** Si le membre qui exécute une tâche quitte le cluster (crash ou arrêt), `submit` la
  relance sur un autre membre et `submitToKeyOwner` sur le nouveau primaire de la clé : une tâche
  s'exécute **au moins une fois**, et deux fois si son membre n'était que coupé du réseau ; rendez-la
  idempotente. `submitToMember` et `broadcast` échouent pour ce membre au lieu de déplacer la tâche.
- **Pas d'attente sans fin.** Le membre qui a fini une tâche renvoie son résultat jusqu'à ce que
  l'appelant le reçoive, et l'appelant demande où en est la tâche quand il n'en a pas de nouvelles
  depuis `callTimeout`. Si le membre ne connaît plus la tâche (il a redémarré), ou ne répond plus
  depuis `operationTimeout` tout en restant dans le cluster (lien coupé), la tâche est relancée
  ailleurs, ou, pour `submitToMember` et `broadcast`, le future échoue avec une
  `UnknownOutcomeException` : la tâche a pu s'exécuter.
- **Map/reduce exact.** `aggregate` envoie une sous-tâche par membre de données, pour les partitions
  dont il est primaire. Un membre ne rend que les partitions dont il est resté primaire du début à la
  fin du calcul ; les résultats sont rangés par numéro de partition, le premier gagne, et les
  partitions manquantes sont recalculées sur leur nouveau primaire. Aucune partition n'est comptée
  deux fois ni oubliée, même si un nœud tombe pendant le calcul.
- **Agrégation détachée.** Pour que le cluster additionne aussi les sous-totaux après
  l’arrêt du client, soumettre `JobDefinition.of(Mandatum.aggregate("scores", sum, Long::sum))`
  avec [`submitDetached`](#calcul-détaché). Le réducteur et ses captures voyagent avec la tâche.
  Voir [le guide de calcul](docs/guides/calcul.md).
- **Erreurs, délais, annulation.** Une exception levée par la tâche fait échouer le `CompletableFuture`
  avec cette exception. Sans membre qui accepte la tâche avant `operationTimeout`, il échoue avec une
  `LegioException`. Annuler le future (`cancel`) ou le terminer autrement (`orTimeout(30, SECONDS)`)
  interrompt la tâche sur son membre, au mieux.
- **Classes.** Les tâches sont copiées par sérialisation Java, même avec
  `LEGIO_JAVA_SERIALIZATION=false` (ce réglage ne concerne que les valeurs) : tout ce qu'elles
  capturent doit être `Serializable`, et leurs classes doivent être présentes sur chaque membre (c'est le cas en mode
  embarqué, où chaque membre est l'application elle-même). Les résultats passent par le `Serializer`
  configuré. Pour fournir des classes à la demande, voir `applications()` ci-dessous.

#### Exécuter des tâches Java avec ExecutorService

`legio.executorService()` crée un adaptateur indépendant qui répartit des `Callable` et
des `Runnable` sur les membres de données. Le même code métier peut recevoir un exécuteur
Java local ou celui de Legio. La [démo](legio-examples/src/main/java/io/fginc/legio/examples/compute/ExecutorServiceDemo.java)
compare les prix calculés en local et dans deux autres JVM avec `./gradlew demo -Pdemo=executor-service`.

```java
record Prix(int quantite, long centimes) implements Callable<Long>, Serializable {
    public Long call() {
        return quantite * centimes;
    }
}

try (ExecutorService service = legio.executorService()) {
    Future<Long> prix = service.submit(new Prix(3, 80));
    long total = prix.get(10, TimeUnit.SECONDS); // 240
}
```

- **Transport.** La tâche et les objets capturés doivent être sérialisables en Java.
  Une lambda ordinaire typée `Callable` ou `Runnable` ne suffit pas. Pour une lambda,
  utilisez par exemple `(Callable<Long> & Serializable) () -> 240L`. Installez les classes
  sur tous les membres et autorisez les classes applicatives avec `javaSerializationAllow`.
  Les résultats passent par le sérialiseur du membre. Dans `submit(runnable, résultat)`,
  la valeur fournie par le client reste locale.
- **Refus et erreurs.** Une capture non sérialisable provoque une `RejectedExecutionException`
  avant tout envoi, y compris pour un lot. Le client ne lance jamais la tâche en secours.
  Une classe absente ou refusée par le membre peut encore faire échouer le calcul à distance.
  `submit` rend l’erreur accessible par `Future.get()` et `execute` la journalise.
  Comme avec `ClusterExecutor.submit`, une panne peut entraîner plusieurs exécutions.
- **Lots.** `invokeAll` rend les résultats dans l’ordre des tâches. `invokeAny` rend
  le premier succès et demande l’arrêt des tâches restantes. Les variantes avec délai
  incluent le temps de préparation du lot. Les tâches sont toutes sérialisées avant
  le premier envoi, donc découpez les lots volumineux.
- **Annulation.** Un délai dépassé sur `Future.get` termine seulement l’attente.
  `cancel(false)` laisse une tâche démarrée poursuivre son travail. `cancel(true)` et
  `shutdownNow()` demandent une interruption à distance, sans garantie d’arrêt immédiat.
  Le code de la tâche doit coopérer et ses éventuels effets de bord peuvent subsister.
- **Fermeture.** Chaque `Future` appartient à la JVM cliente. `shutdown()` refuse les
  nouvelles tâches et laisse finir les appels acceptés. `awaitTermination` observe la fin
  des attentes locales. `close()` attend leur fin en laissant le nœud et les autres
  adaptateurs actifs. Les mécanismes qui fabriquent leurs propres tâches internes,
  comme `CompletableFuture.supplyAsync`, doivent garder un exécuteur local.

### Datasets

Pour soumettre un plan depuis un membre du cluster, ajoutez
[`legio-dataset-client`](legio-dataset-client/README.md) et utilisez
`DatasetClient.connect(node)`. Le client prépare le plan et contacte
un coordinateur Dataset. Il peut aussi servir de point d’entrée pour SQL.

Sur chaque exécuteur, ajoutez [`legio-dataset`](legio-dataset/README.md) et activez-le avec
`LegioConfig.builder().service(Datasets.SERVICE).build()`. Les membres de stockage
peuvent conserver les maps sans moteur. Le [premier comptage à trois JVM](legio-dataset/README.md#compter-une-map-sans-stocker-de-partition)
fonctionne avec un seul exécuteur sans partition. Pour la reprise des jobs suivis,
activez encore Dataset sur tous les membres de données.

Chaque étape utilise les exécuteurs qui réunissent ses [capacités requises](docs/CAPACITES-DES-MEMBRES.md#capacités-fournies-par-les-connecteurs).
Par exemple, une lecture Parquet sur `legio:` nécessite Parquet et Fichiers sur
le même exécuteur. Les autres membres Dataset restent disponibles pour le calcul
sur les maps. Voir [l’essai à cinq JVM](scripts/qualification/first-cluster/README.md#placement-à-cinq-jvm).

`Datasets.on(legio)` décrit un traitement de données à la manière de Spark, sans driver : des
transformations **paresseuses** sur une map ou une collection, calculées par les membres quand une
action demande un résultat.

```java
record Order(String customer, double amount) {}

KeyedDataset<String, Double> totals = Datasets.on(legio)
        .<String, Order>fromMap("orders")             // une partition par partition du cluster
        .values()
        .toKeyed(Order::customer, Order::amount)
        .reduceByKey(Double::sum);                    // shuffle : somme de chaque côté
totals.explain();                                     // les étages, rien ne tourne encore
totals.saveToMap("totals");                           // action : lance le job et attend

Map<String, Integer> words = Datasets.on(legio)
        .fromCollection(lines, 4)
        .flatMap(line -> Arrays.asList(line.split(" ")))
        .toKeyed(word -> word, word -> 1)
        .reduceByKey(Integer::sum)
        .collectAsMap();

long evens = Datasets.on(legio).range(0, 1_000_000, 8).filter(n -> n % 2 == 0).count();
```

- **Sources.** `fromMap(name)` lit une map là où elle vit (chaque partition sur son primaire),
  `fromCollection(elements, slices)` découpe une collection, `range(start, end, slices)` des nombres.
- **Transformations.** `map`, `filter`, `flatMap`, `mapPartitions`, `keyBy`, `toKeyed`, `distinct`,
  `repartition` ; sur un `KeyedDataset` : `mapValues`, `filter`, `keys`, `values`, `entries`,
  `reduceByKey`, `groupByKey`, `partitionBy`, `join`. Le partitionnement d'un shuffle se choisit avec
  `Partitioning.likeMaps()` (celui des maps, le défaut pour une map) ou `Partitioning.hash(n)`.
- **Actions.** `collect`, `count`, `reduce`, `foreach`, `collectAsMap`, `saveToMap`, chacune avec sa
  variante `…Async` qui rend un `CompletableFuture`.
- **Agrégations.** `commandes.statistics(Commande::centimes)` calcule en une passe
  `count()`, `sum()`, `min()`, `max()` et `avg()`. La moyenne divise la somme globale par
  l’effectif total. Les actions synchrones `sum`, `min`, `max` et `avg` acceptent aussi
  une projection vers un `long`. À vide, seule la somme vaut zéro, les autres actions
  et `statistics` rendent un optionnel vide. Un dépassement de capacité d’une somme ou
  d’un effectif intermédiaire fait échouer le calcul. Les extrema seuls ne somment rien.
  `countBy(Commande::client)`, puis, sur des données déjà indexées, `countByKey()`,
  `statisticsByKey(Commande::centimes)` et `aggregateByKey(Etat::depuis, Etat::fusionner)`
  restent distribués et paresseux. Chaque ligne produit un état sérialisable et la fusion
  associative s’effectue avant et après redistribution. Une clé absente ne produit aucune ligne.
- **Étages.** Le plan est coupé à chaque shuffle ; les transformations entre deux shuffles tournent
  en une passe sur chaque partition. `explain()` montre ce découpage.
- **Ensembles.** `a.union(b)` conserve toutes les occurrences. Deux collections brutes
  partagent un étage sans redistribution. Pour les autres plans, chaque côté est redistribué
  en tourniquet, sans garantie d’ordre. `a.intersection(b)` garde une occurrence de chaque
  valeur commune selon sa forme sérialisée, comme `distinct()`. Chaque côté élimine les
  doublons par clé avec le même partitionnement, puis la jointure se fait sur place.
  Les deux opérations restent paresseuses et exigent deux sources du même nœud.
- **Localité.** Chaque tâche tourne là où est son entrée : une partition lue dans une map sur son
  primaire, une partition de shuffle sur le membre qui garde le plus d'octets de ses blocs (au plus
  deux fois sa part des tâches d'un étage, pour ne pas surcharger un membre). Un shuffle
  `likeMaps()` dont les clés restent dans leur partition est donc lu sans passer par le réseau.
  `Datasets.on(node).localStats()` compte, par membre, les octets de shuffle écrits, lus en local et lus à
  distance.
- **Co-partitionnement.** Deux maps de même clé ont chaque clé dans la même partition :
  `fromMap("clients").join(fromMap("soldes"))` ne fait aucun shuffle, chaque tâche joint sa partition
  des deux maps sur son primaire. Un côté déjà réparti comme la jointure (une map, le résultat d'un
  `reduceByKey`, `groupByKey`, `partitionBy` ou `join` au même partitionnement, puis `mapValues` ou
  `filter`) est lu sur place ; seul l'autre côté est mélangé. `toKeyed` ou `keyBy` peuvent changer les
  clés et imposent un shuffle. `explain()` montre ce qui bouge.
- **Joindre une petite table sans déplacer la grande.** `grande.broadcastJoin(petite)` copie `petite` une fois
  sur chaque membre qui calcule la jointure, et lit `grande` là où elle est. Le résultat est celui de `join`.
  `broadcastLeftJoin` garde aussi les entrées de `grande` sans correspondance, comme `leftJoin`. Aucune variante ne garde
  celles de `petite` : utilisez `leftJoin` ou `fullJoin`.

  ```java
  commandes.keyBy(Commande::pays).broadcastJoin(pays);                                   // 16 Mio au plus
  commandes.keyBy(Commande::produit).broadcastJoin(produits, BroadcastLimit.bytes(100L << 20)); // 100 Mio
  ```

  La limite porte sur les clés et les valeurs sérialisées, plus 8 octets par entrée. Elle est vérifiée avant toute
  copie : au-delà, l’action échoue avec la taille trouvée, ou recommence en jointure ordinaire avec
  `BroadcastLimit.withFallback(true)`. Prévoyez sur le tas de chaque membre cette taille, plus 20 octets par entrée au
  plus, pour chaque jointure de chaque job en cours. La copie est libérée à la fin du job, même en cas d’échec ou
  d’annulation.
- **Pannes.** Le membre qui lance l'action coordonne le job, dont l'état vit dans le cluster : si ce
  membre tombe, un autre reprend le job là où il en était. Les sorties de shuffle perdues avec un
  membre, ou dont le fichier ne se relit plus, sont recalculées depuis le plan (lignage). Chaque partition du résultat compte une fois,
  mais une fonction peut tourner plusieurs fois : rendez `foreach` et les écritures idempotentes.
  `repartition` et `union` envoient chaque élément au seau de son rang dans sa partition : une
  partition recalculée doit rendre ses éléments dans le même ordre. C'est le cas des maps (lues par
  clé), des collections, des fichiers et des caches ; pour une requête JDBC, ajoutez un `ORDER BY`,
  et gardez des fonctions déterministes avant ces opérations.
- **Shuffle trié, débordement sur disque.** Chaque tâche de map trie sa sortie par clé. Elle la garde
  en mémoire tant que le budget du nœud le permet (`DatasetOptions.SHUFFLE_MEMORY`, 64 Mio par défaut,
  `LEGIO_SHUFFLE_MEMORY`) ; au-delà, elle écrit des lots triés dans des fichiers (`DatasetOptions.SHUFFLE_DIR`, par défaut
  le répertoire temporaire, `LEGIO_SHUFFLE_DIR`) puis les fusionne en un fichier par sortie. Les tâches
  de réduction fusionnent les blocs triés et combinent une clé à la fois : `reduceByKey`,
  `groupByKey` et `join` ne gardent en mémoire que les valeurs d'une clé, plus une plage de chaque
  bloc lu : les blocs sont lus par morceaux, à mesure de la fusion, dans la part de la tâche du même
  budget (`shuffleMemory / taskConcurrency`, de 4 Kio à 1 Mio par bloc). Une partition de réduction
  peut donc dépasser le tas. Les blocs sont fusionnés dans l'ordre des partitions de map, quel que soit le
  membre qui les garde : `reduceByKey` plie les valeurs d'une clé dans l'ordre du dataset, comme
  `reduce`, et une fonction associative suffit (une concaténation donne le même résultat partout). Les fichiers d'un job sont effacés à sa fin, le répertoire à l'arrêt du nœud.
- **Limites.** Les fonctions sont copiées par sérialisation Java (mêmes règles que pour le calcul
  distribué). Le résultat d'un `collect` est rendu en entier au soumetteur et doit tenir dans son tas.
  Les tâches regroupent jusqu'à 256 Kio d'enregistrements par entrée dans une map réservée, hors
  de l'état du job. Un enregistrement plus gros est écrit seul et doit tenir dans une entrée de map.
  `groupByKey` garde toutes les valeurs d'une clé. Une map chiffrée ne peut pas être lue par les tâches.
- **Suivi des jobs.** `datasets.jobs()` liste les jobs de tout le cluster, depuis n'importe quel
  membre, les plus récents d'abord : ceux en cours et ceux finis depuis 10 min environ. Chaque
  `DatasetJob` donne son soumetteur, son coordinateur (un autre membre s'il a repris le job), son
  statut (`RUNNING`, `SUCCEEDED`, `FAILED`), ses dates, son erreur, et pour chaque étage ce qu'il lit
  et écrit, ses tâches faites sur le total (une par partition, ou par groupe de petites partitions et
  morceau de partition déséquilibrée quand l'exécution adaptative a corrigé l'étage) et combien
  chaque membre en a exécuté. La progression
  avance par vague de tâches (l'état du job est écrit à la fin de chaque vague) ; un job échoué
  n'indique plus de tâches faites. Chaque appel relit les états de tous les membres : interrogez-le
  toutes les quelques secondes au plus. La console web affiche la même liste (**Calculs**, onglet **Jobs**).
- **Variables partagées.** `datasets.broadcast(valeur)` écrit une valeur une fois dans le cluster ;
  les fonctions qui la capturent n'emportent que son identifiant et chaque membre la lit une fois,
  puis la garde en mémoire (`Broadcast.value()`, `destroy()` ou `try` pour la retirer). Un
  `Accumulator` (`datasets.counter()`, `datasets.accumulator(zéro, fusion)`) reçoit des `add` dans les
  fonctions ; chaque tâche ajoute à sa copie, et le membre qui l'a créé fusionne les copies à la fin
  de chaque action. Seule l'exécution retenue de chaque partition compte : une partition recalculée
  après une panne n'est pas comptée deux fois, un job échoué n'ajoute rien.

```java
try (Broadcast<Map<String, String>> pays = Datasets.on(legio).broadcast(paysParClient)) {
    Accumulator<Long> rejetées = Datasets.on(legio).counter();
    Map<String, Double> parPays = Datasets.on(legio)
            .<String, Order>fromMap("orders")
            .values()
            .filter(o -> {
                if (o.amount() < 0) rejetées.add(1L);
                return o.amount() >= 0;
            })
            .toKeyed(o -> pays.value().get(o.customer()), Order::amount)
            .reduceByKey(Double::sum)
            .collectAsMap();
    long ignorées = rejetées.value();                // lu ici, une fois l'action finie
}
```

- **Cache.** `cache()` (ou `persist()`) sur un `Dataset` ou un `KeyedDataset` rend le même
  dataset, gardé dans le cluster une fois calculé : la première action le calcule et chaque tâche
  range sa partition dans une map réservée (`__legio.service:dataset/cache.<id>`), placée dans la
  partition `p` du cluster ; les actions suivantes la relisent sur le primaire de cette partition,
  en mémoire, au lieu de refaire le lignage. Le rangement est fait par les tâches : il continue si le
  membre qui a lancé l'action tombe. Une partition perdue (toutes ses copies parties) ou incomplète
  est recalculée par lignage puis rangée à nouveau : jamais de résultat faux. `unpersist()` efface
  les partitions rangées. **Coût** : la taille sérialisée du dataset, fois `1 + backupCount` (les
  copies des maps), dans le tas des membres jusqu'à `unpersist()` ; une écriture par 256 Kio rangés
  à la première action. Un dataset en cache a au plus autant de partitions que le cluster.

```java
Dataset<Order> grosses = Datasets.on(legio).<String, Order>fromMap("orders").values()
        .filter(o -> o.amount() > 900)
        .cache();
long n = grosses.count();                                  // calcule et range
Map<String, Double> parClient = grosses                    // relit les partitions rangées
        .toKeyed(Order::customer, Order::amount).reduceByKey(Double::sum).collectAsMap();
grosses.unpersist();
```

- **Exécution spéculative.** Par défaut, un job ne lance aucune copie spéculative.
  Utiliser `Datasets.on(legio).forPureFunctions()` uniquement si toutes les fonctions du job,
  sources et branches de jointure comprises, sont déterministes et sans effet externe.
  Cette déclaration vaut pour les jobs construits depuis cette vue. Les lectures de maps,
  les actions d’écriture, `foreach` et le remplissage du cache restent exclus de la spéculation.
  Un ancien plan reste sans déclaration. Mettre à niveau les coordinateurs avant d’envoyer
  des plans déclarés purs. Les reprises après panne restent possibles dans les deux cas.
  Quand 75 % des partitions d'un étage sont faites, une tâche qui tourne
  depuis plus de 1,5 fois la durée médiane des autres (et au moins 1 s) est relancée sur un autre
  membre. La première réponse d'une partition compte, l'autre copie est annulée et sa sortie n'est
  jamais lue ; les accumulateurs comptent la partition une fois. Une tâche qui lit une map en mémoire
  ne tourne que sur son primaire et n'est pas copiée.
- **Exécution adaptative.** Avant de lancer un étage qui ne lit que des shuffles, le coordinateur
  regarde la taille réelle de leurs blocs : les petites partitions gardées par le même membre sont
  lues par une seule tâche (64 Mio au plus, en gardant au moins une tâche par membre et par cœur), et
  une partition cinq fois plus grosse que la médiane (et d'au moins 64 Mio) est coupée par clé en
  morceaux calculés sur plusieurs membres. Toutes les valeurs d'une clé restent dans le même morceau :
  `reduceByKey`, `groupByKey` et `join` restent exacts ; chaque morceau relit toute la partition et
  garde ses clés (plus de réseau, moins de calcul par tâche), et une seule clé très chaude ne se coupe
  pas. La décision est écrite dans l'état du job : le membre qui reprend le job la suit. Après un
  shuffle, `mapPartitions` peut donc voir des partitions regroupées ou coupées.
  `Datasets.on(node).adaptiveStats()` compte, sur le membre coordinateur, les copies lancées et gagnantes,
  les étages adaptés, les partitions regroupées et coupées.

```java
LegioConfig config = LegioConfig.builder()
        .option(DatasetOptions.MAX_SPECULATIVE_COPIES, 4)            // quatre copies simultanées par tour
        .option(DatasetOptions.ADAPTIVE, AdaptiveExecution.DEFAULT
                .withSpeculation(1.5, 0.75, Duration.ofSeconds(1))   // multiple, part faite, délai minimal
                .withTargetPartitionBytes(64L << 20)                 // taille visée d'une tâche regroupée
                .withSkew(5, 64L << 20))                            // partition déséquilibrée : 5 × la médiane, 64 Mio
        .build();                                                    // AdaptiveExecution.OFF : ni l'un ni l'autre
```

Variables : `LEGIO_DATASET_SPECULATION`, `LEGIO_DATASET_SPECULATION_MULTIPLIER`,
`LEGIO_DATASET_SPECULATION_QUANTILE`, `LEGIO_DATASET_SPECULATION_MIN_DELAY_MS`,
`LEGIO_DATASET_MAX_SPECULATIVE_COPIES`,
`LEGIO_DATASET_ADAPTIVE`, `LEGIO_DATASET_TARGET_PARTITION_BYTES`, `LEGIO_DATASET_SKEW_FACTOR`,
`LEGIO_DATASET_SKEW_MIN_BYTES`. Seul le membre qui coordonne un job lit ces réglages.

- **Sources et destinations externes.** `datasets.read(source)` lit un `DataSource` (une partition
  par *split* : un fichier, une plage d'id, un row group) et `dataset.write(sink)` écrit dans un
  `DataSink`, une fois par partition même si une partition tourne deux fois, puis rend le nombre
  d'éléments écrits. Les éléments sont des `Row` (colonnes nommées). `where(Filter)` décrit un filtre
  déclaratif (colonne comparée à une constante, `isNull`, `isNotNull`, `and`, `or`, `not`) : la source applique ce qu'elle
  sait faire, le reste devient un filtre ordinaire, et `explain()` montre ce qui est poussé. Trois
  modules optionnels, sans autre dépendance que le cœur et slf4j : `legio-dataset-csv`
  (`CsvSource`, `CsvSink`, sur FastCSV en plus), `legio-dataset-jdbc` (`JdbcSource` découpé par plages d'une colonne
  numérique, `columns(...)` et le filtre traduits en SQL ; `JdbcSink` transactionnel par partition ; le pilote JDBC est
  à fournir) et `legio-dataset-parquet` (`ParquetSource`, `ParquetSink`, lecteur et écrivain maison :
  colonnes plates `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `BOOLEAN`, texte, binaire, dates, décimaux, nullables ;
  dictionnaire ; Snappy ou gzip ; les row groups dont les statistiques excluent le filtre ne sont pas lus ;
  lecture page par page, `columns(...)` ne lit que les colonnes demandées).
  Les fichiers doivent être visibles de tous les membres : disque partagé ou URI `legio:`. Un
  fichier Parquet malformé ou trop gros pour les plafonds de `ParquetLimits` fait échouer le job
  (`ParquetFormatException`), jamais le membre qui le lit.

```java
ParquetSchema schema = ParquetSchema.of(
        ParquetSchema.required("id", ParquetType.INT64),
        ParquetSchema.optional("city", ParquetType.STRING),
        ParquetSchema.required("amount", ParquetType.DOUBLE));
sales.write(ParquetSink.to("/data/sales", schema));                    // part-00000.parquet…

long lyon = Datasets.on(legio)
        .read(ParquetSource.of("/data/sales"))
        .where(Filter.and(Filter.ge("id", 18_000L), Filter.eq("city", "Lyon")))  // row groups sautés
        .count();
List<Row> amounts = Datasets.on(legio)
        .read(ParquetSource.of("/data/sales").columns("id", "amount"))     // city n'est pas lue
        .collect();

JdbcConnector db = JdbcConnector.url("jdbc:postgresql://db/ventes", "legio", "DB_PASSWORD");
Datasets.on(legio)
        .read(JdbcSource.table(db, "orders").partitionedBy("id", 0, 1_000_000, 16))
        .where(Filter.gt("amount", 500.0))                                // WHERE amount > ? en base
        .write(CsvSink.to("legio:/exports/grosses-commandes"));
```

#### Streams distribués sur Dataset

Pour additionner les paiements positifs, partez de la source Legio. Ici, la map
`payments` contient des montants en centimes écrits en texte.

```java
Dataset<String> payments = Datasets.on(legio).<Integer, String>fromMap("payments").values();
long total = payments.stream()
        .map(Long::parseLong)
        .filter(amount -> amount > 0)
        .mapToLong(Long::longValue)
        .sum();

long equivalent = payments.map(Long::parseLong).filter(amount -> amount > 0).sum(Long::longValue);
```

`Dataset<T>.stream()` rend un [`DistributedStream<T>`](legio-dataset-client/src/main/java/io/fginc/legio/dataset/api/DistributedStream.java)
paresseux et réutilisable. Chaque opération terminale lance un calcul synchrone.
Sur cette map, chaque primaire lit ses partitions au moment du calcul, convertit,
filtre et additionne sur place. L’appelant combine un sous-total par partition
ayant gardé au moins une valeur. Une nouvelle exécution peut voir des écritures récentes.

| Vue | Appel | Retour |
|---|---|---|
| `DistributedStream<T>` | `filter(Dataset.Predicate<? super T>)` | `DistributedStream<T>` |
| `DistributedStream<T>` | `map(Dataset.Function<? super T, ? extends R>)` | `DistributedStream<R>` |
| `DistributedStream<T>` | `mapToLong(Dataset.ToLongFunction<? super T>)` | `DistributedStream.OfLong<T>` |
| Les deux vues | `count()` | `long`, zéro sur une entrée vide |
| `OfLong<T>` | `sum()` | `long`, zéro sur une entrée vide |
| `OfLong<T>` | `average()` | `OptionalDouble`, vide sans valeur |
| `OfLong<T>` | `min()`, `max()` | `OptionalLong`, vide sans valeur |

La moyenne divise la somme globale par l’effectif global. Un dépassement de capacité
d’une somme intermédiaire ou finale fait échouer `sum()` et `average()`, comme sur
Dataset. Les fonctions doivent tolérer une réexécution. Une capture non sérialisable
échoue à la préparation du calcul. Les classes doivent être disponibles et autorisées
sur les membres exécutants, y compris les classes englobantes des lambdas.

- `parallelStream()` répartit le travail dans la JVM appelante. Sur les entrées
  d’une map, les valeurs y transitent pour être traitées.
- `Dataset.stream()` traite un ensemble fini. La vue ne reprend pas un Stream Java
  déjà construit. Elle ne propose ni tri, ni `distinct`, ni `collect`. Aucun ordre
  global n’est garanti, donc `limit` et `findFirst` restent absents.
- [`Streams.on(legio)`](#streaming) traite des événements en continu avec des fenêtres.

La [démo](legio-examples/src/main/java/io/fginc/legio/examples/dataset/DistributedStreamDemo.java)
compare les trois sommes avec `./gradlew demo -Pdemo=distributed-stream`.

### Streaming

Depuis un membre du cluster, [`legio-stream-client`](legio-stream-client/README.md)
permet de lancer et de suivre un flux avec `StreamClient.connect(node)`.

Ajoutez [`legio-stream`](legio-stream/README.md) et activez
`LegioConfig.builder().service(Streams.SERVICE).build()` sur les membres qui
coordonnent ou exécutent les flux. Seuls les participants au flux prennent des checkpoints.
Un flux peut traiter un fichier local sans Dataset ni Fichiers. Pour une URI
`legio:`, activez aussi [Fichiers](#fichiers) sur les exécuteurs concernés.
Chaque participant reçoit le plan complet. Il doit donc disposer de tous les
connecteurs du flux, même si sa sous-tâche ne lit qu’une source.

Un flux lit une source sans fin et la transforme en continu, sur les membres du cluster, sans
driver : `Streams.on(legio).from(source, watermarks)`, des transformations, des sinks, puis
`start(nom)`, qui rend un `StreamJob`.

```java
StreamJob job = Streams.on(legio)
        .from(clics, WatermarkStrategy.<Click>eventTime(Click::time, Duration.ofSeconds(5))
                .withIdleTimeout(Duration.ofMinutes(1)))
        .filter(clic -> !clic.robot())
        .keyBy(Click::page)                                     // échange par hachage de la clé
        .window(Windows.tumbling(Duration.ofMinutes(1)))        // ou sliding(...), session(...)
        .allowedLateness(Duration.ofSeconds(30))
        .lateTo(retardataires)                                  // sinon abandonnés et comptés
        .aggregate(StreamAggregator.count())
        .to(parMinute)
        .start("clics-par-page");
job.status();                                                   // RUNNING, RESTARTING, FINISHED...
job.cancel();
```

- **Opérateurs et sous-tâches.** Un flux est coupé en opérateurs à chaque `keyBy`. L'opérateur 0
  lit les splits de la source et enchaîne dans la même sous-tâche les `map`, `filter`, `flatMap` et
  `to` qui suivent ; chaque opérateur suivant reçoit les éléments selon le hachage de leur clé. Le
  parallélisme (sous-tâches par opérateur à clé) vaut par défaut le nombre d’exécuteurs Streaming,
  ou `start(nom, parallélisme)` ; la source a une sous-tâche par split, au plus ce parallélisme.
  Une sous-tâche de source tourne de préférence sur un membre que ses splits préfèrent
  (`Split.preferredMembers`).
- **Contre-pression.** Les éléments passent d'une sous-tâche à l'autre par lots de 32 Kio au plus,
  et un lot ne part qu'avec un crédit du destinataire (8 lots d'avance par canal) : une sous-tâche
  lente ralentit ses sources au lieu de remplir la mémoire (`StreamStats.backpressureMs`).
- **Temps d'événement.** `WatermarkStrategy.eventTime(extracteur, désordre)` date chaque élément ;
  le watermark d'un split est le plus grand temps lu moins le désordre admis, celui d'une sous-tâche
  le plus petit de ses entrées. Un split ou une entrée silencieux depuis `withIdleTimeout` est
  ignoré. `WatermarkStrategy.none()` : temps de traitement.
- **Fenêtres.** Sautantes, glissantes et sessions, en temps d'événement ou de traitement
  (`onProcessingTime()`), par `reduce` ou `aggregate` (`StreamAggregator`) ; résultat
  `WindowResult(clé, début, fin, valeur)`. Un élément arrivé après que le watermark a dépassé sa
  fenêtre est en retard : avec `allowedLateness`, la fenêtre est gardée et tire de nouveau ; au-delà,
  il va au sink de `lateTo` ou est abandonné, et compté (`StreamStats.lateElements`).
- **État par clé.** `process(KeyedProcessFunction)` : valeurs nommées par clé (`ctx.state("n")`) et
  minuteries (`registerTimer`) sur le watermark ou l'horloge.
- **Sans driver.** L'état du job est dans la map réservée `__legio.service:stream/jobs` (quelques Kio, un
  bail renouvelé chaque seconde par compare-and-set). Si le coordinateur part, un autre exécuteur
  Streaming reprend le job. Si une sous-tâche échoue ou que son membre part, le job est redéployé
  (nouvelle génération) depuis son dernier checkpoint complet. Si le code applicatif échoue plus de
  5 fois de suite (sans minute stable entre deux échecs), le job passe `FAILED`.
- **Sans checkpoints (par défaut).** Un job redémarré relit ses sources depuis leur début, et les
  sinks rendent visible ce qu'ils écrivent environ chaque seconde (`prepare` puis `commit`) :
  chaque élément est écrit au moins une fois.
- **Messages perdus.** Lots, crédits et comptes rendus entre deux membres sont renvoyés jusqu'à
  réponse (toutes les 200 ms, tant que le destinataire est dans la vue) ; le récepteur ignore un
  doublon, et un crédit porte le nombre de lots traités depuis le début. Une coupure courte retarde
  donc le job sans le figer. Un lot qui ne peut pas partir (un élément plus grand que
  `maxMessageBytes`) fait échouer la sous-tâche avec ce motif : le job redémarre, puis passe
  `FAILED` avec cette erreur.
- `streams.jobs()` liste les jobs du cluster depuis n'importe quel membre ; `localStats()` compte
  ce que les sous-tâches de ce membre ont fait. Démo : `./gradlew demo -Pdemo=stream-windows`.

#### Exactement une fois : checkpoints

Avec `StreamOptions.CHECKPOINT_INTERVAL` (ou `LEGIO_STREAM_CHECKPOINT_INTERVAL_MS` ; délai :
`LEGIO_STREAM_CHECKPOINT_TIMEOUT_MS`), le cluster prend des
snapshots cohérents de chaque flux, et un élément atteint un sink transactionnel exactement une fois,
même si des membres meurent. Le réglage est celui du membre qui **soumet** le job : il est gardé
dans l'état du job, et tous les membres le suivent, quel que soit le leur. Une application embarquée
avec la configuration par défaut lance donc un job sans checkpoints, même sur un cluster réglé
autrement ; `job.awaitCheckpoint` le dit par une `IllegalStateException`.

```java
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .service(Streams.SERVICE)
        .option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofSeconds(5))   // 0 (défaut) : pas de checkpoints
        .option(StreamOptions.CHECKPOINT_TIMEOUT, Duration.ofMinutes(1))    // au-delà, un checkpoint est abandonné
        .build());
StreamJob job = Streams.on(legio).from(source, WatermarkStrategy.none()) /* ... */ .to(sink).start("commandes");
job.awaitCheckpoint(1, Duration.ofSeconds(30));             // attend le premier checkpoint complet
```

- **Barrières.** Toutes les `interval`, le membre qui coordonne le job déclenche le checkpoint
  suivant : chaque source injecte sa barrière entre deux lectures et note la position de ses
  lecteurs ; chaque sous-tâche aligne ses entrées, puis confie son état (fenêtres, états par clé,
  transactions préparées par ses sinks) au cluster. Les numéros sont les mêmes pour toutes les
  sources d'un job et ne reviennent jamais, même après une reprise par un autre membre.
- **Complet.** Un checkpoint est complet quand toutes les sous-tâches du job l'ont acquitté. Alors
  les sinks rendent visible ce qu'ils avaient préparé (`commit`), les sources le disent dehors
  (`Reader.committed`, par exemple les offsets Kafka), et les états des checkpoints plus anciens sont
  effacés. Un checkpoint incomplet après `StreamOptions.CHECKPOINT_TIMEOUT`, ou en cours quand le job
  redémarre, est abandonné ; un seul checkpoint à la fois.
- **Nettoyage pendant la reprise.** Si un checkpoint plus récent remplace celui que lit une
  sous-tâche et qu’un morceau a déjà été supprimé, elle recommence la lecture au début du
  nouveau checkpoint. Si l’état du dernier checkpoint complet est introuvable, la reprise
  échoue explicitement pour éviter de redémarrer avec un état vide.
- **Reprise.** Quand un membre meurt ou qu'une sous-tâche échoue, le job repart du dernier checkpoint
  complet : chaque lecteur rouvre à sa position, chaque opérateur retrouve son état, chaque sink
  committe de nouveau ce que le checkpoint avait préparé (`commit` doit être idempotent) ; ce qui
  avait été préparé après n'est jamais committé, et les éléments correspondants sont relus. Les
  fenêtres reprennent avec le watermark du checkpoint : un élément en retard avant la panne l'est
  encore après, et une fenêtre déjà tirée ne l'est pas une seconde fois. Au redémarrage, chaque sink
  efface ce que ses écrivains morts avaient préparé pour un checkpoint jamais complet
  (`Writer.recover`, par exemple les fichiers `.pending` de `FileStreamSink`) ; un job annulé ou en
  échec abandonne (`abort`) ce qu'il avait préparé sans commit.
- **Fin d'un flux borné.** Une sous-tâche dont les splits (ou les entrées) sont tous finis ne
  committe rien d'elle-même : ce que ses sinks ont écrit en dernier est préparé au checkpoint suivant
  et committé quand il est complet, comme le reste. Le job passe `FINISHED` une fois que chaque
  sous-tâche a vu ce checkpoint final complet : un job borné finit donc au plus un intervalle de
  checkpoint (plus le temps du checkpoint) après sa dernière lecture, et une panne avant cela relit
  la fin depuis le dernier checkpoint complet sans rien committer deux fois.
- **Ce que ça coûte.** Chaque checkpoint écrit l'état de chaque sous-tâche une fois dans la map
  réservée `__legio.service:stream/snapshots` (morceaux de 256 Kio, avec les copies de secours du
  cluster, huit morceaux écrits à la fois) : au plus deux checkpoints gardés (le dernier complet,
  celui en cours), soit environ `2 × (1 + backups) ×` l'état total du job. Un intervalle court rend
  les écritures des sinks visibles plus tôt, au prix d'une écriture de tout l'état à chaque fois.
  L'état d'une sous-tâche est sérialisé sur son propre fil au passage de la barrière : elle s'arrête
  le temps de le copier (de l'ordre de la seconde par Go).
- **Annulation.** Un job annulé, fini ou en échec committe d'abord, sur chaque sous-tâche, ce que
  son dernier checkpoint complet avait préparé (même si la sous-tâche n'avait pas encore appris sa
  fin), puis abandonne le reste : une sortie n'est jamais à moitié publiée.
- **Coupure réseau.** Sans votants CP, chaque côté peut croire l’autre parti et
  redéployer le job. Deux générations peuvent alors écrire dans la destination.
  Pour protéger la validation des checkpoints, configurez les mêmes [votants CP](#mode-cp-raft)
  sur tous les membres. Le registre Raft vérifie le mandat et la génération au moment de
  la validation. Une minorité isolée ne peut plus valider de nouveau checkpoint.
  La destination doit toujours accepter la répétition du même `commit` sans doubler son effet.
- Sans sink transactionnel (un `commit` qui n'est pas idempotent), la garantie retombe à « au moins
  une fois ». Démo : `./gradlew demo -Pdemo=stream-exactly-once`.
### Sources et destinations des streams

Un stream lit une `StreamSource` et écrit dans des `StreamSink`. Le cœur en fournit deux paires,
sans dépendance ; Kafka est dans le module optionnel [`legio-stream-kafka`](legio-stream-kafka/README.md).

```java
Streams.on(legio)
        .from(TopicStreamSource.<String>of("orders", 10_000), WatermarkStrategy.none())
        .filter(line -> line.endsWith(",urgent"))
        .to(FileStreamSink.of("legio:/out/urgent"))       // fichiers roulants, publiés au commit
        .start("urgent-orders");

Streams.on(legio)
        .from(FileStreamSource.of("legio:/out/urgent"), WatermarkStrategy.none())
        .to(TopicStreamSink.of("urgent", 10_000))
        .start("urgent-back");
```

- **Topic Legio.** `TopicStreamSource.of(nom, capacité)` lit un `ReliableTopic` dans l'ordre des
  séquences, depuis le plus ancien message gardé (`fromNewest()` : depuis le prochain publié après le
  démarrage du job ; une reprise avant le premier checkpoint repart de là, sans sauter ce qui a été
  publié entre-temps). La position est
  la séquence : un stream redémarré reprend sans perte ni doublon tant que le topic garde le message.
  Le topic ne garde que ses `capacité` derniers messages : un stream qui prend plus de retard saute au
  plus ancien gardé et journalise le nombre perdu. Aucun curseur d'abonné n'est déplacé.
  Chaque lecture ne rapporte du membre qui tient le topic que les messages pas encore lus.
  `TopicStreamSink` publie par lots de 256, et ce qu'il tient à chaque checkpoint (chaque seconde
  sans checkpoints) : **au moins une fois** (un message peut revenir après une reprise).
  `ReliableTopic.publishAll(messages)` publie aussi plusieurs messages en une opération.
- **Fichiers.** `FileStreamSource.of(répertoire)` surveille un répertoire (URI `legio:` ou disque vu
  de tous les membres) et lit chaque nouveau fichier visible ligne à ligne (UTF-8), les plus anciens
  d'abord ; la position est fichier + offset, plus les fichiers finis. `splits(n)` répartit les fichiers
  sur n sous-tâches, `once()` lit ceux qui sont là puis termine le stream, `scanInterval(...)` règle le
  listage (1 s). Sur disque, un fichier doit être écrit sous un nom caché (`.` ou `_`) puis renommé ;
  un fichier Legio n'apparaît qu'entier. Déplacez ou supprimez les fichiers lus : la position garde le
  nom de ceux qui restent. En mode surveillance, l'absence temporaire du répertoire préserve
  les noms et la position dans le fichier en cours, y compris au redémarrage. Pour relire un
  fichier sous le même nom, il faut qu'un inventaire réussi ait constaté sa suppression entre
  les deux versions. Les liens symboliques ne sont pas suivis ; une ligne de plus de
  `maxLineBytes` (1 Mio par défaut) fait échouer la lecture ; un nom de fichier relu d'un checkpoint
  qui sortirait du répertoire (`..`, séparateur) est refusé. `FileStreamSink.of(répertoire)` écrit `String.valueOf(élément)` par ligne
  dans des fichiers roulants à deux phases : un fichier caché par sous-tâche, fermé et mis de côté au
  checkpoint, renommé `part-<sous-tâche>-<checkpoint>-<n>-<id>.txt` quand le checkpoint est complet
  (`named(préfixe, suffixe)`, `rollBytes(...)`, 128 Mio par défaut). Chaque élément est écrit **une
  fois** avec les checkpoints, au moins une fois sans. Le répertoire peut servir de boîte de dépôt :
  chaque sous-tâche note son dernier checkpoint committé dans un fichier caché vide
  (`.<n>-part-<sous-tâche>-committed-<checkpoint>`), et une reprise qui committe de nouveau un
  fichier déjà pris par son lecteur n'échoue plus.
- **Topic recréé.** Si un topic est détruit puis recréé, ses séquences repartent de zéro : une
  position gardée au-delà de son dernier message fait relire le nouveau topic depuis son plus ancien
  message, avec un avertissement, au lieu d'attendre en silence.
- **Kafka.** `KafkaStreamSource` (une split par partition, position = offsets, `group(...)` engage les
  offsets des checkpoints complets, sans attendre Kafka : un engagement refusé est journalisé et le
  job continue) et `KafkaStreamSink` (producteur idempotent, au moins une fois). Un offset gardé que
  Kafka ne retient plus est signalé par un avertissement (nombre d'enregistrements perdus), puis la
  lecture reprend au plus ancien.

### Jobs répliqués et services

```java
var jobs = legio.jobs();
boolean created = jobs.submitPlan("invoice-42", ctx -> 40, (ctx, subtotal) -> (int) subtotal + 2);
// Depuis tout membre, y compris après le départ de celui qui a soumis le job
var status = jobs.status("invoice-42");
if (status != null && status.state() == ClusterJobs.State.SUCCEEDED) {
    Object total = jobs.result("invoice-42");
    jobs.remove("invoice-42");
}
```

- `submit(id, task)` enregistre une tâche, `submitPlan(id, first, steps...)` enregistre aussi
  les étapes suivantes. Chaque transition réplique le résultat intermédiaire avec le reste du plan.
  Les identifiants sont communs aux jobs, services et tâches périodiques. Une nouvelle inscription
  renvoie `false` tant que le nom est pris. Les résultats restent en mémoire jusqu'à `remove`.
- Une étape en cours peut être rejouée si son primaire tombe. Rendez ses effets idempotents.
  La reprise suppose une copie survivante. L'arrêt de tous les membres perd la file.
  Les appels ordinaires à `executor()` restent liés à leur appelant.
- `schedule("pulse", "*/5 * * * * *", task)` déclenche une tâche toutes les cinq secondes.
  Cron numérique en UTC, secondes facultatives en tête, puis minute, heure, jour, mois,
  jour de semaine (dimanche 0 ou 7). Listes, plages et pas sont acceptés.
  Les échéances en retard passent l'une après l'autre. Le primaire réserve l'échéance
  avant de lancer le code. S'il tombe ensuite, le successeur passe à la suivante,
  même si le code n'a pas démarré.
- `service(name, task)` fait tourner une tâche longue sur le primaire du nom, sur son propre
  thread virtuel. Elle doit s'arrêter sur interruption. Une tâche qui revient est relancée.
  `remove` demande l'arrêt et libère le nom. L'unicité suppose une vue commune du cluster.
  Pendant une coupure réseau, chaque côté peut exécuter son propre service ou sa propre échéance.

### Calcul détaché

`submitDetached` confie un job au cluster : dès le reçu, la JVM qui soumet peut s'arrêter.

```java
// Le soir. L'identifiant est choisi avant l'appel : il retrouve le job même si le reçu se perd
var calcul = JobDefinition.of(ctx -> ctx.<String, Integer>map("orders").size(), (ctx, n) -> (int) n * 2)
        .retainResultFor(java.time.Duration.ofHours(16))
        .readableBy("matin")            // nodeId des membres qui peuvent suivre et lire
        .controlledBy("exploitation");  // ceux qui peuvent aussi annuler et retirer
JobReceipt recu = legio.jobs().submitDetached("cloture-2026-12-24", calcul);

// Le matin, sur le membre « matin »
var jobs = legio.jobs();
if (jobs.status("cloture-2026-12-24").state() == ClusterJobs.State.SUCCEEDED) {
    Object rapport = jobs.result("cloture-2026-12-24");
}
```

- **Avant le reçu**, le cluster enregistre les étapes avec les objets qu'elles capturent, le soumetteur
  et les droits. Un membre de données attend deux copies confirmées, pour qu'il en reste une après
  son arrêt. Un membre *lite* attend toutes les copies possibles : une seule si le cluster n'a qu'un
  membre de données. Les maps lues par les étapes n'en font pas partie : gardez-les stables.
- **Rejouer la même demande** est toujours sûr et retrouve le même job, en cours ou terminé.
- **Annuler** (`cancel`) est une demande explicite du soumetteur ou d'un contrôleur. Quitter le
  cluster n'annule rien. L'état `CANCELLED` reste visible ; `remove` oublie le job et libère le nom.

| Réponse à `submitDetached` | Ce qui est enregistré | Que faire |
|---|---|---|
| Reçu, `created()` vrai ou faux | Le job, par cet appel ou par un précédent | S'arrêter, ou suivre `status(id)` |
| `JobRefusedException`, `CONFLICT` | Rien : l'identifiant a une autre définition, ou désigne un job non détaché, un cron ou un service | Choisir un autre identifiant |
| `JobRefusedException`, `UNAVAILABLE` | Rien : seul membre de données, copies manquantes après `operationTimeout`, `backupCount(0)`, maintenance, cluster en lecture seule, côté suspendu d'une coupure | Corriger ou attendre, puis rejouer |
| `UnknownOutcomeException` | Peut-être le job : réponse perdue ou copies non confirmées | Rejouer la même demande |
| `LegioException` « Cannot serialize » | Rien : une étape capture un objet non sérialisable | Corriger la définition |

Pendant une coupure réseau, seul le côté qui voit plus de la moitié des membres de données poursuit les
calculs détachés. L'autre les montre `SUSPENDED` et les reprend au retour. Avec deux membres de données, une
panne de l'un suspend donc aussi : [prévoyez-en trois](docs/guides/calcul.md#pendant-une-coupure-réseau).

Le résultat final sérialisé tient dans **256 Kio**. Pour une sortie plus grande, renvoyez
une référence `ClusterJobs.MapOutput` vers une map dédiée. Legio vérifie le nombre de lignes
à la publication et à chaque lecture de la référence. La valeur ou la référence expire après
24 h par défaut. `retainResultFor` accepte de 1 ms à 30 jours. L’état `EXPIRED` et les droits
restent visibles des membres autorisés jusqu’à `remove`. Voir la démo `./gradlew demo -Pdemo=publication`.

Deux définitions sont identiques si leurs étapes se sérialisent en mêmes octets, nomment les mêmes
membres et spécifient la même durée de conservation. `Set.of` et `Map.of` changent d'ordre d'une JVM à l'autre : capturez plutôt des listes, des
records, un `TreeSet` ou un `TreeMap`, sinon un client redémarré reçoit `CONFLICT`. Les droits portent
sur le `nodeId` : fixez-le, ou gardez l'identité sur disque, pour les conserver après un redémarrage.
Le cycle de vie complet est dans le [guide du calcul](docs/guides/calcul.md#détacher-un-calcul-de-son-client).

### Code et langages

- `legio.applications().deploy("billing-v1", classes)` reçoit les octets de chaque fichier
  `.class` par nom binaire, dépendances applicatives comprises. Déployez un identifiant
  distinct par version. Passez `legio.applications().task("billing-v1", "billing.Total")`
  à l'exécuteur pour lancer un `Mandatum` à constructeur public sans argument.
  `legio.applications().processor("billing-v1", processor)` fait de même pour un
  `EntryProcessor` : le primaire le résout dans les classes de l'application.
  `legio.applications().mapper("billing-v1", mapper)` enveloppe un `PartitionMapper` pour
  `executor().aggregate` : chaque primaire le résout dans l'application et y lit aussi les valeurs
  de la map, dont la classe peut donc être livrée avec l'application. `deploy` refuse les classes de
  `java.*` et des paquets du cœur (`io.fginc.legio`, `io.fginc.legio.api`, `io.fginc.legio.spi`, `io.fginc.legio.internal`).
  Chaque membre qui exécute du code d'une application garde son chargeur jusqu'à son retrait.
  Les résultats doivent être lisibles par le sérialiseur du destinataire. Le code a les droits du
  processus.
- `legio.applications().list()` donne les applications déployées (`Application` : identifiant,
  nombre de classes, octets, date de déploiement), triées par identifiant ; elle lit tous les
  bundles, c'est un outil d'exploitation. `undeploy("billing-v1")` retire une application
  (`false` si l'identifiant est inconnu) : le membre qui retire lâche aussitôt son chargeur, les
  autres dès que l'événement de map leur parvient (quelques millisecondes, sans attente ni
  scrutation). Une tâche déjà lancée finit avec ses classes ; une tâche qui démarre ensuite échoue
  avec `LegioException: Application not deployed: billing-v1`. L'identifiant redevient libre.
  `retain("billing-", 2)` garde les deux versions les plus récentes du préfixe et retire les
  autres : le plus récent est le dernier déployé selon l'horloge logique hybride du membre qui
  déploie (une version déployée après une autre que ce membre connaissait passe toujours après),
  pas le plus grand identifiant. Le préfixe ne doit couvrir qu'une famille d'applications :
  `retain("app-", 1)` retire aussi `app-tools-v3`. Côté opérateur : commandes `apps` et
  `undeploy <id>` de la console et de `legio`, routes `GET /applications` et
  `DELETE /applications/<id>` de `legio-server` (jeton opérateur). La console ne garde que sa
  version courante (voir [`legio-console`](legio-console/README.md#commandes)).
- `Mandatum.script(runtime, source, input)` accepte un `io.fginc.legio.spi.TaskRuntime`.
  Ajoutez `legio-python` aux membres exécutants pour utiliser `GraalPython` (entrée UTF-8
  dans `payload`, résultat texte) ou `ArrowPython` (flux IPC Arrow dans `table`, écrire
  une table PyArrow dans `result`). Réservez ces fonctions à du code de confiance.
- `Nuntius.connect(URI.create("http://localhost:8080"))` ouvre un client de `legio-server`
  pour les [maps typées](legio-api/README.md#maps-typées), la réplication et les [services](legio-api/README.md#services), sans rejoindre le cluster.
  Fermez le client avec un bloc try-with-resources.

La [démo Arrow](legio-examples/README.md#cpython-et-arrow) requiert un environnement CPython.

## Ligne de commande

`legio` parle à l'API HTTP d'un `legio-server` sans rejoindre le cluster. Sans argument, ou avec
`legio shell`, il ouvre une session interactive. Essayez `use cities`, `put FR Paris`, puis `get FR`.
La commande `legio-console` offre la même session en rejoignant le cluster comme membre.

En ponctuel, seul le résultat va sur la sortie standard. Le code de sortie vaut 0 en cas de succès,
1 pour une clé ou une application absente, 2 pour une erreur d'usage, 3 pour une erreur serveur,
4 pour un jeton refusé et 6 quand `job result` vise un calcul en échec ou annulé.

```bash
export LEGIO_SERVER=http://localhost:8080   # défaut ; --server pour un appel, LEGIO_TOKEN ou --token pour le jeton
legio put cities FR Paris
legio get cities FR                         # Paris
legio putIfAbsent cities BE Bruxelles       # true si la clé était absente
legio list cities --limit 10 --json
legio stats cities
legio maps
echo Zürich | legio put cities CH -         # valeur lue sur l'entrée standard
legio info                                  # état du cluster ; --json pour le JSON
legio apps                                  # applications déployées ; legio undeploy <id> en retire une
legio backup nightly                        # sauvegarde des maps persistantes ; legio restore nightly la restaure
```

`./gradlew devInstall` met la version JVM dans le PATH. Le binaire natif (~10 ms par
commande) se construit avec [GraalVM](legio-cli/README.md). La commande
`GRAALVM_HOME=<graalvm> ./gradlew devInstall -Pnative` le compile et le relie dans le PATH.
Les releases GitHub incluent les binaires pour macOS, Linux et Windows.
Consultez [`legio-cli`](legio-cli/README.md) pour les options et les codes de sortie.

## Protocole client HTTP v1

Utiliser GET, PUT et DELETE sur `/v1/maps/{name}/entries/{key}` pour accéder
aux maps de chaînes sans JVM côté client. Le [guide des clients](clients/README.md)
décrit les droits, l’encodage et les erreurs. La [bibliothèque Python](clients/python/README.md)
encapsule ces appels dans `Legio.get`, `Legio.put` et `Legio.delete`. Elle inclut aussi
[`Nuntius`](clients/python/README.md#nuntius), qui reprend les opérations du client HTTP Java.
Le [contrat OpenAPI](clients/openapi.yaml) permet également d’intégrer un autre langage.

## Fichiers

Ajoutez [`legio-files`](legio-files/README.md) et activez
`LegioConfig.builder().service(LegioFiles.SERVICE).build()` sur les membres qui
ouvrent des fichiers. Les membres qui stockent les blocs peuvent se limiter au
cœur et à son API. La configuration de stockage disque s’applique sur ces derniers.

> **Limite de la V1.** Si tous les membres s’arrêtent, le cluster perd l’arborescence et les
> fichiers deviennent inaccessibles, même avec les [blocs sur disque](#blocs-sur-disque).
> Conservez une copie externe des fichiers à récupérer après un arrêt complet.

`LegioFiles.on(legio, "docs")` est une arborescence de fichiers partagée par tout le cluster. Le contenu est
découpé en blocs de 4 Mio rangés comme des entrées de map (donc répliqués : `LEGIO_BACKUP_COUNT`) ;
les flux n'ont jamais plus d'un bloc en mémoire, quelle que soit la taille du fichier.

```java
LegioFiles docs = LegioFiles.on(legio, "docs");
docs.createDirectories("rapports/2026");
try (OutputStream out = docs.newOutputStream("rapports/2026/q4.pdf")) {
    source.transferTo(out);                         // publié à la fermeture du flux
}
docs.write("rapports/2026/q4.pdf", source);         // idem, mais rien n'est publié si source échoue
try (InputStream in = docs.newInputStream("rapports/2026/q4.pdf")) { ... }
try (SeekableByteChannel ch = docs.newReadChannel("rapports/2026/q4.pdf")) {
    long size = ch.size();                          // taille de la version ouverte, lue ensuite
}
docs.list("rapports/2026");                         // [q4.pdf]
docs.move("rapports/2026/q4.pdf", "rapports/q4.pdf");
docs.createDirectories("archives");
docs.move("rapports", "archives/rapports");         // tout le répertoire, d'un coup
docs.delete("archives/rapports/q4.pdf");
```

Avec `java.nio.file`, tant qu'un nœud tourne dans la JVM :

```java
Path pdf = Path.of(URI.create("legio:/docs/rapports/q4.pdf"));
Files.createDirectories(pdf.getParent());
Files.copy(Path.of("/tmp/q4.pdf"), pdf);
Files.size(pdf); Files.list(pdf.getParent()); Files.move(pdf, pdf.resolveSibling("final.pdf"));
Files.move(pdf.getParent(), pdf.getParent().resolveSibling("archives-2026"), StandardCopyOption.ATOMIC_MOVE);
```

`legio:/<arbre>/<chemin>` désigne le seul cluster qui a un système de fichiers ouvert dans la JVM ; avec plusieurs
clusters, nommez-le : `legio://<cluster>/<arbre>/<chemin>`. `docs.path("q4.pdf")` et
`LegioFiles.fileSystem(legio)` donnent les mêmes `Path` sans passer par l'URI.

- **Écriture atomique** : un fichier apparaît, ou remplace son contenu, d'un coup, quand le flux se
  ferme. Deux écrivains du même fichier réussissent tous les deux : le dernier à fermer gagne.
- **Lecture stable** : un lecteur continue de lire le contenu qu'il a ouvert même si le fichier est
  remplacé ou supprimé entre-temps. Un lecteur inactif plus de 2 minutes peut le perdre.
  `newReadChannel` donne la taille et les octets de cette même version : un téléchargement annonce
  ainsi sa longueur sans risquer une réécriture entre les deux.
- **Déplacement atomique** : `move` (et `Files.move`, `ATOMIC_MOVE` accepté) déplace un fichier ou
  un répertoire avec tout son contenu en une seule étape : les lecteurs le voient à l'ancien chemin
  jusqu'à un instant, au nouveau ensuite, jamais aux deux ni nulle part. Aucun bloc n'est copié,
  aucune entrée sous le répertoire n'est réécrite : un répertoire d'un million de fichiers se
  déplace aussi vite qu'un vide. Entre deux arborescences, `Files.move` copie puis supprime (un
  fichier ou un répertoire vide) et refuse `ATOMIC_MOVE` ; un répertoire non vide y est refusé
  (`DirectoryNotEmptyException`) avant toute écriture, la cible reste intacte.
- **Listage par index** : chaque répertoire garde la liste de ses enfants dans une entrée de map ;
  `list` et `Files.list` lisent cette entrée seule, sans parcourir l'arborescence (100 fichiers
  listés en 0,5 ms dans une arborescence de 100 000 fichiers, contre 47 ms en parcourant toutes les
  métadonnées). Résoudre un chemin lit l'index de chaque répertoire traversé.
- **Nettoyage** : suppressions et remplacements libèrent les blocs tout de suite. Les restes d'une
  panne (écrivain ou lecteur mort, déplacement ou suppression interrompus) partent avec
  `docs.sweep()`, à lancer de temps en temps (toutes les heures suffit) ; un déplacement interrompu
  est aussi terminé ou annulé par la première opération qu'il gêne.
- Le dossier parent d'un fichier doit exister. `APPEND`, l'écriture ailleurs qu'en fin de fichier et
  la surveillance (`WatchService`) ne sont pas pris en charge. Chaque création ou suppression réécrit
  l'index de son répertoire : au-delà de quelques dizaines de milliers d'entrées dans un même
  répertoire, préférez des sous-répertoires.
- Les maps sous `__legio.binary:files` sont réservées au catalogue et aux arbres de fichiers.
- **Déduplication** : dans une arborescence, un bloc de 4 Mio est stocké une fois quel que soit le
  nombre de fichiers, de versions ou de positions qui le portent (voir
  [Blocs dédupliqués](#blocs-dédupliqués)).
- Les blocs restent par défaut dans le tas Java des nœuds de données. Avec `LEGIO_FILES_STORE=disk`,
  ils vont sur leur disque : voir ci-dessous.
- Une arborescence peut être chiffrée de bout en bout, chemins compris :
  `LegioConfig.builder().service(LegioFiles.SERVICE).storagePolicy("coffre", FileTreeConfig.builder().encrypted(true).build())`, voir
  [Chiffrement](#chiffrement).
### Blocs sur disque

Le stockage local `LEGIO_FILES_STORE=disk` utilise [`legio-persistence`](legio-persistence/README.md)
sur chaque membre de données. Le module `legio-files` fournit les opérations sur les fichiers.

```java
LegioNode.start(LegioConfig.builder()
        .dataDir(Path.of("/var/lib/legio"))                 // LEGIO_DATA_DIR
        .fileStorage(LegioConfig.FileStorage.DISK)          // LEGIO_FILES_STORE=disk
        .fileStorageMaxBytes(500L << 30)                    // LEGIO_FILES_MAX_BYTES=500g
        .build());
```

Chaque nœud de données garde alors les blocs dont il détient une copie dans
`<data dir>/blocks/<partition>/<id>`, un fichier par bloc. Le tas ne garde qu'une référence de
37 octets par bloc (longueur et SHA-256) : les fichiers du cluster peuvent dépasser sa mémoire
(576 Mio écrits et relus par un nœud dont le tas fait 512 Mio, 8 Mio de tas occupés ensuite). Mêmes
API, même réplication, même chiffrement : un bloc d'une arborescence chiffrée est écrit scellé.

- **Écriture confirmée**. Avec `LEGIO_FILES_SYNC=true`, le nœud synchronise le fichier
  temporaire avant son renommage atomique. Sur POSIX, il synchronise aussi le parent du
  répertoire de partition à la première écriture et le répertoire après chaque renommage.
  Une erreur de synchronisation fait échouer l'écriture. Pour remplacer un bloc, le volume
  POSIX doit accepter les liens physiques qui permettent de rétablir l'ancien bloc en cas
  d'erreur. La résistance aux coupures dépend du respect de `fsync` par le volume et le
  matériel. Sous Windows, Java ne synchronise que le fichier et la persistance du renommage
  après coupure reste incertaine. Avec `LEGIO_FILES_SYNC=false`, le nœud laisse le système
  planifier toutes les écritures. Voir aussi la [cohérence par opération](#cohérence-par-opération).
- **Bloc abîmé ou perdu** : chaque fichier porte un CRC-32C. Un bloc tronqué, modifié ou effacé est
  détecté à la lecture, ou par la relecture de fond (`LEGIO_FILES_SCRUB_RATE`). Le nœud le signale
  (avertissement), range le fichier dans `blocks/corrupt/` et l'oublie : la lecture en cours le
  demande aux autres copies, et la comparaison périodique des copies le recopie. Si aucune copie
  saine ne reste, la lecture échoue avec une `FileSystemException` explicite.
- **Disque plein** ou limite `LEGIO_FILES_MAX_BYTES` atteinte : l'écriture du fichier échoue
  (`IOException` « Block store full ») sans nouvel essai, rien n'est publié, les blocs déjà écrits
  sont supprimés et le contenu précédent du fichier reste.
  L'API du serveur répond 507. Une copie de secours pleine suffit à refuser l'envoi, sauf si
  `LEGIO_FILES_MIN_COPIES` accepte moins de copies : le bloc a alors une copie de moins jusqu'à ce
  que ce nœud retrouve de la place (avertissement
  « Backup copies refused here » dans son journal, une fois par minute au plus).
- **Suppression** : un bloc est supprimé sur toutes ses copies à la fois ; si une copie ne répond pas,
  le bloc reste noté à supprimer et le prochain `sweep()` termine. Un déplacement ne touche aucun
  fichier de bloc.
- **Redémarrage** : un nœud redémarré sur le même dossier avec la même identité retrouve ses blocs
  (lus par leurs en-têtes, sans relire les données) ; ils comptent comme sa copie pendant qu'il
  rattrape les autres, rien n'est réécrit. S'il est resté arrêté plus longtemps que `tombstoneTtl`
  (10 min par défaut), il les jette et repart comme un nœud sans disque : les suppressions faites
  pendant son absence pourraient être oubliées des autres membres, et ses blocs reviendraient.
  Seuls les blocs partent : les entrées des [maps persistantes](#maps-persistantes) du nœud
  restent, y compris quand tout le cluster redémarre.
- **Arrêt de tout le cluster.** Les noms, les répertoires et les liens vers les blocs résident
  en mémoire. Après un arrêt complet, même bref, les blocs encore présents sur disque ne suffisent
  donc pas à retrouver les fichiers par leur nom. `LEGIO_PERSISTENT_MAPS=*` exclut les maps internes
  de l’arborescence. Une sauvegarde `legio.backupMaps(...)` ne contient ni ces métadonnées ni les
  blocs des fichiers.

Mesures sur un Apple M4 Pro (démo `files-on-disk`, 2 nœuds dans une JVM, 64 Mio, une copie de
secours) : écriture 156 Mio/s en mémoire, 76 Mio/s sur disque avec `fsync` ; lecture sur l'autre
nœud 723 et 693 Mio/s. Un nœud seul sans copie de secours : 229 Mio/s en écriture et 705 Mio/s en
lecture sur disque (67 et 313 Mio/s pour une arborescence chiffrée).

### Blocs dédupliqués

Un bloc est nommé par le SHA-256 de ses octets : une copie d'un fichier, une nouvelle version qui ne
change que quelques blocs, un fichier qui répète un bloc ne stockent que les blocs nouveaux, et un
bloc déjà présent n'est même pas renvoyé sur le réseau. Six instantanés quotidiens de 16 Mio dont un
bloc change chaque nuit (démo `files-dedup`) : 9 blocs stockés au lieu de 24 (ratio 2,7), écrits
deux fois plus vite (208 Mio/s contre 98 Mio/s sur disque). Un bloc part avec le dernier fichier
qui l'utilise.

```java
LegioConfig.builder()
        .service(LegioFiles.SERVICE)
        .storagePolicy("brut", FileTreeConfig.builder().deduplicated(false).build())   // chaque bloc à part
        .storagePolicy("coffre", FileTreeConfig.builder().encrypted(true).deduplicated(true).build());
```

- Actif par défaut pour une arborescence en clair, **inactif par défaut pour une arborescence
  chiffrée**. Les blocs ne sont partagés qu'à l'intérieur d'une arborescence, jamais entre deux. Dans
  une arborescence chiffrée, les membres ne voient qu'un HMAC du nom de chaque bloc, calculé avec la
  clé de l'arborescence : ils ne peuvent le comparer ni à une autre arborescence ni à un fichier
  connu. Ils voient en revanche que deux blocs de la même arborescence sont égaux (un bloc stocké au
  lieu de deux), et un écrivain de l'arborescence peut apprendre si un bloc y existe déjà en
  regardant le stockage grossir : c'est pourquoi il faut le demander.
- Sûr face aux écrivains concurrents et aux pannes : le dernier détenteur qui part retire la
  génération du bloc dans la même opération atomique, et un écrivain qui arrive ensuite écrit une
  nouvelle génération ; supprimer l'ancienne ne peut pas emporter la nouvelle. Ce qu'une panne
  laisse (détenteur sans fichier, génération à supprimer) part au `sweep()` suivant.
- Coût : quelques petites opérations de plus par bloc écrit (détenteurs, marque « stocké »,
  manifeste), une de plus par bloc lu (manifeste), négligeables devant 4 Mio d'octets. Un bloc très
  partagé garde la liste de ses détenteurs dans une entrée : quelques dizaines d'octets par fichier
  qui le porte.

### Copies d'un fichier

Un envoi n'est confirmé qu'une fois ses blocs et ses métadonnées écrits sur toutes les copies que les
membres de données présents permettent : `LEGIO_BACKUP_COUNT + 1`, ou moins dans un cluster plus
petit, jusqu'à une seule sur un nœud seul. Sinon l'envoi échoue avec une `IOException`, rien n'est publié
et l'ancien contenu reste. Perdre ensuite un nœud ne perd donc aucun fichier confirmé, tant que
chaque fichier avait au moins deux copies.

- **Copie de secours pleine** : refus immédiat, avec la raison.
- **Nœud qui tombe pendant l'envoi** : l'écriture attend qu'il soit retiré du cluster
  (`suspicionTimeout`, ou une seconde environ si son processus est tué), puis se contente des copies
  restantes ; au-delà de `operationTimeout`, elle échoue.
- **Au moins N copies** : `LEGIO_FILES_MIN_COPIES=N` (`.fileMinCopies(N)`) fixe un nombre ferme. Un
  cluster de moins de N membres de données refuse alors les envois. Avec `1`, un envoi passe même si sa
  copie de secours échoue ; elle est réessayée ensuite.
- Si une copie manque au moment de publier, le nouveau contenu peut être visible un court instant
  avant d'être retiré.
- Un déplacement ou une suppression n'attend pas la confirmation de toutes les copies.
- **Voir ce qui manque** : `clusterInfo()` compte les blocs sans toutes leurs copies
  (`blocksAtRisk`) et passe à `AT_RISK` s'il y en a, même si les partitions sont complètes ; `SAFE`
  revient quand les copies sont refaites. Même valeur dans `/info`, les consoles et la métrique
  `legio_file_blocks_at_risk` (alerter sur `sum(legio_file_blocks_at_risk) > 0`). Un manque apparaît
  en 4 secondes environ. Le nombre est un minimum : chaque nœud compare, partition par partition, son
  nombre de blocs à celui des copies de secours, pas les blocs un à un.
- Démo : `./gradlew demo -Pdemo=files-copies`.

### Statistiques des blocs

```java
FileTreeStats s = LegioFiles.on(legio, "rapports").stats();   // tout le cluster, pour une arborescence
s.fileBlocks();          // 9 : positions de bloc des fichiers (un fichier de 10 Mio en a 3)
s.storedBlocks();        // 4 : blocs distincts stockés (chacun sur backupCount + 1 membres)
s.sharedBlocks();        // 3 : blocs utilisés par plusieurs contenus (fichiers ou versions)
s.deduplicationRatio();  // 2,25 = fileBlocks / storedBlocks
s.pendingGenerations();  // 0 : copies retirées pas encore effacées partout (voir sweep())

for (MemberInfo m : legio.clusterInfo().get().members()) {     // par membre
    m.storage().ifPresent(st -> log.info("{} : {} blocs, {} octets",
            m.member(), st.blocks(), st.blockBytes()));         // copies primaires et de secours
}
```

- **Par membre** : `MemberInfo.Storage.blocks()` et `blockBytes()` comptent les blocs que garde le
  `BlockStore` du membre (sur disque avec `LEGIO_FILES_STORE=disk`, dans le tas sinon), copies
  primaires et de secours, toutes arborescences confondues ; ils sont déjà inclus dans ses entrées et
  ses octets. `legio.info()` les donne pour le nœud local, `clusterInfo()` pour chaque membre ; ce
  sont aussi les jauges `legio_file_blocks` et `legio_file_block_bytes` de `/metrics`, et deux
  colonnes de la console web (Cluster). Les octets comptent données et clé (environ 70 octets) ; sur
  disque, chaque fichier de bloc ajoute un en-tête d'une centaine d'octets.
- **Par arborescence** : `files.stats()` lit toutes les références de blocs de l'arborescence sur tous
  les membres (comme un `sweep()`) : à appeler pour un rapport, pas à chaque requête. Le résultat est
  un parcours, pas un instantané : une écriture en cours peut n'être comptée qu'en partie.
  La console web l'affiche en tête de chaque arborescence (Fichiers), à l'ouverture et sur
  « Actualiser ». Sans déduplication (arborescence chiffrée par défaut), le ratio reste 1.
- `pendingGenerations` vaut normalement 0 : une suppression efface ses blocs tout de suite sur toutes
  leurs copies. Il grandit quand un membre n'a pas répondu à un effacement ; le `sweep()` suivant les
  reprend.
- Démo : `./gradlew demo -Pdemo=files-stats`.

## Performances

Lancez `./gradlew :legio-bench:jmh` pour mesurer les opérations sur les maps, la
sérialisation, les fichiers et le calcul. Les [mesures de référence](legio-bench/README.md)
précisent la machine et les paramètres. Le build normal ne lance aucune mesure.
[`legio-benchmark`](legio-benchmark/README.md) compare Legio à Hazelcast et à Caffeine sur votre machine.

## Contribuer

Il faut un JDK 25 et Git. Docker sert seulement au [banc de pannes](#banc-de-pannes-réelles).
Pour un défaut ou une idée, ouvrez d’abord une issue. Signalez une faille de sécurité par
l’onglet Security du dépôt, sans issue publique.

Utilisez des données fictives dans les exemples. Avant de publier un extrait de journal ou une capture,
masquez les identifiants, les adresses internes et les chemins personnels. Gardez les jetons et les
clés hors du dépôt, y compris dans les exemples de configuration.

1. Créez une branche depuis `main`.
2. Écrivez le changement avec un test qui échoue sans lui.
3. Lancez les contrôles ci-dessous.
4. Ouvrez une PR et remplissez le [modèle](.github/pull_request_template.md).

```sh
./gradlew spotlessApply   # met le code au format
./gradlew build           # compile, teste et lance les contrôles
```

`build` joue aussi les simulations sur les graines 1 à 5. Le code Java est formaté par
[Spotless](https://github.com/diffplug/spotless) avec Palantir Java Format (indentation de 4 espaces,
120 colonnes). Un code non formaté fait échouer `build`.

### Contrôles d’une PR

Ils tournent sur les machines de GitHub.

| Contrôle | Ce qu’il vérifie |
| --- | --- |
| [`build`](.github/workflows/build.yml) | La compilation et les tests, sans les simulations, les démos ni le TCK JCache. D’autres contrôles s’ajoutent selon les fichiers modifiés. |
| [`modularity-review`](.github/workflows/modularity-review.yml) | Les cinq réponses du modèle de PR quand le cœur ou l’API change |

Une fois la PR approuvée, elle passe par la file de fusion : GitHub la recompile sur la dernière version
de `main`. Si elle sort de la file, son historique en donne la raison.

### Rejouer une simulation

Les simulations font tomber des membres et coupent le réseau de façon reproductible. [Nightly](.github/workflows/nightly.yml)
en joue davantage sur `main`, avec des graines fixes et des graines tirées de la date.
Un échec donne sa graine et la commande qui la rejoue seule, par exemple

```sh
./gradlew :legio-core:simTest --tests 'io.fginc.legio.sim.MapRetrySimulationTest.xxx' -Dlegio.sim.seed=20261223417
```

`-Dlegio.sim.firstSeed=F -Dlegio.sim.seeds=N` relance toute une plage, de F à F + N − 1.
Pour rejouer les tests de redémarrage sur disque et de reprise, lancez
`python3 -B scripts/ci/recovery.py` sur Linux avec Java 25.

### Dépendances

`./gradlew dependencyUpdates` recherche les versions stables de tous les modules. Le
[plugin Gradle Versions](https://plugins.gradle.org/plugin/io.github.ben-manes.versions) produit
`build/dependencyUpdates/report.txt` et `build/dependencyUpdates/report.json`, sans modifier de
dépendance. Pour rafraîchir les métadonnées en cache, ajoutez `--refresh-dependencies`.

Pour comparer les dépendances d’exécution et de test aux avis de sécurité connus, suivez le
[contrôle local avec OSV](scripts/ci/OSV.md). Il inclut les versions transitives résolues par Gradle.

Les actions GitHub sont épinglées par SHA. Le wrapper Gradle vérifie l’empreinte SHA-256 de sa
distribution et l’image de base de `legio-server` est désignée par son empreinte. Dependabot propose
les mises à jour chaque semaine, sauf celle de l’image de base (commande en commentaire dans
`legio-server/build.gradle.kts`).

### Community sans rien de privé

`./gradlew checkCommunity`, lancé par `check`, refuse une dépendance prise ailleurs que sur un dépôt public et un
module absent de [Community](docs/COMMUNITY.md#modules). Après un changement du build ou avant une livraison,
`python3 -B scripts/ci/community.py` refait la preuve entière depuis un dossier vierge, puis sans réseau. Comptez
quelques minutes et l’espace de toutes les dépendances, libéré à la fin.

### Modularité

`./gradlew checkModularity` applique les [règles communes](gradle/modularity.gradle.kts) à chaque
sous-projet Java, y compris les nouveaux. La tâche fait partie de `check`, donc aussi de `build`.
Elle analyse avec [ArchUnit](https://www.archunit.org/) les classes compilées de `main`. Les autres
jeux de sources, dont les tests et les bancs de mesure, restent hors de ce contrôle.

- Seul `legio-core` peut définir ou utiliser des classes sous `io.fginc.legio.internal`.
- Sur les chemins de compilation et d’exécution de production de `legio-core` et `legio-api`,
  une seule dépendance est admise, de `legio-core` vers `legio-api`. Les artefacts transitifs
  et les dépendances locales sont également vérifiés.
- La [liste de référence](gradle/core-surface.txt) recense les types publics, y compris les types
  imbriqués, de `io.fginc.legio`, `io.fginc.legio.api`, `io.fginc.legio.spi`, `io.fginc.legio.engine` et `io.fginc.legio.api.protocol`.
  Elle suit les méthodes publiques déclarées dans les trois derniers paquets et sur `LegioNode`,
  `Legio`, `Services`, `MemberContext` et ses types imbriqués, `MemberStructures`, `MemberConsensus`,
  `MapQueries`, `MapQueries.Client`,
  `CpSnapshot.Monitor`, `ServiceMaps`, `TypeChecks`, `ClusterInfo.Renderer`, `JvmInfo.Sampler` et les contrats
  `Option`, `Options`, `ServiceEnvironment` et `StoragePolicy` de `LegioConfig`. Le relevé inclut
  les paramètres et le retour, avec leurs arguments génériques.
- Le contrôle recense aussi les types de premier niveau des paquets `io.fginc.legio.engine`,
  `io.fginc.legio.api.protocol` et des couches internes `collections`, `compute`, `crypto`, `dataset`, `files`,
  `nearcache`, `persistence`, `query`, `raft` et `stream`, ainsi que les accès directs aux API HTTP, JDBC
  et de gestion JVM surveillées du JDK.

Un ajout ou une entrée périmée fait échouer le contrôle. Chaque module écrit son relevé dans
`build/reports/modularity/surface.txt` sous son propre répertoire. Pour examiner les deux relevés
même si le contrôle échoue, lancer depuis la racine du dépôt

```sh
./gradlew --continue :legio-core:checkModularity :legio-api:checkModularity
cat legio-core/build/reports/modularity/surface.txt legio-api/build/reports/modularity/surface.txt \
  | LC_ALL=C sort | diff -u gradle/core-surface.txt -
```

Retirer les entrées supprimées pour empêcher leur retour. Avant tout ajout, privilégier un
module séparé et justifier chaque exception selon le [guide de modularité](docs/guidelines/modularite.md).
Le contrôle ne modifie jamais la référence. Les tests d’architecture du cœur complètent ce contrôle
en vérifiant les couches, les cycles et les types internes dans les signatures, y compris dans les
génériques. Voir la [section 2 de l’architecture](ARCHITECTURE.md#2-couches-et-paquets).

Le contrôle [modularity-review](.github/workflows/modularity-review.yml) vérifie que les cinq
réponses du [modèle de PR](.github/pull_request_template.md) sont présentes pour les changements
de `legio-core` ou `legio-api`, tests et documentation compris, et pour un nouveau module.
Une modification de la description relance le contrôle sans nécessiter de commit. La revue
humaine évalue les garanties, la décision d’emplacement et les résultats des tests.
Après le commit, vérifier localement une description enregistrée dans `pr.md` avec la commande suivante.

```sh
python3 -B scripts/ci/modularity_review.py --base "$(git merge-base origin/main HEAD)" --body pr.md
```

## Banc de pannes réelles

Docker Compose et le moteur Docker doivent être disponibles. Depuis la racine, lancez
`./gradlew :legio-chaos:run -Pscenario=partition -Pduration=45 -Pseed=42`.
Le build normal exécute seulement les tests du vérificateur.

| Paramètre | Défaut | Effet |
|---|---|---|
| `scenario` | `crash` | Arrêt brutal, ou `pause`, `restart` (3 redémarrages), `partition` (2 contre 3), `clock` (+60 s) |
| `duration` | 30 | Secondes de charge, minimum 3, hors démarrage, commandes Docker et vérification |
| `seed` | 1 | Choix des victimes, sans garantie de reproduire les délais du réseau |

Le banc construit une image locale dérivée de Jib avec iptables et libfaketime.
Les cinq conteneurs ont NET_ADMIN dans leur espace réseau. Les ports HTTP sont
attribués sur la boucle locale. Réservez le projet Compose `legio-chaos` à un seul
essai. Après interruption forcée, lancez `docker compose -p legio-chaos -f legio-chaos/compose.yaml down`.

Pour tester la coupure 2 contre 3 avec une majorité de trois copies sur cinq :

```bash
LEGIO_CHAOS_BACKUPS=4 LEGIO_CHAOS_CONSISTENCY=QUORUM \
  ./gradlew :legio-chaos:run -Pscenario=partition -Pduration=36 -Pseed=51
```

Le banc vérifie que le serveur confirme le niveau demandé. Pendant la coupure,
la minorité ne peut pas réunir trois réponses. Les requêtes refusées ou expirées
figurent dans `errors`. Sans ces variables le banc conserve une sauvegarde et la
politique par défaut, qui autorise des lectures plus anciennes sur l’autre côté
d’une coupure. Le vérificateur signale ces régressions dans les deux modes.

Chaque client écrit sur son nœud, lit à tour de rôle sur les cinq et conserve une clé
témoin par écriture. Après retour à cinq membres, il relit les témoins acquittés et
le dernier registre depuis le premier nœud. Le rapport distingue erreurs de transport
ou HTTP, pertes observées, valeurs inconnues et régressions. Une requête expirée a
pu être appliquée. Une anomalie ou une vérification finale incomplète fait échouer
la commande. Une lecture obsolète peut être transitoire, et un passage vert ne prouve
pas la cohérence de toutes les répliques.

## Limites connues

- Seules les [maps persistantes](#maps-persistantes) survivent à l'arrêt de tous les nœuds. Au
  redémarrage de tout le cluster, aucune map n'est servie avant le retour des membres attendus (ou
  `persistenceRecoveryTimeout`).
- Sans secret ni TLS, un nœud reste sur sa machine ; avec `LEGIO_INSECURE=true`, tout hôte du réseau
  qui atteint le port de cluster peut rejoindre le cluster et exécuter du code sur les nœuds. Hors de
  la boucle locale, activez le secret de cluster et le mTLS ([Sécurité](#sécurité)). Configurez aussi
  les droits HTTP sur chaque serveur.
- Une écriture dont le résultat reste incertain lève `UnknownOutcomeException`. Relisez
  avant de réessayer. C'est aussi le cas d'un lot (`executeOnKeys`, `executeOnEntries`) dont un
  membre ne répond plus : les autres membres ont pu appliquer leur part.
- « Dernière écriture gagne » s'appuie sur une horloge logique hybride : une écriture faite après en
  avoir vu une autre gagne toujours, même si l'horloge de sa machine retarde. Entre deux écritures
  concurrentes (de part et d'autre d'une coupure réseau), l'heure des machines tranche : gardez-les
  synchronisées (NTP). L'horloge d'un nœud en avance de plus de `maxClockDrift` (1 min) n'est pas suivie.

- [Maps hors tas](#stockage-hors-tas) : un membre dont la mémoire native est pleine refuse aussi les
  copies de secours et les transferts de partitions qu’il ne peut garder. Le primaire réessaie la
  copie plus tard ; la comparaison périodique des copies (anti-entropie) rattrape le reste quand la
  place revient. En attendant, ce membre a une copie en moins.
- Avec un [MapStore](#map-devant-une-base-de-données) en écriture directe (write-through), la base
  reçoit l’écriture avant la mémoire : une écriture refusée faute de mémoire hors tas a déjà atteint
  la base, et la map ne la montre pas (elle la relira de la base si elle charge à la demande).

## Dépendance Gradle et publication

Pour le client HTTP, consultez les [exemples Gradle et Maven](README.fr.md#utiliser-legio-depuis-java).

### Installer le client localement

Si la version voulue manque encore sur le dépôt public, clonez le tag correspondant
et installez le client et ses deux dépendances avec un JDK 25.

```bash
git clone --branch v0.9.0 --depth 1 https://github.com/fg1nc/legio.git
cd legio
./gradlew :legio-api:publishToMavenLocal :legio-operations-api:publishToMavenLocal :legio-nuntius:publishToMavenLocal
```

Dans votre application, Maven utilise automatiquement ce dépôt local. Avec Gradle,
ajoutez `mavenLocal()` en premier dans `repositories`.

### Dépôts distants

Pour les versions également publiées sur le [dépôt Maven public de Community](scripts/release/MAVEN-R2.md#vérifier-laccès-anonyme-après-publication),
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

Le cœur suffit pour les maps partitionnées. Pour les autres fonctions, [choisissez vos modules](docs/guides/modules.md#application-java).

Pour vérifier localement, lancez `./gradlew build publishAllPublicationsToStagingRepository :legio-server:jibBuildTar`.
Les jars, sources, Javadoc et POM vont dans `build/staging`, l’image dans
`legio-server/build/jib-image.tar`.
