[Guide de Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](configuration.md)

<!-- À garder synchronisé avec configuration.md. -->

# Configuration

Tout a une valeur par défaut. `legio-server` et `legio-console` acceptent chaque réglage du membre en
option, du même nom que sa variable : `LEGIO_PUBLIC_ADDRESS` devient `--public-address`. L'option
l'emporte sur la variable, qui l'emporte sur la valeur par défaut.

```bash
legio-server --seeds=198.51.100.20:5701 --public-address=203.0.113.10 --cluster-secret-file=cluster.secret
legio-console --cluster-name=demo --lite-member members   # les options d'abord, puis la commande
legio-server --help        # les options courantes ; --help-all les montre toutes
legio-server --version     # édition, version, date de build, JVM ou natif ; de même pour legio-console et legio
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
| `LEGIO_BIND_ADDRESS` | `127.0.0.1` sans secret ni TLS, sinon `0.0.0.0` | Adresse d'écoute du transport TCP ; `LEGIO_PUBLIC_ADDRESS` reste l'adresse annoncée. Sans secret ni TLS, une adresse hors boucle locale fait refuser le démarrage (voir [Sécurité](security.fr.md#sécurité)) |
| `LEGIO_INSECURE` | `false` | `true` : un nœud sans secret ni TLS peut écouter, s'annoncer et chercher ses seeds hors de la boucle locale. **Tout hôte qui atteint le port de cluster peut alors rejoindre le cluster, lire et modifier les maps et exécuter du code sur le nœud.** Avertissement au démarrage. Seulement `true` ou `false` |
| `LEGIO_SEEDS` | aucune | `hôte[:port]` séparés par des virgules ; désactive le multicast, sauf avec `LEGIO_MULTICAST=true` |
| `LEGIO_MULTICAST` | `true` sans seeds | Découverte multicast |
| `LEGIO_MULTICAST_GROUP` | `239.255.76.73` | Groupe de la découverte multicast ; sans effet si le multicast est coupé ; le même sur tous les nœuds |
| `LEGIO_MULTICAST_PORT` | `54327` | Port UDP de la découverte multicast ; sans effet si le multicast est coupé ; le même sur tous les nœuds |
| `LEGIO_BACKUP_COUNT` | `1` | Copies de secours de chaque entrée |
| `LEGIO_PARTITION_COUNT` | `271` | Identique sur tous les nœuds |
| `LEGIO_LITE_MEMBER` | `true` pour `legio-console`, `false` ailleurs | `true` : membre « lite », ne stocke aucune donnée |
| `LEGIO_CP_MEMBERS` | `0` | Membres CP du [mode CP](cluster.fr.md#mode-cp-raft) : 0 (coupé) ou au moins 3, de préférence impair ; le même sur tous les membres |
| `LEGIO_CP_VOTERS` | aucun | Votants CP fixes, à la place de `LEGIO_CP_MEMBERS` : au moins trois `LEGIO_NODE_ID` séparés par des virgules (`legio-0,legio-1,legio-2`), la même liste sur tous les membres. Sur `legio-server`, permet aussi la [reprise des lots](../../legio-batch/README.fr.md#reprendre-un-lot-sur-un-autre-coordinateur) |
| `LEGIO_CP_SESSION_TTL_MS` | `30000` | Durée de vie de la session CP d'un membre après son dernier signe de vie ; à son terme, ses verrous et permis CP sont libérés |
| `LEGIO_CP_SNAPSHOT_ENTRIES` | `10000` | Nombre d’entrées Raft appliquées qui déclenche un [snapshot](cluster.fr.md#mode-cp-raft). Le seuil en octets peut le déclencher plus tôt |
| `LEGIO_ZONE`, `LEGIO_RACK`, `LEGIO_HOST` | aucun | Où tourne le nœud : zone, baie, machine. Les copies d'une partition vont sur des hôtes, puis des baies et des zones différents (voir [Topologie](cluster.fr.md#topologie)) ; pris en compte quand tous les membres de données en déclarent une |
| `LEGIO_PROBE_INTERVAL_MS` | `1000` | Période de sondage : chaque nœud ping un membre par période |
| `LEGIO_PROBE_TIMEOUT_MS` | `500` | Attente d'une réponse au ping avant de demander à d'autres ; inférieure à la période |
| `LEGIO_INDIRECT_PROBES` | `3` | Membres qui pinguent à la place d'un nœud sans réponse directe |
| `LEGIO_SUSPICION_TIMEOUT_MS` | `5000` | Délai laissé à un membre suspecté pour se manifester avant d'être déclaré mort |
| `LEGIO_ANTI_ENTROPY_INTERVAL_MS` | `30000` | Pause entre deux tours de réparation des partitions en millisecondes, `0` désactive la tâche |
| `LEGIO_SYNC_INTERVAL_MS` | `5000` | Échange complet des listes de membres ; délai pour se retrouver après une coupure |
| `LEGIO_COMPUTE_POLICY` | aucune | Sur `legio-server`, [répartir les créneaux de calcul](../guides/compute.fr.md#partager-les-créneaux-entre-applications) avec `admissions;application:priorité:créneaux:membre[,membre]...` |
| `LEGIO_TASK_CONCURRENCY` | nombre de processeurs | Tâches du `ClusterExecutor` exécutées en même temps sur ce nœud |
| `LEGIO_JOB_RETENTION_MS` | `0` | Durée pendant laquelle un job terminé reste inscrit, d'une minute à 3 650 jours, en millisecondes : `604800000` pour 7 jours. `0` : jusqu'à `remove`. Même valeur sur tous les membres de données (voir [Retirer les jobs terminés](compute.fr.md#retirer-les-jobs-terminés)) |
| `LEGIO_BANNER` | `true` | Bannière ASCII au démarrage (édition, version, date de build, cluster, membre ; dans le log du nœud ; `legio-console` l'affiche aussi à l'écran) |
| `LEGIO_LOG_COLOR` | `auto` | `never` : logs de `legio-server` et des démos sans couleurs (l'image Docker le fixe). Bannière et écran de la console : `auto` (terminal seulement, sans `NO_COLOR`), `always`, `never` |
| `LEGIO_JAVA_SERIALIZATION` | `true` | `false` : refuse la sérialisation Java des valeurs (voir [Sérialiseurs](serialization.fr.md#sérialiseurs)) |
| `LEGIO_JAVA_SERIALIZATION_ALLOW` | aucune | Classes acceptées par la désérialisation Java en plus du JDK (`java.base`), de Legio, des applications déployées et des types enregistrés, séparées par des virgules : `com.acme.Order`, `com.acme.*` (le paquet), `com.acme.**` (et ses sous-paquets), `com.acme.Order*`. La même liste sur tous les nœuds (voir [Sécurité](security.fr.md#sécurité)) |
| `LEGIO_PROTOCOL_VERSION` | 2 | Format des trames TCP entre membres. 2 négocie avec 1 ou 2. 1 force le format précédent. Il ne permet pas de mêler deux versions de Legio : [elles se refusent](../guides/upgrade.fr.md). Les transports SPI personnalisés gèrent leur propre format. |
| `LEGIO_BASELINE_DELAY_MS` | 0 | Durée de réservation après départ ou panne. Évite de déplacer les données d’un nœud tué que son superviseur relance aussitôt. Utiliser le même délai et une identité stable par nœud. Les UUID absents figurent dans `info().reservedMembers()`, `/info` et la console. |
| `LEGIO_DATA_DIR` | `~/.legio/<cluster>/node-<n>` | Dossier où le nœud garde son identité (`node.id`), verrouillé tant qu'il tourne. Par défaut, le premier `node-<n>` libre : plusieurs nœuds d'une machine ont chacun le leur |
| `LEGIO_NODE_ID` | aucun | Identifiant fixe du nœud, par exemple un nom de pod de StatefulSet. De 1 à 253 caractères parmi les lettres ASCII, les chiffres et `.`, `_`, `-`. Rien n’est écrit sur disque. Deux nœuds ne doivent jamais partager un identifiant |
| `LEGIO_PERSIST_IDENTITY` | `true` | `false` : nouvel identifiant à chaque démarrage, rien sur disque (tests) ; un processus redémarré est alors un nouveau membre |
| `LEGIO_PERSISTENT_MAPS` | aucune | Maps gardées sur disque d'un redémarrage à l'autre, noms ou motifs `*` séparés par des virgules (`orders,audit-*`) ; voir [Maps persistantes](maps.fr.md#maps-persistantes) |
| `LEGIO_OFFHEAP_MAPS` | aucune | Maps gardées hors du tas Java, en mémoire native, noms ou motifs `*` séparés par des virgules (`sessions,cache-*`) ; demande le module `legio-offheap` ; voir [Stockage hors tas](maps.fr.md#stockage-hors-tas) |
| `LEGIO_OFFHEAP_MAX_BYTES` | **sans limite** | Mémoire native au plus de ces maps par membre, copies primaires et de secours (`2g`, `512m`…). Hors du tas : prévoyez-la à côté de `-Xmx` et de la limite du conteneur. Sans limite, des maps qui grossissent font tuer le processus par le système (OOM) : réglez-la |
| `LEGIO_PERSISTENCE_DIR` | `<data dir>/maps` | Dossier des journaux et instantanés des maps persistantes, verrouillé tant que le nœud tourne ; obligatoire avec `LEGIO_NODE_ID` ou `LEGIO_PERSIST_IDENTITY=false` sans `LEGIO_DATA_DIR` |
| `LEGIO_PERSISTENCE_SYNC` | `interval` | `always` : une écriture rend la main une fois sur le disque (`fsync`) ; `interval` : le système la reçoit aussitôt, `fsync` toutes les `LEGIO_PERSISTENCE_SYNC_INTERVAL_MS` ; `none` : jamais de `fsync` |
| `LEGIO_PERSISTENCE_SYNC_INTERVAL_MS` | `100` | Période des `fsync` en mode `interval` |
| `LEGIO_PERSISTENCE_RECOVERY_TIMEOUT_MS` | `300000` | Attente des membres de données au redémarrage de tout le cluster ; ensuite, les partitions sans copie attendent l'accord d'un opérateur (voir [Maps persistantes](maps.fr.md#maps-persistantes)) |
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
| `LEGIO_BACKUP_DIR` | aucun | Dossier des sauvegardes des maps persistantes prises ou restaurées par nom (HTTP, `legio backup`) ; sans lui, elles sont refusées (voir [Maps persistantes](maps.fr.md#maps-persistantes)) |
| `LEGIO_FILES_STORE` | `memory` | Où un nœud de données garde les blocs des fichiers : `memory` (tas Java) ou `disk` (`<data dir>/blocks`, conservés au redémarrage, voir [Blocs sur disque](files.fr.md#blocs-sur-disque)) |
| `LEGIO_FILES_DIR` | `<data dir>/blocks` | Dossier des blocs sur disque, verrouillé tant que le nœud tourne ; obligatoire avec `LEGIO_NODE_ID` ou `LEGIO_PERSIST_IDENTITY=false` sans `LEGIO_DATA_DIR` |
| `LEGIO_FILES_MAX_BYTES` | en mémoire : moitié du tas maximal ; sur disque : sans limite | Octets de blocs au plus sur ce nœud, copies primaires et de secours (`500g`, `2t`…, puissances de 1024) ; au-delà, l'écriture du fichier échoue et rien n'est publié |
| `LEGIO_FILES_MIN_COPIES` | toutes les copies possibles | Copies écrites, primaire compris, avant de confirmer un envoi ([garantie](files.fr.md#copies-dun-fichier)). `1` : un envoi passe même si sa copie de secours échoue. Au plus `LEGIO_BACKUP_COUNT + 1` ; la même valeur sur tous les nœuds |
| `LEGIO_FILES_SYNC` | `true` | `false` : une écriture de bloc rend la main sans attendre `fsync` (plus rapide ; une coupure de courant perd les dernières écritures de ce nœud, ses autres copies les gardent) |
| `LEGIO_FILES_SCRUB_RATE` | `8m` | Octets de blocs sur disque relus par seconde en tâche de fond pour trouver les blocs abîmés, `0` désactive (1 Tio relu en 36 h environ) |
| `LEGIO_KEY_CURRENT` | aucune | Identifiant de la clé des nouvelles écritures des maps chiffrées ; défini, active les clés lues dans l'environnement (voir [Chiffrement](security.fr.md#chiffrement)) |
| `LEGIO_KEY_<id>` | aucune | Clé AES-256 `<id>`, 32 octets en base64 (`openssl rand -base64 32`) |
| `LEGIO_HMAC_KEY` | aucune | Clé HMAC des clés de map chiffrées, 32 octets ou plus en base64 ; ne change jamais |
| `LEGIO_TRUST_DIR` | aucun | Module `legio-trust` et profil individuel [Trusted Nodes](../guides/trusted-nodes.fr.md) avec mTLS obligatoire et contrôle des membres approuvés |
| `LEGIO_TLS_KEYSTORE` | aucun | Magasin PKCS12 de la clé et du certificat du nœud ; défini, active le mTLS entre nœuds (voir [Sécurité](security.fr.md#sécurité)) |
| `LEGIO_TLS_KEYSTORE_PASSWORD` | vide | Mot de passe du magasin de clés (et de la clé) |
| `LEGIO_TLS_TRUSTSTORE` | le magasin de clés | Magasin PKCS12 de l'autorité (CA) du cluster |
| `LEGIO_TLS_TRUSTSTORE_PASSWORD` | vide | Mot de passe du magasin de confiance |
| `LEGIO_TLS_PEER_VERIFICATION` | `ca` | `ca` : tout certificat signé par l'autorité ; `hostname` : il doit aussi nommer l'adresse annoncée du nœud appelé |
| `LEGIO_TLS_CERTIFICATE`, `LEGIO_TLS_PRIVATE_KEY`, `LEGIO_TLS_CA` | aucun | Le module `legio-pem` lit les trois fichiers PEM du certificat du nœud et de sa chaîne, de la clé privée non chiffrée et des autorités du cluster. Les trois ensemble, jamais avec un magasin |
| `LEGIO_TLS_RELOAD_INTERVAL_MS` | `60000` | Période de relecture des fichiers TLS, y compris ceux de `LEGIO_HTTP_TLS_…` ; `0` : seulement sur demande (voir [Renouveler les certificats](security.fr.md#renouveler-les-certificats)) |
| `LEGIO_CLUSTER_SECRET` | aucun | Secret que chaque nœud doit détenir pour rejoindre le cluster, 16 caractères au moins (`openssl rand -base64 32`) |
| `LEGIO_HTTP_PORT` | `8080`, ou le suivant libre (100 essais) | `legio-server` seulement : port de l'API HTTP. Non défini, un port occupé est sauté ; défini, ce port exactement ou le serveur s'arrête |
| `LEGIO_HTTP_BIND_ADDRESS` | `127.0.0.1` sans contrôle d’accès HTTP, sinon toutes les interfaces | `legio-server` seulement : adresse IP ou nom d’hôte de cette machine où l’API HTTP écoute, IPv6 compris (`::1`), sans port. Le contrôle d’accès est un jeton, `LEGIO_HTTP_CLIENTS` ou une [extension qui connecte des utilisateurs](../../legio-server/README.fr.md#extensions). `0.0.0.0` ouvre toutes les interfaces, IPv4 et IPv6. Sans contrôle d’accès, une adresse hors boucle locale est acceptée avec un avertissement au démarrage. Une adresse que cette machine n’a pas arrête le démarrage. L’image Docker et le chart Helm règlent `0.0.0.0` |
| `LEGIO_HTTP_PROBE_PORT` | aucun | `legio-server` seulement : autre port, à la même adresse, qui sert seulement les sondes `/health`, en HTTP simple et sans jeton. Il a ses propres connexions : les sondes ont une réponse même quand l’API a atteint `LEGIO_HTTP_MAX_CONNECTIONS`. L’API sert toujours `/health` aussi. Ce port exactement ou le serveur s’arrête. Le chart Helm règle `8081` |
| `LEGIO_JDBC` | `false` | Active le [service JDBC](../../legio-server/README.fr.md#jdbc) dans legio-server |
| `LEGIO_JDBC_BIND_ADDRESS` | `127.0.0.1` | Hors boucle locale, HTTPS obligatoire, avec des comptes JDBC ou une [extension](../../legio-server/README.fr.md#jdbc-et-extensions) qui connecte les utilisateurs |
| `LEGIO_JDBC_PORT` | `8765` | Port exact, 0 pour un port libre |
| `LEGIO_JDBC_MAX_ROWS` | `100000` | Limite de lignes par résultat |
| `LEGIO_JDBC_TABLES` | `aucune` | Maps SQL locales en lecture anonyme, séparées par des virgules |
| `LEGIO_JDBC_READERS` | `aucun` | Une ligne `nom:mot-de-passe:map,autre` par compte, 16 caractères minimum pour le secret. Remplace JDBC_TABLES. Préférer `LEGIO_JDBC_READERS_FILE` |
| `LEGIO_JDBC_WRITABLE_TABLES` | `aucune` | Noms locaux autorisés pour la création, l’ajout de colonnes nullables et les écritures par clé. Pour un compte, ajouter `:write=map,autre` dans JDBC_READERS |
| `LEGIO_JDBC_DESTRUCTIVE_TABLES` | `aucune` | Sous-ensemble de JDBC_WRITABLE_TABLES autorisé pour DROP et TRUNCATE. Par compte, ajouter `:destroy=map` après `:write=map` dans JDBC_READERS |
| `LEGIO_JDBC_DISCOVER` | `false` | Détecte les maps compatibles dans les droits accordés. Sans liste locale, toutes les maps applicatives compatibles deviennent lisibles |
| `LEGIO_JDBC_PERSISTENT_CATALOG` | `false` | Conserve les définitions SQL sur disque. Activer sur tous les membres. Les lignes dépendent de LEGIO_PERSISTENT_MAPS |
| `LEGIO_JMX` | `false` | `legio-server` seulement. `true` enregistre le MXBean local (sans port JMX distant) ; `/metrics` reste dans tous les cas |
| `LEGIO_<NOM>_FILE` | aucun | `legio-server` et `legio-console` : lit `LEGIO_<NOM>` dans ce fichier, sans son dernier saut de ligne. Un secret monté en fichier (`LEGIO_CLUSTER_SECRET_FILE`, `LEGIO_HTTP_TOKEN_FILE`, `LEGIO_HTTP_CLIENTS_FILE`, `LEGIO_TLS_KEYSTORE_PASSWORD_FILE`…) reste hors de l'environnement du processus. Définir les deux formes arrête le serveur |
| `LEGIO_HTTP_ADVERTISE` | adresse annoncée et port lié ; rien si l’API écoute sur la boucle locale et que le membre est annoncé ailleurs | `legio-server` seulement : URL de la console publiée aux autres membres, pour les liens entre consoles, derrière un proxy ou un NAT. Une URL (`https://legio-0.example.com/`) gardée telle quelle, ou `hôte[:port]` (schéma de l'API, `https` avec `LEGIO_HTTP_TLS` ; port lié par défaut) |
| `LEGIO_UI` | `true` | `legio-server` seulement : `false` coupe la console web : `/`, `/ui/` et `/api/observatory` répondent 404. Les autres API restent disponibles |
| `LEGIO_UI_THEME` | `neutre` | `legio-server` et `legio-console --ui` : couleurs, polices et icône de la console web. Un nom inconnu arrête le démarrage |
| `LEGIO_HTTP_TLS` | `true` avec `LEGIO_TLS_KEYSTORE`, `LEGIO_TLS_CERTIFICATE` ou `LEGIO_TRUST_DIR` | `legio-server` seulement : API en HTTPS (TLS 1.3) |
| `LEGIO_HTTP_TLS_KEYSTORE`, `LEGIO_HTTP_TLS_KEYSTORE_PASSWORD` | le certificat du nœud, mot de passe vide | `legio-server` seulement : certificat HTTPS présenté aux clients de l'API, [relu sans redémarrage](security.fr.md#renouveler-les-certificats) |
| `LEGIO_HTTP_TLS_CERTIFICATE`, `LEGIO_HTTP_TLS_PRIVATE_KEY` | le certificat du nœud | `legio-server` seulement : le même en deux fichiers PEM (certificat et sa chaîne, clé non chiffrée), à la place du magasin |
| `LEGIO_HTTP_TOKEN` | aucun | `legio-server` seulement, jeton opérateur avec accès complet, 16 caractères au moins |
| `LEGIO_HTTP_CLIENTS` | absent | `legio-server` seulement, une ligne `nom:jeton:read=map,rw=autre` par client, sans joker (jetons de 16 caractères au moins). `batch-read=id` et `batch-control=id` ouvrent un lot détaché, `workflow` les [fichiers de workflow](../guides/workflow-files.fr.md#7-le-lancer-sur-votre-cluster), `metrics` ouvre `GET /metrics` [et rien d’autre](security.fr.md#sécurité) |
| `LEGIO_EXTENSIONS` | absent | `legio-server` seulement. [Extensions installées](../../legio-server/README.fr.md#extensions) à démarrer, par leur nom, séparées par des virgules. Un JAR installé mais non nommé reste inactif |
| `LEGIO_BATCH_OBJECTS` | `durable-objects` | `legio-server` seulement : préfixe des maps qui gardent les JAR et les copies des [lots durables](../../legio-batch/README.fr.md#lancer-sans-application-java), et les résultats des étapes des workflows soumis au serveur, à déclarer dans `LEGIO_PERSISTENT_MAPS`. Même valeur sur tous les serveurs |
| `LEGIO_HTTP_ALLOWED_HOSTS` | aucun | `legio-server` sans jeton seulement : noms d'hôte acceptés en plus des adresses IP, de `localhost` et des noms du serveur ; `*` pour tous ([sans jeton](../../legio-server/README.fr.md#sans-jeton)) |
| `LEGIO_HTTP_MAX_CONNECTIONS` | 512 | `legio-server` et `legio-console --ui` : connexions HTTP ouvertes à la fois ; une de plus est fermée aussitôt |
| `LEGIO_HTTP_MAX_KEY_BYTES` | 389 120 | `legio-server` accepte au plus ce nombre d’octets UTF-8 par clé de map dans le chemin après décodage. Au-delà, HTTP 414 |
| `LEGIO_HTTP_REQUEST_TIMEOUT` | 60 | `legio-server` et `legio-console --ui` : secondes pour recevoir une requête entière (en-têtes et corps, téléversement compris) ; au-delà, la connexion est fermée. La réponse n'est pas limitée (flux d'événements) |
| `LEGIO_LOG_LEVEL` | `INFO` | `legio-server` seulement : niveau initial des logs. `--log-level` est prioritaire |
| `LEGIO_LOG_OPERATIONS` | `false` | `legio-server` uniquement. [Tracer les accès HTTP et JDBC et les demandes de calcul](../guides/audit.fr.md) au niveau INFO, refus compris |
| `LEGIO_LOG_BUFFER` | 5 242 880 | `legio-server` seulement : octets de logs récents conservés en mémoire, dont 20 % pour WARN et ERROR. `0` désactive le tampon |
| `LEGIO_LOG_DIR` | aucun | `legio-server` seulement : répertoire privé dédié à ce membre. Sans ce réglage, aucun fichier de logs ([fichiers et niveaux temporaires](../../legio-server/README.fr.md#historique-local-des-logs)) |
| `LEGIO_LOG_FILE_BYTES` | 104 857 600 | `legio-server` seulement : budget total des fichiers de logs en octets, minimum 100 000. Indépendant du tampon mémoire |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | aucune | `legio-server` avec [`legio-otlp`](../../legio-otlp/README.fr.md) (inclus dans l’image Docker) : destination des logs par OTLP |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | aucune | Avec le même module : destination des métriques par OTLP ([guide](../guides/metrics-grafana.fr.md)) |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | aucune | Avec le même module : destination des traces par OTLP ([guide](../guides/traces-grafana.fr.md)) |
| `LEGIO_FILE_TREE` | `demo` | Arborescence par défaut des commandes de fichiers |
| `LEGIO_CONSOLE_LOG` | `legio-console.log` du dossier courant | `legio-console` seulement : fichier des logs du nœud (l'écran ne montre que les avertissements, `logs on` pour tout) |
| `LEGIO_UPDATE_CHECK` | `true` pour `legio-console`, `false` pour `legio-server` | Signale une [nouvelle version](#nouvelle-version-disponible) de Legio |

Par code : `LegioNode.start(LegioConfig.builder().clusterName("prod").seeds("10.0.0.5").build())`.

## Nouvelle version disponible

Dans un terminal interactif, `legio-console` affiche une ligne quand une version finale plus récente est
publiée :

```
A new version of Legio is available: 0.11.0 (you have 0.10.0). https://github.com/fg1nc/legio/releases/tag/v0.11.0
```

- `legio-server` ne fait pas cette vérification par défaut. Avec `LEGIO_UPDATE_CHECK=true`, il écrit la même ligne dans ses
  logs (INFO) au démarrage.
- `LEGIO_UPDATE_CHECK=false` coupe la vérification dans la console. Elle n'a jamais lieu dans un script, pour une
  commande seule, en plein écran (`tui`), ni dans une application qui embarque Legio.
- La requête lit l'index public de `maven.getlegio.dev` en HTTPS, en arrière-plan et pendant deux secondes au plus.
  Elle n'envoie ni votre version, ni le nom du cluster, ni un identifiant. L'hébergeur du dépôt, Cloudflare, voit
  l'adresse IP, comme pour toute requête.
- Le résultat est gardé un jour dans `~/.legio_update_check`. Si ce fichier ne peut pas être écrit, chaque démarrage
  refait la requête.
- Sans accès à Internet, rien ne s'affiche. Legio n'installe jamais la nouvelle version.

## Logs

`legio-server` écrit ses logs sur la sortie d'erreur, une ligne par message (la console les écrit
dans un fichier, voir [Essayer](../REFERENCE.fr.md#essayer)) :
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

La bannière occupe au moins 114 colonnes. La première ligne associe l’édition à sa version et la deuxième
affiche le système d’exploitation et l’environnement Java. Les chemins longs se poursuivent sous la première valeur.
Au démarrage de `legio-server` et avec `legio-server --version`, la bannière indique le chemin du
lanceur ou, en exécution Java directe, celui du JAR ou des classes. La ligne `memory` donne la
mémoire libre dans le tas Java, la taille allouée et le maximum. La ligne `profiles` distingue la
configuration ordinaire (`default`) du profil géré par `--trust-dir` (`managed`) et signale la supervision.
La ligne `options` résume les réglages fournis, après prise en compte des priorités entre ligne de commande
et environnement. Les secrets sont omis et les valeurs libres restent masquées. La ligne `jvm` indique
les options explicites de mémoire et de ramasse-miettes reconnues, le cas échéant.
