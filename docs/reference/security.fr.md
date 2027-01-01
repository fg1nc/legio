[Guide de Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](security.md)

<!-- À garder synchronisé avec security.md. -->

# Sécurité et chiffrement

Le chiffrement des valeurs, puis l’authentification des membres, TLS, les jetons HTTP et les droits.

## Chiffrement

Dans une application embarquée, ajoutez [`io.fginc.legio:legio-crypto`](../../legio-crypto/README.fr.md)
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

## Sécurité

Pour **autoriser chaque nœud individuellement**, suivez le [guide Trusted Nodes](../guides/trusted-nodes.fr.md).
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
il écoute. L'API HTTP de `legio-server` suit sa propre règle :
elle écoute sur `127.0.0.1` sans contrôle d’accès HTTP, et sur toutes les interfaces avec un jeton (plus bas). Voir
[`LEGIO_HTTP_BIND_ADDRESS`](configuration.fr.md#configuration).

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

Une connexion au port de cluster a 15 secondes en tout pour finir sa poignée de main (trois fois le délai d’appel, qui
borne aussi chaque attente de l’autre côté). Un membre en traite jusqu’à 1 024 à la fois, dont 512 depuis une même adresse. Au-delà de l’une des deux
limites, il ferme la plus ancienne pour faire place à la nouvelle et le signale par un avertissement, une fois par minute
au plus. Une poignée de main prend quelques millisecondes : un cluster entier, ou des centaines de membres derrière une
même adresse, peuvent démarrer ensemble. Les connexions qui ont fini leur poignée de main ne sont pas comptées.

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

**Fichiers PEM.** Le serveur et la console incluent [`legio-pem`](../../legio-pem/README.fr.md).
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
cluster. Pour Kubernetes, voir [l'exemple cert-manager](../../charts/legio/README.fr.md#certificats-de-cert-manager).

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
(`io.fginc.legio.**`), celles des [applications déployées](compute.fr.md#calcul-distribué), les types donnés à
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
compte au moins 16 caractères (le serveur refuse de démarrer sinon). Tirez-le au hasard (`openssl rand -hex 32`). Une variable de
jeton ou son fichier présents mais vides arrêtent aussi le serveur, au lieu de servir l'API sans
jeton. Avant toute authentification, une requête doit arriver en entier dans
`LEGIO_HTTP_REQUEST_TIMEOUT` secondes et le serveur garde au plus `LEGIO_HTTP_MAX_CONNECTIONS`
connexions : des connexions laissées à moitié ne peuvent plus épuiser les descripteurs du processus,
partagés avec le port de cluster. `LEGIO_HTTP_PROBE_PORT` sert les sondes sur un port qui a ses propres
connexions, en HTTP simple et sans jeton : réservez-le à l’orchestrateur.

**Échecs d’authentification répétés.** Après dix réponses 401 consécutives pour une même
source, le serveur répond [429](https://www.rfc-editor.org/rfc/rfc6585#section-4) avant de
vérifier les identifiants sur toutes les routes protégées. Attendez le nombre de secondes indiqué
par `Retry-After`. Le délai commence à une seconde et double à chaque nouveau 401, jusqu’à
30 secondes. Un 429 ne le prolonge pas. Une authentification réussie (même suivie
d’un refus 403) ou une minute sans nouveau 401 remet le compteur à zéro. Les sondes restent accessibles.

Le serveur compte les échecs par adresse IPv4 ou préfixe IPv6 /64. Il garde jusqu’à 4 096
compteurs et retire celui dont le dernier échec est le plus ancien. Après 64 échecs en une
seconde, il répond aussi 429 à tous les clients des routes protégées tant que ce seuil
est atteint sur la dernière seconde. Une connexion réussie remet à zéro le compteur de sa
source uniquement. Les sondes restent disponibles. L’adresse est celle de la connexion. Les clients derrière
un même proxy partagent le délai, même avec un jeton valide. Limitez aussi les tentatives
par client sur le proxy. Les en-têtes de transfert ne changent pas l’adresse retenue par Legio.

**Sans jeton**, l'API n'a pas de contrôle d'accès et n’écoute que sur `127.0.0.1`. Si
`LEGIO_HTTP_BIND_ADDRESS` l’ouvre aux autres machines, tout hôte qui atteint le port lit et modifie
les données, et le serveur écrit un avertissement au démarrage. Elle refuse toujours ce qu'un navigateur
pourrait relayer pour un autre site : un `Host` qui ne nomme pas le serveur (adresse IP,
`localhost`, ses noms, ou `LEGIO_HTTP_ALLOWED_HOSTS`), une écriture dont l'`Origin` est un autre
site, et les écritures d'administration venues d'une autre machine (état, attributs, persistance,
retrait d'application) ou relayées par un proxy inverse (`Forwarded`, `X-Forwarded-For`,
`X-Real-IP`). Un relais sans en-tête, comme `kubectl port-forward`, passe pour un appel local. Voir [legio-server](../../legio-server/README.fr.md#sans-jeton).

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
  réservé, ainsi que les noms d’audit `anonymous`, `unauthenticated` et `audit`. Les jetons sont uniques, en ASCII visible sans deux-points ni espaces. Le serveur
  refuse une liste vide, un doublon ou une règle invalide au démarrage.
- Les noms de map sont exacts et sensibles à la casse, sans virgule, astérisque ni espaces
  aux extrémités. Le préfixe `__legio` est réservé. `read` permet les lectures, le listage
  des entrées et les statistiques ; une lecture ne crée jamais une file ni un topic. `rw` ajoute les modifications et suppressions, qui peuvent
  renvoyer la valeur précédente. Tout autre accès est refusé avec HTTP 403.
- `batch-read` et `batch-control` portent sur l’identifiant exact d’un
  [lot détaché](../../legio-batch/README.fr.md#piloter-depuis-une-autre-jvm). Le contrôle comprend la lecture.
  Ces droits n’ouvrent aucune map.
- `workflow` permet de vérifier, soumettre et suivre les [workflows décrits dans un fichier](../guides/workflow-files.fr.md),
  et n’ouvre aucune autre route. **Il donne pourtant un accès large aux données** : un fichier peut lire et écrire tout ce
  que les serveurs ouvrent aux workflows, soit le répertoire `LEGIO_WORKFLOW_FILES`, les bases
  `LEGIO_WORKFLOW_DATABASE_…` et **toutes les maps de l’application, sauf les maps chiffrées**, même si la ligne ne
  contient aucun `read` ni `rw`. Ce droit n’existe pas avant la 0.11.0 :
  un serveur plus ancien s’arrête au démarrage.
- `/api/maps` filtre les noms selon l’identité. Le jeton opérateur facultatif `LEGIO_HTTP_TOKEN`
  permet aussi l’accès aux routes globales, aux fichiers et à la console web. Sans les deux
  variables, le serveur conserve son fonctionnement sans contrôle d’accès.
- Utilisez `Nuntius.connect(uri, jeton)` depuis Java. La démo `./gradlew demo -Pdemo=client-rights`
  montre une lecture autorisée puis une écriture refusée. Redémarrez les serveurs pour changer
  les droits. Ces contrôles s’appliquent aux clients HTTP, les membres du cluster sont de confiance.

**JDBC.** Le [service JDBC](../../legio-server/README.fr.md#jdbc), désactivé par défaut, écoute sur son propre port et
vérifie l’appelant à chaque requête.

- Il reconnaît d’abord ses comptes `LEGIO_JDBC_READERS`, puis les utilisateurs que connecte une
  [extension](../../legio-server/README.fr.md#jdbc-et-extensions), avec les mêmes droits par map qu’en HTTP. Les jetons HTTP
  n’ouvrent pas JDBC.
- Avec une telle extension, l’accès local anonyme est refusé. Si elle est écartée au démarrage, seuls les comptes JDBC
  entrent encore.
- L’audit des opérations d’une extension couvre aussi JDBC : connexions, lectures, écritures, changements de schéma et
  refus, avec l’acteur et le résultat. Le texte SQL et les valeurs n’y figurent jamais.
- JDBC applique les mêmes délais que HTTP, avec ses propres compteurs. Les lecteurs nommés
  et les extensions partagent ces compteurs. JDBC en HTTPS exige TLS 1.3. Les noms
  `anonymous`, `unauthenticated` et `audit` sont réservés aussi pour les lecteurs JDBC.

**Métriques seulement.** `metrics` laisse un client lire `GET /metrics` sur chaque serveur, et rien d’autre : ni
maps, ni fichiers, ni logs, ni vues du cluster, ni administration (403 partout hors `/health`).

```bash
prometheus=$(openssl rand -hex 32)
export LEGIO_HTTP_CLIENTS="prometheus:$prometheus:metrics"
```

- Sur la même ligne que `read`, `rw` ou un droit sur un lot (`read=prix,metrics`), il s’y ajoute. Le jeton opérateur
  lit toujours les métriques, et les clients sans ce droit y sont toujours refusés.
- Comme tout autre client, il rend un jeton obligatoire sur toute l’API. Déclaré seul, il ne laisse aucun
  opérateur : définissez aussi `LEGIO_HTTP_TOKEN` pour la console web et l’administration, et donnez un jeton aux
  applications qui n’en avaient pas.
- Les serveurs antérieurs à 0.10.0 refusent cette règle et s’arrêtent au démarrage : mettez-les tous à jour avant de l’ajouter.
- Une extension du serveur l’accorde avec `Access.metrics()`. Son appelant est alors limité aux métriques, sauf si
  `metricsOnly()` renvoie `false`.
- **Rotation.** Les identifiants, même dans un fichier (`LEGIO_HTTP_CLIENTS_FILE`), ne sont lus qu’au démarrage. Ajoutez
  une deuxième ligne avec un autre nom et un autre jeton, redémarrez les serveurs un par un, donnez le nouveau jeton
  à Prometheus, puis retirez l’ancienne ligne et redémarrez à nouveau. Le **retrait** suit la même règle : un ancien
  jeton reste accepté par chaque serveur jusqu’à son redémarrage.

[Configuration de Prometheus](../guides/metrics-grafana.fr.md#autoriser-prometheus-à-lire-les-métriques).

Le chart Helm monte les magasins et les secrets depuis des Secrets Kubernetes existants (valeurs
`security.*`, voir [son README](../../charts/legio/README.fr.md#sécurité)). Démonstration :
`./gradlew demo -Pdemo=secure-cluster`.

Coût mesuré (2 nœuds sur la boucle locale, `put` de 100 octets avec copie synchrone, médiane de
5 séries, machine partagée très chargée) : une nouvelle connexion coûte environ 0,5 ms en clair et
2,5 à 3,5 ms en TLS (une fois par pair, puis à chaque renouvellement de la liaison, au plus une fois par heure hors changement de certificat) ; le secret n'ajoute rien
après l'ouverture. Par opération, `put` ≈ 280 µs en clair contre 255 à 305 µs avec TLS et/ou secret
(médianes p50 et moyenne), `get` distant ≈ 75 à 110 µs dans tous les modes : l'écart dû au
chiffrement (AES-GCM, quelques µs par trame) reste sous le bruit de mesure de cette machine.

### Renouveler les certificats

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
([métriques](../../legio-metrics/README.fr.md#suivre-les-certificats)). Le journal avertit au dernier cinquième de la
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

Avec [Trusted Nodes](../guides/trusted-nodes.fr.md), le certificat est l'identité approuvée par l'autorité du
profil : il n'est pas rechargé, une nouvelle identité s'obtient par invitation.

### Évaluer un déploiement bancaire

Commencez sur un réseau isolé avec des données fictives. Consignez la version et les preuves
suivantes avant de décider quelles données confier au cluster.

| Contrôle | Preuve à recueillir |
| --- | --- |
| Accès | Vérifiez [l’approbation et la révocation des membres](../guides/trusted-nodes.fr.md), le mTLS entre membres et HTTPS côté client. Séparez les jetons d’exploitation, d’application et de supervision. Remplacez un jeton sur chaque serveur et vérifiez le refus de l’ancien partout. |
| Stockage | Inventoriez les volumes chiffrés qui hébergent les journaux, les instantanés, les fichiers temporaires et les sauvegardes. Testez la [restauration](../guides/persistence.fr.md) après rotation des clés. Le chiffrement des valeurs de map ne couvre que les données sélectionnées. |
| Audit | Centralisez le [journal d’administration](../guides/audit.fr.md) hors des membres. Retrouvez une modification refusée et son auteur après redémarrage. Vérifiez la durée de conservation et les droits de modification de l’archive. |
| Distribution | Relevez l’origine et l’empreinte de chaque archive. Vérifiez la signature de l’éditeur si votre politique l’exige. |
| Reprise | Mesurez les pertes et le temps de restauration dans un environnement séparé. Le placement par zone ne garantit aucune réplication entre sites indépendants. |

Suivez séparément [OIDC](https://github.com/fg1nc/legio/issues/33) et le [chiffrement au repos,
la rotation et la signature des artefacts](https://github.com/fg1nc/legio/issues/20). Ces objectifs
de la feuille de route ne constituent pas des preuves pour la 0.11. Si un contrôle obligatoire
reste sans équivalent vérifié, gardez le traitement hors production.
