<!-- À garder synchronisé avec README.md. -->

# legio-server

[English](README.md)

Un nœud Legio autonome, pour Docker et Kubernetes : il démarre `LegioNode.start()`, puis sert sur un port
HTTP une petite API (maps de chaînes, santé, métriques, état du cluster), le protocole client v1 et la
[console web](../docs/reference/observability.fr.md#console-web). Il ne stocke que les données du cluster et n'a pas besoin des
classes de vos applications.

- **Dépend de** : [`legio-core`](../legio-core/README.fr.md), [`legio-metrics`](../legio-metrics/README.fr.md),
  [`legio-reports`](../legio-reports/README.fr.md), slf4j (rendu par Logback, `src/main/resources/logback.xml`) et `jdk.httpserver`.
  Il n'utilise que `io.fginc.legio`, `io.fginc.legio.api` et `io.fginc.legio.spi`, jamais `io.fginc.legio.internal`.
- **Classe principale** : `io.fginc.legio.server.LegioServer`. Une application embarquée peut aussi
  appeler `HttpApi.local(legio)` (module `io.fginc.legio.server`, boucle locale, sans authentification) :
  c'est ce que font les démos.

Les modules courants sont inclus et activés. Voir [ce que contient le serveur](../docs/guides/modules.fr.md#serveur-et-console).

## Lancer

```bash
./gradlew :legio-server:run                           # un nœud, dans Gradle
./gradlew :legio-server:installDist
legio-server/build/install/legio-server/bin/legio-server   # ou `legio-server` après ./gradlew devInstall
./gradlew :legio-server:jibDockerBuild                # image locale legio-server:<version> et :latest
export LEGIO_CLUSTER_SECRET="$(openssl rand -base64 32)"
docker compose -f docker/compose.yaml up -d           # trois nœuds, avec ce secret
```

Pour télécharger le serveur de la bêta publique, utilisez
`docker pull ghcr.io/fg1nc/legio:0.11.0`. L’image fonctionne sous Linux amd64 et arm64.
Pour un déploiement reproductible, épinglez le digest indiqué dans les
[notes de version](https://github.com/fg1nc/legio/releases).

L'image tourne en uid/gid 1000, jamais en root : un volume monté doit être inscriptible par cet
utilisateur (`chown 1000:1000`, ou `fsGroup: 1000` dans Kubernetes). Le fichier compose la lance en
lecture seule (`/tmp` en `tmpfs`), sans capability, et ne publie l'API que sur la boucle locale de
la machine (`127.0.0.1`, port choisi par Docker : `docker compose port --index 1 node 8080`).

Les réglages se donnent en options ou en variables, du même nom : `--seeds` ou `LEGIO_SEEDS`.
`legio-server --help` montre les options courantes, `--help-all` les montre toutes. Avec Docker, ajoutez-les
après le nom de l'image. Voir [Configuration](../docs/reference/configuration.fr.md#configuration).

```bash
legio-server --cluster-name=demo --http-port=8080
```

Sans Docker, plusieurs nœuds sur une machine se trouvent par multicast ; sans secret de cluster ni
TLS, leur port de cluster écoute sur `127.0.0.1` et ils restent sur la machine (voir
[Sécurité](../docs/reference/security.fr.md#sécurité)) ; l’API HTTP a [sa propre adresse](#adresse-découte) ;
les ports (5701, 5702… pour le cluster, 8080, 8081… pour l'API) se décalent tout seuls. Le démarrage écrit
l'URL publiée et celle de la console :

```
Legio server 127.0.0.1:5701 (43afb993) ready, HTTP API on port 8080, published as http://127.0.0.1:8080/
HTTP API for this machine only, since it asks for no token. To open it to the other machines, set LEGIO_HTTP_TOKEN, or LEGIO_HTTP_BIND_ADDRESS=0.0.0.0 to open it without access control
Web console: http://localhost:8080/
```

```bash
curl -X PUT --data monde localhost:8080/maps/demo/bonjour
curl localhost:8080/maps/demo/bonjour
```

L'image Jib part de `eclipse-temurin:25-jre`, épinglée par empreinte, expose les ports 5701 et 8080, règle
`-XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError` et met `LEGIO_MULTICAST=false` : donnez-lui
`LEGIO_SEEDS` (un nom DNS qui désigne tous les nœuds). Elle met aussi `LEGIO_HTTP_BIND_ADDRESS=0.0.0.0` : les ports
publiés du conteneur décident alors de qui atteint l’API. Sur `SIGTERM`, le serveur tente de transmettre ses
données avant de quitter, sans garantie de réussite. Pour Kubernetes, utilisez le [chart Helm](../charts/legio/README.fr.md).

L'image choisit le ramasse-miettes G1 par `JDK_JAVA_OPTIONS`. Dans un petit conteneur, Java prendrait Serial,
qui peut arrêter un membre plus d'une seconde. G1 prend plus de processeur : avec une limite stricte
de 0,25 processeur, les calculs sont plus lents qu'avec Serial. Pour en prendre un autre, remplacez la variable :
`-e JDK_JAVA_OPTIONS=-XX:+UseZGC`. Ne le mettez pas dans `JAVA_TOOL_OPTIONS` : Java refuse de démarrer avec
deux ramasse-miettes.

Lancé par `./gradlew :legio-server:run` ou par le script de la distribution, le serveur a aussi
`-XX:+ExitOnOutOfMemoryError` : à court de mémoire, il s'arrête et les autres membres prennent ses
partitions. Avec `java -cp …` ou depuis un IDE, ajoutez l'option vous-même.

## JDBC

Le serveur embarque Apache Avatica et Calcite. JDBC reste désactivé par défaut.
Pour ouvrir le port sur la boucle locale et autoriser deux tables en lecture seule, lancez

```bash
./gradlew :legio-server:run --args='--jdbc --jdbc-tables=orders,samples'
# Ou avec la distribution installée
LEGIO_JDBC=true LEGIO_JDBC_TABLES=orders,samples legio-server
```

Connectez le [pilote Legio](../legio-jdbc/README.fr.md) à `jdbc:legio://127.0.0.1:8765` sans identifiants.
Avec `--jdbc` seul, le catalogue est vide. Le serveur ne charge aucune donnée de démonstration.
Une map autorisée apparaît dès qu’un membre déclare ses colonnes dans
[`SqlMaps`](../legio-jdbc-server/README.fr.md). Utilisez les noms exacts, séparés par des virgules.

Pour limiter l’accès par compte, remplacez `--jdbc-tables` par `--jdbc-readers-file=/run/secrets/jdbc`.
Le fichier contient une ligne `utilisateur:mot-de-passe:orders,samples` par lecteur, avec un secret
distinct du jeton HTTP, sans deux-points et d’au moins 16 caractères. Protégez ce fichier.
Les lecteurs sont obligatoires quand l’API HTTP exige une authentification, sauf si une
[extension](#extensions) connecte les utilisateurs. Les jetons HTTP n’ouvrent pas JDBC.
Hors de la boucle locale, `--jdbc-bind-address` exige des lecteurs ou une telle extension, et HTTPS. JDBC reprend le certificat de
l’API HTTPS et utilise alors une URL comme `jdbc:legio:https://sql.example.org:8765`.
Le port `--jdbc-port` doit être libre. La valeur 0 demande un port attribué par le système et affiché au démarrage.
`--jdbc-max-rows` limite chaque résultat à 100 000 lignes par défaut.

### Tables gérées et écritures

Pour créer la table `customers` et conserver son schéma et ses données sur ce poste, lancez

```bash
./gradlew :legio-server:run --args='--jdbc --jdbc-writable-tables=customers --jdbc-persistent-catalog --persistent-maps=customers --data-dir=./legio-data'
```

Connectez-vous à `jdbc:legio://127.0.0.1:8765`. Exécutez les instructions une à une.

```sql
CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR(100) NOT NULL, city VARCHAR(100));
INSERT INTO customers (id, name, city) VALUES (42, 'Camille', 'Lyon');
UPDATE customers SET city = 'Paris' WHERE id = 42;
SELECT * FROM customers WHERE id = 42;
DELETE FROM customers WHERE id = 42;
```

La table réserve un nom dans `SqlMaps`. La map distribuée `customers` contient des valeurs
`Row` indexées par une clé Java `Long`. Une déclaration Java existante ou une map non vide
bloque la création. Réservez ces noms aux tables gérées. Une écriture Java directe peut
contourner le schéma. Les [limites SQL](../legio-jdbc-server/README.fr.md#écritures-par-clé)
s’appliquent aussi aux requêtes préparées.

`--jdbc-writable-tables` accorde la lecture, la création et les écritures à tous les clients locaux.
Pour les comptes nommés, utilisez uniquement le fichier de lecteurs et ajoutez par exemple
`:write=customers` à la fin de la ligne du compte autorisé. Les autres comptes restent en lecture seule.
La persistance du catalogue s’active sur **tous** les membres de stockage, même sans écoute JDBC.
Elle conserve les définitions de `SqlMaps`. Les données nécessitent aussi `--persistent-maps=customers`.
Pour tester le redémarrage, arrêtez le serveur avant le DELETE, relancez la même commande et refaites le SELECT.
Avec ces deux options, [la sauvegarde des maps](../legio-backup/README.fr.md#catalogue-sql) inclut
les définitions SQL et les lignes. Activez la persistance de chaque table gérée, même vide,
sur les clusters source et cible. Les droits et les mots de passe restent propres au serveur cible.

### Évolution et suppression des tables

Un compte disposant du droit d’écriture peut ajouter une colonne nullable à une table gérée.
Les anciennes lignes renvoient `NULL` dans cette colonne. Préparez à nouveau les requêtes après une
modification du schéma.

```sql
ALTER TABLE customers ADD COLUMN country VARCHAR(80);
UPSERT INTO customers (id, name, city, country) VALUES (42, 'Camille', 'Lyon', 'France');
```

Deux opérations demandent une autorisation supplémentaire. `TRUNCATE TABLE` efface les lignes
en conservant la table. `DROP TABLE` supprime aussi sa définition. Le serveur refuse ces deux
opérations sur une map Java déclarée ou découverte. Sauvegardez vos données avant toute suppression.

- En local, ajoutez `--jdbc-destructive-tables=customers` à `--jdbc-writable-tables=customers`.
- Par compte, utilisez par exemple `operator:<secret>:customers:write=customers:destroy=customers`
  dans le fichier de lecteurs. Remplacez `<secret>` par un mot de passe distinct d’au moins 16 caractères.
  Une autorisation de suppression doit porter sur une table déjà accessible en écriture.

Les passerelles JDBC coordonnent les changements de schéma avec les écritures par clé.
Une opération en conflit peut renvoyer `40001`. Cette coordination utilise une map répliquée.
Elle suppose un cluster connecté. Les écritures Java directes ne participent pas à cette coordination.

### Découverte des maps

`--jdbc-discover` active la détection des maps compatibles, en lecture seule. Avec des comptes ou
une liste locale, elle se limite aux noms autorisés. **Sans liste en local, toutes les maps applicatives
compatibles deviennent lisibles**, y compris les futures maps. Les noms réservés à Legio sont exclus.
Une déclaration `SqlMaps` est prioritaire. Sinon, le service examine au plus 32 entrées.
Les valeurs `Row` donnent leurs colonnes. Les clés et valeurs scalaires donnent `map_key` et `map_value`.

```sql
SELECT map_key, map_value FROM prices;
```

Une map vide, des types incompatibles ou une colonne toujours nulle dans l’échantillon empêchent
l’inférence. Une ligne incompatible hors échantillon peut faire échouer la lecture. Déclarez le
schéma explicitement pour garantir la stabilité des colonnes et éviter le coût de la découverte.

## Maintenance

Pour un arrêt planifié, suivez le [guide de maintenance](../docs/guides/maintenance.fr.md).
`legio-server --supervise` permet le redémarrage sur demande après évacuation
et la relance automatique après une sortie inattendue. Le drain reste actif
après redémarrage jusqu’à la réintégration explicite.

## Routes

| Route | Rôle | Accès |
|---|---|---|
| `/health/live`, `/health/ready` | `UP` pour live, `READY` ou 503 (`JOINING` ou `MAINTENANCE`) pour ready | toujours ouvert |
| [`/cluster/audit`](../docs/guides/audit.fr.md) | GET des 256 dernières demandes de modification du cluster sur ce serveur | jeton opérateur obligatoire |
| `/cluster/maintenance` | GET pour le suivi, PUT avec `key=uuid@génération` et `value=start`, `resume`, `stop` ou `restart`, avec `heap=8g` pour [changer la mémoire Java](../docs/guides/maintenance.fr.md#changer-la-mémoire-java) au redémarrage | [compte local, profil Trusted Nodes administrateur ou jeton opérateur](../docs/guides/maintenance.fr.md) |
| `/health/safe/<1–300>` | attend jusqu'à ce nombre de secondes que le cluster soit `SAFE` : `SAFE` ou 503 `NOT_SAFE` (avant un arrêt ou un redémarrage) ; une attente de 5 s au plus n'est jamais refusée (sonde readiness), une plus longue est limitée à 2 à la fois par adresse appelante, 429 au-delà | toujours ouvert |
| `/maps/<map>[/<clé>]` | `GET`, `PUT` (`?ttl=<s>` déprécié, corps jusqu'à 1 Mio, 413 au-delà), `DELETE` sur des chaînes ; sans clé, une page d'entrées `clé=valeur` (`?limit=`, 1 000 par défaut, 10 000 au plus ; `?cursor=`), la suivante nommée par l'en-tête `Legio-Next-Cursor`, absent après la dernière. En-tête `X-Legio-Consistency` | droits par map |
| `/stats/<map>` | statistiques de la map (`?local` : ce nœud seulement) | droits par map |
| `/v1/maps/<map>/entries/<clé>` | [protocole client v1](../clients/README.fr.md) | droits par map |
| `GET /api/observatory` | [Mesures locales](../docs/reference/observability.fr.md#console-web) de la JVM et p99 des lectures HTTP de maps, si la console est activée | opérateur |
| `GET /api/observatory/about` | Version, date de construction, Java et système de ce serveur, si la console est activée | opérateur |
| `GET /api/observatory/traffic` | [Trafic des maps Java et HTTP](../docs/guides/observatory-http.fr.md) par membre et pour le cluster, sur 30 secondes, si la console est activée | opérateur |
| `GET /api/observatory/jvm?member=<uuid>&generation=<génération>` | [Ressources de la JVM sélectionnée](../docs/guides/observatory-jvm.fr.md), si la console est activée | opérateur |
| `GET /api/observatory/cp` | [Vue CP locale](../docs/guides/observatory-cp.fr.md), si la console est activée | opérateur |
| `GET /api/observatory/streams` | [Compteurs des flux du membre](#flux-continus-et-retard-cdc), si la console est activée | opérateur |
| `POST /api/observatory/streams/cursor` | [Retard CDC d’une partition](#flux-continus-et-retard-cdc) en lecture seule, si la console est activée | opérateur |
| `POST /api/network?peers=west,east` | [Test direct depuis ce membre](#diagnostic-réseau) | opérateur |
| `/info` | état du cluster en JSON (`?format=text` : texte ; `?shared=true` : [relevé partagé](../docs/reference/observability.fr.md#console-web) pour une page qui se rafraîchit) | opérateur |
| `/members` | membres | opérateur |
| `/metrics` | jauges Prometheus de ce nœud | opérateur, ou [droit `metrics`](../docs/guides/metrics-grafana.fr.md#autoriser-prometheus-à-lire-les-métriques) |
| `/cluster/state` | `GET` ou `PUT ?value=ACTIVE\|FROZEN\|PASSIVE` | opérateur ; `PUT` : voir [administration sans jeton](#sans-jeton) |
| `/cluster/tls` | certificats de **ce** membre, `{"expires":"…","reloads":1,"failures":0,"failure":null}`. `GET` : état. `POST` : relit d'abord les magasins et renouvelle les liaisons ; 409 avec la raison dans `failure` s'ils sont refusés. 404 sans TLS. Voir [Renouveler les certificats](../docs/reference/security.fr.md#renouveler-les-certificats) | opérateur ; `POST` : voir [administration sans jeton](#sans-jeton) |
| `/`, `/api/files` | console web et son API JSON des fichiers (lecture seule) | opérateur |
| `/applications` | `GET` : applications déployées en JSON, `{"applications":[{"id":"billing-v2","classes":12,"bytes":48210,"deployedAt":"2026-12-21T10:15:30.123Z"}]}`, triées par identifiant (`?format=text` : tableau `ID CLASSES BYTES DEPLOYED`, vide sans application) | opérateur |
| `/applications/<id>` | `DELETE` : retire l'application ([`undeploy`](../docs/reference/compute.fr.md#code-et-langages)) ; 204, ou 404 si aucune n'a cet identifiant | opérateur ; voir [administration sans jeton](#sans-jeton) |
| `/api/maps` | API JSON des maps, en lecture seule (un client ne voit que ses maps) | droits par map |
| `/api/maps?format=names` | `GET` pour la complétion de [`legio`](../legio-cli/README.fr.md). Un nom par ligne en UTF-8, sans les maps système ni les noms contenant des caractères de contrôle | droits par map |
| `/api/maps?details=stats` | `GET` donne les maps utilisateur et leurs statistiques en JSON ou avec `&format=text` | lecture par nom |
| `/api/maps/<map>` | `GET` donne les statistiques complètes en JSON | lecture |
| `/map-ops/<map>/keys`, `…/list` | `GET` donne une page de clés ou d'entrées | lecture |
| `/map-ops/<map>/size`, `…/contains/<clé>` | `GET` renvoie un entier ou un booléen | lecture |
| `/map-ops/<map>/putIfAbsent/<clé>`, `…/replace/<clé>` | `PUT` avec la valeur en corps renvoie `true` si la condition est satisfaite, sinon `false` | écriture |
| `/map-ops/<map>/putIfAbsentTtl/<clé>` | `PUT` comme `putIfAbsent`, avec la durée de vie dans `X-Legio-Ttl-Millis` (obligatoire, 0 : sans expiration). Une valeur présente garde sa durée | écriture |
| `/map-ops/<map>/putMaxIdle/<clé>`, `…/putIfAbsentMaxIdle/<clé>` | `PUT` avec la valeur en corps, la durée de vie dans `X-Legio-Ttl-Millis` et l'inactivité admise dans `X-Legio-Max-Idle-Millis` (obligatoires, 0 : sans cette limite). Le premier renvoie la valeur précédente, ou 201 s'il n'y en avait pas ; le second `true` ou `false` | écriture |
| `/map-ops/<map>/setTtl/<clé>` | `PUT` sans corps change la durée de vie d'après `X-Legio-Ttl-Millis` (obligatoire, 0 : sans expiration). `false` si l'entrée est absente ou expirée | écriture |
| `/map-ops/<map>/clear` | `DELETE` vide la map | opérateur |
| `/map-ops/<map>/removeAllWhere` | `POST` avec un prédicat en corps (`this = 'closed'`, `*` pour tout) supprime les entrées qui le vérifient et renvoie leur nombre. [Garanties et limites](../docs/reference/maps.fr.md#entrées-qui-vérifient-un-prédicat) | opérateur |
| `/map-ops/<map>/executeOnEntries` | `POST` applique `SET`, `APPEND` ou `REMOVE` aux entrées qui vérifient un prédicat et renvoie leur nombre, pour les [clients Legio](../clients/openapi.yaml) | opérateur avec jeton |
| `/map-ops/<map>/evict/<clé>` | `DELETE` retire l'entrée de la mémoire, sans toucher au [stockage externe](../docs/reference/maps.fr.md#agir-sur-la-mémoire-ou-sur-le-stockage-seulement). `false` si elle n'y était pas | écriture |
| `/map-ops/<map>/evictAll` | `DELETE` fait de même pour toutes les entrées | opérateur |
| `/map-ops/<map>/putTransient/<clé>` | `PUT` avec la valeur en corps écrit en mémoire seulement, avec la durée de vie de `X-Legio-Ttl-Millis` (facultatif, 0 : sans expiration) ou celle de la map | écriture |
| `/map-ops/<map>/flush` | `POST` sans corps écrit dans le stockage externe ce qui attend. La réponse vient à la fin : 200, ou 503 si tout n'est pas confirmé, la cause dans le journal du serveur | opérateur |
| `/map-ops/<map>/loadKeys?replace=true\|false` | `POST` avec 64 clés au plus, une par ligne en Base64 URL suivie de `:`, les charge depuis le stockage externe et renvoie combien la map en détient. `replace` (obligatoire) : relire aussi celles qu'elle a déjà | écriture |
| `/replicated/<map>/entries/<clé>` | `GET`, `PUT`, `DELETE` sur la copie locale répliquée, avec propagation asynchrone | lecture ou écriture par nom |
| `/replicated/<map>/…` | mêmes routes `keys`, `list`, `size`, `contains/<clé>`, `clear` que sous `/map-ops` | mêmes droits |

Pour fixer une durée de vie, préférez `PUT /v1/maps/<map>/entries/<clé>` avec
l’en-tête `X-Legio-Ttl-Millis` en millisecondes. Seule la route historique
`PUT /maps/<map>/<clé>` accepte `ttl` en secondes. Un paramètre de requête inconnu
ou répété sur cette écriture entraîne une réponse HTTP 400.

Sur `/maps`, `/v1/maps`, `/map-ops` et `/replicated`, le serveur compte les octets UTF-8 de la
clé **après** décodage du chemin. Ainsi `%C3%A9` représente deux octets. La limite inclusive
`LEGIO_HTTP_MAX_KEY_BYTES` (`--http-max-key-bytes`, entier positif) vaut 389 120 par défaut.
Une clé plus longue donne HTTP 414 avec `{"error":"key_too_large"}` avant tout accès à l’entrée.
La limite du corps reste indépendante (HTTP 413). Cette option ne modifie ni les clés Java
ni leur répartition entre les membres. Les clés des paramètres de requête restent hors de ce réglage.

Le JDK 25 limite séparément la ligne de requête et les en-têtes dans leur ensemble à 380 Kio par
défaut. L’URL encodée, le nom de map et les en-têtes consomment ce budget. Une requête trop
longue peut donc être interrompue avant d’atteindre Legio. Si vous avez augmenté cette limite
et utilisez des clés de plus de 380 Kio, ajustez aussi `LEGIO_HTTP_MAX_KEY_BYTES`.

Ces routes manipulent des chaînes. Une valeur Java d’un autre type, ou d’une classe que le
serveur ne connaît pas, donne HTTP 409 sur `GET`, `PUT` et `DELETE` des entrées `/v1/maps/<map>/entries/<clé>` et `/maps/<map>/<clé>`,
`PUT /map-ops/<map>/replace/<clé>` et `PUT`, `DELETE /replicated/<map>/entries/<clé>` ; la valeur
reste intacte, même en cas d’écriture concurrente ([écritures vérifiées](../docs/reference/maps.fr.md#écritures-vérifiées-par-type)).
`putIfAbsent` ne modifie jamais une valeur présente et renvoie `false`, quel que soit son type.
`DELETE /map-ops/<map>/clear` vide la map quels que soient les types.
Une clé réécrite plus de 100 fois par d’autres pendant la vérification donne 503 sans rien écrire.

Encodez séparément le nom et la clé en UTF-8 dans l'URL. Sous `/map-ops` et `/replicated`,
les corps de `PUT` acceptent du texte UTF-8 jusqu'à 1 Mio. Les droits portent sur le même nom
pour les deux types de map. L'en-tête `X-Legio-Consistency` vaut pour les opérations à clé unique
des maps partitionnées. Les nouvelles routes refusent les noms réservés à Legio.

Exemple de page, `GET /map-ops/cities/keys?q=fr&offset=0&limit=10` renvoie
`{"matched":1,"offset":0,"limit":10,"keys":["FR"]}`. Pour `list`, le tableau `entries` contient
des objets `key` et `value`. Le serveur filtre par sous-chaîne sans distinction de casse, trie puis
applique la pagination en mémoire (50 par défaut, au plus 500). Ajoutez `&format=text` pour le texte.

Les noms proposés viennent du même relevé que `/api/maps`. Une map vide sans trace de suppression
n'y figure pas. Si un membre ne répond pas, la liste peut être partielle.

Dès que `LEGIO_HTTP_TOKEN` ou `LEGIO_HTTP_CLIENTS` est défini, chaque requête hors `/health` exige
`Authorization: Bearer <jeton>` ; chaque jeton compte au moins 16 caractères, sinon le serveur
refuse de démarrer. Une variable de jeton (ou sa forme `_FILE`) définie mais vide arrête aussi le
serveur : un Secret pas encore rempli ne laisse jamais l'API ouverte. Une réponse 500 ne donne jamais le message de l'exception : le journal du
serveur le donne.

### Adresse d’écoute

`LEGIO_HTTP_BIND_ADDRESS` (`--http-bind-address`) donne l’adresse où l’API écoute : une adresse IPv4 ou IPv6 de la
machine, ou un nom qui la désigne, sans port. Une adresse invalide arrête le serveur avant qu’il rejoigne le cluster.

| Contrôle d’accès HTTP | Réglage absent | Adresse hors boucle locale demandée |
|---|---|---|
| Aucun | `127.0.0.1`. Le log dit comment ouvrir | Acceptée, avec un avertissement au démarrage |
| `LEGIO_HTTP_TOKEN`, `LEGIO_HTTP_CLIENTS` ou extension qui connecte des utilisateurs | Toutes les interfaces | Acceptée |
| Extension nommée mais écartée, sans jeton | Toutes les interfaces, 401 à chaque appel | Acceptée, 401 à chaque appel |

`0.0.0.0` ouvre toutes les interfaces, IPv4 et IPv6. L’image Docker et le chart Helm la règlent, avec ou sans jeton.
Les sondes `/health` suivent la même adresse. Quand l’API n’écoute que sur la boucle locale et que le membre est
annoncé à une autre adresse, le serveur ne publie pas son URL : elle mènerait les autres machines à elles-mêmes.

### Port des sondes

`LEGIO_HTTP_PROBE_PORT` (`--http-probe-port`) ajoute un port qui sert seulement `/health/live`, `/health/ready` et
`/health/safe/…`, à la même adresse que l’API. Réglez-le quand un orchestrateur redémarre le serveur selon ses sondes :
ce port a ses propres connexions, donc les sondes ont une réponse même quand l’API a toutes les siennes
(`LEGIO_HTTP_MAX_CONNECTIONS`).

```bash
legio-server --http-port=8080 --http-probe-port=8081
curl http://localhost:8081/health/live
```

Il répond en HTTP simple, même quand l’API est en HTTPS : une sonde ne dépend d’aucun certificat, et sa réponse ne dit
que l’état du membre. Ne publiez pas ce port aux clients. L’API sert toujours `/health` sur son propre port. Le chart
Helm utilise ce réglage.

### Sans jeton

Sans `LEGIO_HTTP_TOKEN` ni `LEGIO_HTTP_CLIENTS`, l'API n'a pas de contrôle d'accès : réservez ce
mode à un poste de développement ou à un réseau de confiance. Par défaut, seule la machine du serveur
l’atteint. Trois protections restent, car le navigateur de quiconque atteint
le serveur pourrait sinon servir de relais à un autre site :

- `Host` doit nommer ce serveur : une adresse IP, `localhost`, l'hôte de son URL publiée
  (`LEGIO_HTTP_ADVERTISE`) ou de son membre, ou un nom de `LEGIO_HTTP_ALLOWED_HOSTS` (liste séparée
  par des virgules, `*` pour tous). Sinon 403 : une page ne peut pas faire pointer son propre nom
  vers le serveur pour le lire (DNS rebinding).
- Une requête qui peut écrire (tout sauf `GET`, `HEAD`, `OPTIONS`) et porte un en-tête `Origin` doit
  venir de la même origine que `Host`, ou d'un hôte de `LEGIO_HTTP_ALLOWED_HOSTS`. Sinon 403 : un
  formulaire d'un autre site n'écrit rien. Les outils (`curl`, CLI, clients) n'envoient pas
  d'`Origin`.
- Les écritures d'administration (`PUT /cluster/state`, `PUT /cluster/attribute`, `POST /cluster/tls`,
  `POST /cluster/persistence/…`, `DELETE /applications/<id>`) ne répondent qu'à la boucle locale ;
  d'une autre machine, 403. Une requête relayée par un proxy inverse (en-tête `Forwarded`,
  `X-Forwarded-For` ou `X-Real-IP`) n'est pas locale : 403 aussi. Un relais sans en-tête
  (`kubectl port-forward`, tunnel SSH) ne se distingue pas d'un appel local : quiconque peut
  l'utiliser administre un serveur sans jeton. `/compute/` (déployer ou lancer du code) exige toujours le jeton
  opérateur.

Les lectures d'une file ou d'un topic (`GET`) ne créent rien : une structure absente est vide, et
sa capacité est fixée par sa première écriture.

## Calcul et coordination portables

Les [opérations HTTP](../clients/openapi.yaml) de `/portable/compute/`, `/portable/schedule/`,
`/portable/cp/`, `/portable/cp-semaphore/`, `/portable/cp-map/`, `/portable/reference/`, `/portable/latch/` et `/portable/object/`
acceptent des POST au format `fields` de 4 Mio maximum. Les plans de calcul désignent des
opérations prédéfinies ou une classe déjà déployée. Le dépôt d’un JAR de confiance reste
une opération d’administration séparée.

| Accès | Opérations |
| --- | --- |
| Lecture de la map | `query` |
| Écriture de la map | `execute-on-key`, `execute-on-keys` |
| Droit `batch-read` ou `batch-control` sur le lot, ou jeton opérateur | `batch`, `batch-page` |
| Droit `batch-control` sur le lot, ou jeton opérateur | `batch-control` |
| Opérateur ou serveur sans authentification | Description, inventaires, états, aperçus et comptages, `list` et `statistics` des [objets](../docs/reference/objects.fr.md) |
| Administration | `undeploy`, accessible aussi en boucle locale directe sans authentification configurée |
| Jeton opérateur obligatoire | Modifications globales, exécution et planification de tâches, lecture de leur résultat, démarrage et annulation de traitements, sessions CP, références atomiques, comptes à rebours, `destroy` d’un objet |

Le serveur conserve au plus 256 sessions HTTP CP. Chaque requête après `open` doit revenir au
même serveur avec `X-Legio-Session`. Protéger cet en-tête comme le jeton opérateur et exclure
les deux des journaux du proxy. Un bail expiré, une session fermée ou un serveur redémarré
renvoie HTTP 410. Voir [les règles de coordination](../legio-api/README.fr.md#sessions-cp).

## Structures distribuées

Les règles `read=nom` et `rw=nom` portent sur le nom exact de la structure. Ce nom donne
les mêmes droits pour une map, une multimap, une file, un compteur, un ensemble, un topic, un journal circulaire et une liste. Choisissez des
noms distincts si les droits diffèrent. Les lectures demandent `read` ou `rw`, les requêtes
`POST` exigent `rw`, sauf `contains` et `sessionGet`. Seul `id` fonctionne avec tout jeton valide sans droit par nom.

| Méthode et route | Résultat |
|---|---|
| `GET /structures/counter/<nom>/get`, `POST /structures/counter/<nom>/add` | Compteur local, après ajout du nombre signé fourni en corps pour `add` |
| `POST /structures/counter/<nom>/sessionGet`, `…/sessionAdd?delta=5` | Total et observation, sur une ligne de champs. Le corps contient l'observation précédente, ou rien. Une copie en retard répond 412 sans rien changer |
| `GET /structures/set/<nom>/list` | Éléments triés |
| `POST /structures/set/<nom>/add`, `…/remove` | Booléen indiquant si l'élément en corps a modifié l'ensemble |
| `POST /structures/set/<nom>/contains`, `GET …/size` | Présence de l'élément en corps, nombre d'éléments |
| `POST /structures/queue/<nom>/offer` | Booléen indiquant si le texte en corps a été ajouté |
| `POST /structures/queue/<nom>/offerWait?timeoutMillis=500` | Comme `offer`, en attendant une place de 0 à 300000 ms |
| `GET /structures/queue/<nom>/size`, `…/peek` | Taille ou premier élément sans retrait |
| `POST /structures/queue/<nom>/poll?timeoutMillis=5000` | Retrait du premier élément, avec attente facultative de 0 à 300000 ms. `waitMillis` reste compatible avec les anciens serveurs et `wait` en secondes (0 à 300) est déprécié |
| `POST /structures/topic/<nom>/publish` | Numéro de séquence du message en corps |
| `POST /structures/topic/<nom>/publishAll` | Numéro de séquence du premier message. Corps au format `fields` : un `+` puis le message en base64url sans remplissage, séparés par des points |
| `POST /structures/multimap/<nom>/add/<clé>`, `…/remove/<clé>` | Booléen indiquant si la valeur en corps a modifié la clé. HTTP 409 si la clé est pleine |
| `GET /structures/multimap/<nom>/values/<clé>`, `…/count/<clé>` | Valeurs dans leur ordre d'ajout, ou leur nombre |
| `POST /structures/multimap/<nom>/removeAll/<clé>` | Valeurs retirées avec leur clé |
| `POST /structures/ringbuffer/<nom>/add?ringCapacity=1000` | Séquence de l'élément en corps. Avec `overflow=refuse`, `-1` si le journal est plein |
| `GET /structures/ringbuffer/<nom>/read?ringCapacity=1000&from=-1&max=64` | Éléments à partir de cette position, et position suivante. `timeoutMillis` attend le premier, de 0 à 300000 ms. HTTP 410 si des éléments manquent |
| `GET /structures/ringbuffer/<nom>/bounds?ringCapacity=1000` | Plus ancienne séquence, plus récente et nombre d'éléments |
| `POST /structures/list/<nom>/add`, `…/insert?index=2` | Indice de l'élément en corps, ajouté à la fin ou inséré avant cet indice. HTTP 409 si la liste est pleine |
| `POST /structures/list/<nom>/set?index=2`, `…/remove?index=2` | Élément remplacé par le corps, ou retiré |
| `GET /structures/list/<nom>/get?index=2`, `…/size` | Élément, ou nombre d'éléments |
| `GET /structures/list/<nom>/page?limit=64&cursor=<curseur>` | Éléments consécutifs et curseur de la page suivante. Sans `cursor`, la première page. HTTP 409 si des éléments ont changé de place depuis la page précédente |
| `GET /structures/id` | Nouvel identifiant du membre |

Encodez le nom et la clé comme segments UTF-8. Les valeurs sont du texte UTF-8 limité à 1 Mio par requête.
`publishAll` accepte 64 messages de 1 Mio au plus, et 4 Mio de corps. Un message invalide fait refuser le lot entier.
Les réponses texte se terminent par un saut de ligne sauf pour une chaîne vide. Avec `format=json`,
la réponse est un scalaire JSON ou un tableau pour l'ensemble et la multimap. Les routes `session` gardent leur ligne de champs. Sur file vide, `peek` et `poll` donnent
HTTP 204, même avec `format=json`. Une valeur vide donne HTTP 200.
Si la tête de file contient un objet Java autre qu’une chaîne, `peek` et `poll` répondent HTTP 409.
L’élément reste en tête et doit être consommé avec un type compatible.

Sur `poll`, `offerWait` et la lecture d’un journal circulaire, un paramètre inconnu
ou répété donne HTTP 400. Pour `poll`, utilisez une seule des trois options
`timeoutMillis`, `waitMillis` ou `wait`. Sans option, le retrait est immédiat.

Pour les files et les topics, le paramètre `capacity` fixe la capacité au premier accès.
Valeurs par défaut respectives de 2147483647 et 128. Répétez la même valeur à chaque appel.
Une autre valeur donne HTTP 400. La [console](../legio-cli/README.fr.md#structures-distribuées)
utilise ces routes en mode ponctuel et dans le shell.

Pour un [journal circulaire](../docs/reference/ring-buffer.fr.md), `ringCapacity` est obligatoire. `read` et `bounds` rendent un objet
JSON dont les séquences sont des chaînes. L'erreur HTTP 410 donne `oldest`, la plus ancienne séquence gardée,
et `resumeAt`, la position où reprendre.

Pour une [liste](../docs/reference/list.fr.md), un indice qu'elle n'a pas donne HTTP 416, sans rien changer. `page` rend un objet JSON :
`elements`, et `next`, qui vaut `null` après le dernier élément. Avec `format=fields`, la ligne porte le curseur, ou `~`, puis les éléments.

## Événements en direct

Chaque requête exige le droit de lecture sur le nom exact quand les jetons sont configurés.
Les noms et clés sont encodés en UTF-8 dans l’URL. Ces routes renvoient un flux
`text/event-stream` avec une ligne `data:` par événement, en JSON par défaut ou avec
`?format=text` pour le texte. Désactivez la mise en tampon du proxy.

| Route GET | Effet |
|---|---|
| `/events/maps/<nom>?key=<clé>` | Écoute les modifications futures. Sans `key`, écoute toutes les clés. |
| `/events/entries/<nom>?key=<clé>&values=false` | Même écoute, pour les écouteurs du contrat commun. `where=<prédicat>` remplace `key` et ne garde que les entrées qui le vérifient. `values` vaut `true` par défaut. |
| `/events/replicated/<nom>?key=<clé>&values=false` | Écoute la copie de ce serveur d’une map répliquée, avec les mêmes paramètres. |
| `/events/queues/<nom>?values=false` | Écoute les éléments d’une file : `ADDED` avec l’élément dans la nouvelle valeur, `REMOVED` avec l’élément dans l’ancienne, sans clé. Ne retire rien et ne crée pas la file. |
| `/events/sets/<nom>?values=false` | Même forme, pour la copie de ce serveur d’un ensemble. |
| `/events/follow/<nom>?format=fields&where=<prédicat>` | Donne les entrées qui vérifient le prédicat, puis leurs changements, pour `follow` et les vues locales. Une ligne par appel : `ENTRY`, `REMOVED`, `STALE`, `LOADED` ou `UNREADABLE`, puis la partition et ses arguments. Sans reprise : chaque connexion redonne tout. |
| `/events/topics/<nom>?capacity=128` | Lit les messages retenus, puis les suivants. La capacité se fixe au premier accès. |

```bash
curl -N -H "Authorization: Bearer $LEGIO_TOKEN" "$LEGIO_SERVER/events/maps/cities?key=FR"
curl -N -H "Authorization: Bearer $LEGIO_TOKEN" -H "Last-Event-ID: 42" "$LEGIO_SERVER/events/topics/actu"
```

Le serveur envoie un commentaire initial puis un commentaire toutes les deux secondes environ
en l’absence de données. À la reconnexion, renvoyez dans `Last-Event-ID` le dernier `id` reçu
dans une trame complète. Pour un topic, il désigne la prochaine séquence à lire. Si le tampon
ne la contient plus, le flux indique la perte et reprend au plus ancien message disponible.
Un flux de topic relit le primaire aussitôt après un message, puis de moins en moins souvent en
l'absence de messages, jusqu'à une lecture toutes les deux secondes : un message arrive alors avec
deux secondes de retard au plus. Une identité (ou, sans jeton, une adresse) garde au plus 8 flux
ouverts à la fois, et le serveur au plus la moitié de `LEGIO_HTTP_MAX_CONNECTIONS` ; au-delà, 429.
Pour une map, l’identifiant 0 permet de signaler une reconnexion. La nouvelle écoute commence
alors par `EventsLost` avec un nombre inconnu. Une file locale de 256 lignes protège l’écouteur
des lecteurs lents. Son débordement et les pertes signalées par le primaire sont aussi indiqués.

Exemple de perte sur un topic, `{"type":"EventsLost","partition":-1,"count":3}`.
Le nombre ou la partition valent -1 quand ils sont inconnus. Avec `key` ou `where`, le membre primaire
filtre : les autres changements n’arrivent pas à ce serveur et ne sont pas signalés comme perdus.
Un prédicat illisible donne 400. Une map chiffrée refuse `where` avec 503. Les [règles d’entrée et de
sortie du prédicat](../docs/reference/maps.fr.md#une-clé-ou-un-prédicat) sont celles des écouteurs d’un membre.

## Configuration

Toutes les variables `LEGIO_*` du cœur s'appliquent. Le [tableau de la référence](../docs/reference/configuration.fr.md#configuration)
décrit chaque réglage, ceux du serveur compris (ports, HTTPS, jetons, limites HTTP, logs, OTLP). Les plus utiles :

| Variable | Défaut | Effet |
|---|---|---|
| `LEGIO_HTTP_PORT` | 8080, ou le suivant libre | Défini, ce port exactement ou le serveur s'arrête |
| `LEGIO_HTTP_BIND_ADDRESS` | `127.0.0.1` sans contrôle d’accès, sinon toutes les interfaces | [Adresse d’écoute](#adresse-découte) de l’API |
| `LEGIO_HTTP_PROBE_PORT` | aucun | [Port réservé aux sondes](#port-des-sondes) `/health` |
| `LEGIO_HTTP_TOKEN` | aucun | Jeton opérateur, accès complet ; 16 caractères au moins |
| `LEGIO_HTTP_CLIENTS` | aucun | Un client par ligne : `nom:jeton:read=map,rw=autre`, `nom:jeton:workflow` pour lancer des workflows, ou `nom:jeton:metrics` pour lire seulement `/metrics` ([droits](../docs/reference/security.fr.md#sécurité)) |
| `LEGIO_HTTP_TLS` | `true` si le nœud utilise TLS | API en HTTPS (TLS 1.3) |
| `LEGIO_<NOM>_FILE` | aucun | Lit `LEGIO_<NOM>` dans un fichier : un secret monté reste hors de l'environnement du processus |
| `LEGIO_UI` | `true` | `false` désactive la console web |
| `LEGIO_LOG_OPERATIONS` | `false` | [Journal local des accès](../docs/guides/audit.fr.md) HTTP et JDBC et des demandes de calcul, avec ou sans extension |
| `LEGIO_UPDATE_CHECK` | `false` | `true` signale dans les logs une [nouvelle version](../docs/reference/configuration.fr.md#nouvelle-version-disponible) de Legio |
| `LEGIO_EXTENSIONS` | aucune | [Extensions](#extensions) à démarrer, par leur nom |
| `LEGIO_LOG_LEVEL` | `INFO` | Niveau initial du serveur. `--log-level` est prioritaire |
| `LEGIO_LOG_DIR` | aucun | Répertoire des [fichiers de logs](#historique-local-des-logs). Sans ce réglage, aucun fichier |

`LEGIO_CP_VOTERS`, une variable du cœur, active en plus sur le serveur la
[reprise des lots par un autre membre](../legio-batch/README.fr.md#reprendre-un-lot-sur-un-autre-coordinateur)
et les [workflows](../legio-workflow-yaml/README.fr.md#par-la-ligne-de-commande-et-par-http).

Une configuration invalide (HTTPS sans magasin de clés, client mal écrit, port pris) s'écrit dans le
log et arrête le processus avec le code 1. Détails de la sécurité : [Sécurité](../docs/reference/security.fr.md#sécurité).

### Extensions

Une extension ajoute au serveur une connexion (annuaire, badge…), une destination pour l’audit d’administration
ou un service de membre, sans recompiler Legio.

**Installer.** Copiez ses JAR dans le dossier `drivers`, à côté de `lib`, ou montez-les dans `/app/drivers` avec
Docker. Nommez-la ensuite dans `LEGIO_EXTENSIONS`. Une extension s’exécute dans le processus du serveur, avec tous ses
droits : n’installez que du code de confiance.

**Connexion.** Les jetons du serveur sont toujours vérifiés en premier. Une extension qui connecte des utilisateurs
rend l’authentification obligatoire, même sans jeton configuré. Chaque droit est refusé par défaut. Dans l’audit, le
nom d’un utilisateur est précédé de celui de l’extension, par exemple `ldap:alice`.
Le [service JDBC](#jdbc) suit la même règle : ses comptes `LEGIO_JDBC_READERS`, puis les extensions. Voir
[JDBC et extensions](#jdbc-et-extensions).
`Access.metrics()` ouvre `/metrics` et limite l’appelant à cette route. S’il a aussi des droits sur des maps, des
lots ou des workflows, `metricsOnly()` doit renvoyer `false`. `Access.workflows()` ouvre les fichiers de workflow.

**Audit.** Une extension d’audit reçoit chaque demande d’administration une fois exécutée, avant l’envoi de la réponse.
L’appelant attend donc la fin de l’écriture : limitez sa durée. Seul le refus d’un appelant inconnu est transmis après
la réponse. Les créations, modifications et suppressions de tables par JDBC suivent cette règle.

**Panne.** Une extension absente, incompatible ou en erreur au démarrage est écartée et le log en donne la raison.
Le membre démarre quand même, avec ses données et ses calculs. L’API refuse alors tout appelant sans jeton du
serveur : gardez `LEGIO_HTTP_TOKEN` comme accès de secours. Seule une liste `LEGIO_EXTENSIONS` mal écrite arrête le serveur.

| Situation | Membre | API |
|---|---|---|
| Extension installée, non nommée | Démarre | Inchangée |
| Extension nommée, démarrée | Démarre | Jetons du serveur, puis connexion de l’extension |
| Extension nommée, écartée | Démarre | Jetons du serveur seulement. Sans jeton : 401, sauf `/health`. JDBC : comptes `LEGIO_JDBC_READERS` seulement |
| Erreur pendant une connexion ou un contrôle de droit | Continue | Refus de cette demande |
| Erreur pendant l’écriture de l’audit | Continue | Inchangée, erreur dans le log. L’audit du serveur garde la ligne |

**Accès aux données et calculs.** Une extension peut fournir un récepteur facultatif via
`ServerExtension.operationAudit()`. Il reçoit les requêtes HTTP et JDBC de données (`data.*`) et les requêtes HTTP de calcul
(`compute.*`), y compris les refus. Les noms d’actions sont prédéfinis et excluent les noms des ressources,
les clés, les valeurs et les arguments. L’acteur, l’adresse source, le membre et le code HTTP restent visibles.
Les opérations ne remplissent ni l’historique de `/cluster/audit` ni son log d’administration.

Le serveur appelle le récepteur sur le fil de la requête. Une écriture lente augmente donc la latence.
Le résultat décrit la réponse HTTP du membre contacté. Un code 2xx indique une demande acceptée, un 4xx
un refus (y compris 404 et 409). Une soumission acceptée ne garantit pas la réussite du calcul.
Les appels Java internes et les étapes exécutées par les autres membres ne produisent pas de ligne HTTP supplémentaire.

**Exécutions des tâches finies.** Une extension peut fournir séparément
`ServerExtension.executionAudit()`. Ce rappel facultatif est vide par défaut. Un membre sans service de calcul
conserve les autres fonctions de l’extension. Sur chaque membre qui confirme une transition de `ClusterJobs`,
le rappel reçoit un `AdminAction` et un UUID d’exécution opaque. Une reprise conserve cet UUID. Réutiliser
le nom d’une tâche après retrait crée une nouvelle exécution.

Le membre qui accepte la tâche signale `submitted`. Celui qui confirme l’issue signale `succeeded`,
`failed` ou `cancelled`. Un retrait avant connaissance de l’issue donne `unknown`. Sur un même membre,
la soumission précède son issue. Sur plusieurs membres, les observations peuvent arriver dans le désordre,
se répéter ou manquer en cas de panne. Installer le récepteur sur chaque membre, rapprocher les observations
par UUID et dédupliquer par couple (UUID, résultat). Aucune relecture automatique n’est assurée.

L’action vaut `compute.execution`. Elle porte l’heure d’observation, l’UUID du membre observateur, sa
génération, le résultat, une source vide, l’acteur `cluster` et le statut zéro. Aucun identifiant métier,
argument, résultat applicatif, message d’erreur ou jeton n’est transmis. Les refus HTTP restent dans
`operationAudit()`. Le rappel peut être concurrent et doit rendre la main rapidement. Une exception
d’un récepteur ne change ni l’issue de la tâche ni la notification des autres récepteurs.

**Écrire la vôtre.** Implémentez `ServerExtension` et son `Provider` (paquet `io.fginc.legio.server.spi`), puis déclarez le
fournisseur dans `META-INF/services`.
[`BadgeExtension`](../legio-examples/src/main/java/io/fginc/legio/examples/security/BadgeExtension.java) est un exemple
complet à recopier, essayé par la démo `server-extension`. Vos tests étendent `ServerExtensionContract`, publié avec
les fixtures de test de ce module :

```kotlin
dependencies {
    compileOnly("io.fginc.legio:legio-server:$legioVersion")
    testImplementation(testFixtures("io.fginc.legio:legio-server:$legioVersion"))
}
```

`ServerExtension.CONTRACT` donne la version des contrats. Un serveur écarte une extension compilée pour une autre
version. Une extension ne peut pas encore ajouter de route HTTP, ni connecter un utilisateur par cookie.

#### JDBC et extensions

**Connexion.** Le pilote Legio envoie `user` et `password` en HTTP Basic à chaque requête, pages suivantes comprises.
Un compte de `LEGIO_JDBC_READERS` est reconnu en premier. Sinon, chaque `SignIn` reçoit la requête, avec l’en-tête
`Authorization: Basic …`. Une extension qui ne lit que des jetons `Bearer` refuse donc les connexions du pilote.
Un appelant inconnu reçoit 401 (SQLState `28000`). JDBC applique [les limites HTTP](../docs/reference/security.fr.md#sécurité)
aux lecteurs et aux extensions, avec ses propres compteurs. Le serveur répond 429 pendant le délai.

Les droits de `Access` s’appliquent à la table du même nom. Ils sont relus à chaque requête, pages suivantes comprises.

| Droit | Effet en JDBC |
|---|---|
| `map(nom, false)` | Voir et lire la table. Seules les maps déclarées dans `SqlMaps` apparaissent, et les autres avec `--jdbc-discover` |
| `map(nom, true)` | `CREATE TABLE`, `ALTER TABLE`, `INSERT`, `UPSERT`, `UPDATE`, `DELETE` |
| `operator()` | Les deux précédents sur toutes les tables, plus `TRUNCATE` et `DROP`, comme `clear` et `destroy` en HTTP |
| `metricsOnly()` | JDBC refusé (403) |

`LEGIO_JDBC_TABLES` et `LEGIO_JDBC_WRITABLE_TABLES` ouvrent un accès anonyme. Le serveur refuse de démarrer si une
extension connecte aussi des utilisateurs.

**Audit.** `operationAudit()` reçoit une ligne par opération, avant l’envoi de la réponse.

| Action | Opération |
|---|---|
| `data.sql.connect` | Ouverture d’une connexion, ou identifiants refusés |
| `data.sql.metadata` | Liste des tables, des colonnes ou des clés |
| `data.sql.read` | `SELECT`. Une seule ligne, avant la première page |
| `data.sql.write` | `INSERT`, `UPSERT`, `UPDATE`, `DELETE`. Un lot entier donne une seule ligne |
| `data.sql.ddl` | `CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`, `TRUNCATE TABLE` |
| `data.sql.unknown` | Requête refusée sans opération reconnue, par exemple une instruction non prise en charge |

- `CREATE`, `ALTER` et `DROP` ajoutent une deuxième ligne, `table.create`, `table.alter` ou `table.drop`, dans
  [`/cluster/audit`](../docs/guides/audit.fr.md), son log et `audit()`. C’est le cas même sans `operationAudit()`.
  Une extension qui écrit les deux audits dans le même journal reçoit donc deux lignes.
- **Acteur.** Le compte JDBC, `<extension>:<nom>`, `anonymous` en accès local ou `unauthenticated`.
- **Résultat.** `refused` signifie que rien n’a changé : droit absent, instruction ou valeur invalide, doublon, conflit, limite.
  `error` couvre les pannes, les issues inconnues et les lots interrompus après une première écriture. Le code HTTP vaut 500 pour toute
  instruction en échec : lisez le résultat.
- **Cible.** `AuditSink.recordWithTargets` donne le nom des tables. `AuditSink.record`, seule méthode connue des
  extensions écrites pour la 0.10.0, ne le reçoit pas. Une instruction refusée cite seulement les tables déclarées
  dans `SqlMaps` qui suivent `FROM`, `JOIN`, `INTO`, `UPDATE` ou `TABLE`.
- **Jamais transmis.** Le texte SQL, les valeurs, les paramètres et les messages d’erreur.
- **Sans ligne.** La préparation réussie d’une instruction, les pages suivantes, la fermeture et les tests de connexion
  `SELECT 1` et `SELECT 'keep alive'`. Une lecture qui échoue ou perd son droit après la première page ajoute une ligne.
- **Panne.** Comme en HTTP, l’appelant attend la fin de l’écriture et une exception va seulement dans le log du serveur.
  Un récepteur lent occupe l’une des 32 places du service.

### Historique local des logs

Avec `LEGIO_LOG_DIR`, chaque fichier garde une génération précédente (`.1`) de même capacité.
Les deux générations de `legio-errors.log` se partagent 80 % du budget pour les WARN, ERROR et
les INFO de démarrage, d’arrêt et de changement des membres. Les 20 % de `legio-recent.log`
reçoivent tous les niveaux émis, alertes comprises. Les rotations sont indépendantes.
Lors d’une réduction du budget, déplacer au préalable les fichiers trop grands pour la nouvelle
limite, sinon le démarrage échoue. Réserver l’accès au compte du serveur. Le masquage de motifs
courants (jetons, mots de passe, identifiants dans une URL) ne garantit pas l’absence de secrets.

Les WARN identiques successifs sont résumés à la lecture du tampon, au changement de WARN,
au premier événement après dix minutes ou à l’arrêt. Cette réduction concerne le tampon et les fichiers.
L’écriture asynchrone peut perdre des lignes si la file de 512 événements est pleine ou en cas
d’erreur disque. L’en-tête `X-Legio-Log-File-Drops` indique le nombre de rejets et d’erreurs
depuis le démarrage. La [console](../legio-console/README.fr.md) peut lire les alertes conservées
après redémarrage. Un membre arrêté reste inaccessible.

## Voir aussi

[README racine](../README.fr.md) · [ARCHITECTURE.md](../docs/ARCHITECTURE.fr.md) (console web, clients HTTP v1) ·
démos de [`legio-examples`](../legio-examples/README.fr.md) : `web-console`, `client-rights`, `client-v1`,
`nuntius`. Client Java sans dépendance : [`legio-nuntius`](../legio-nuntius/README.fr.md).

## Requêtes et index

`GET /map-ops/{map}/query?where=cost%3E5&aggregate=sum%3Acost&group=town.id`
accepte aussi `select=__key,cost` à la place de l’agrégat. Sans agrégat, la réponse est une page :
1 000 lignes par défaut (`?limit=`, 10 000 au plus) et 16 millions de caractères au plus, triées
dans la page ; l'en-tête `Legio-Next-Cursor` nomme la suivante (`?cursor=`), absent après la
dernière. Le serveur ne garde qu'une page d'entrées à la fois : une requête sur une map plus grande
que sa mémoire ne le fait plus tomber. Le filtre s'applique alors entrée par entrée, sans index.
La CLI et la console suivent les pages et affichent tout. Les conditions suivent la
[syntaxe de la console](../legio-cli/README.fr.md#requêtes-et-index).
`GET /map-ops/{map}/indexes` liste les index. Ces deux lectures exigent le droit de lecture de la map.
Sur cette dernière route, `PUT ?path=cost&type=sorted` et `DELETE ?path=cost` sont réservés à l’opérateur.
JSON par défaut, `format=text` pour le texte. Les index à chaud sont volatils.

## Arborescences et transferts

Les fichiers sont des ressources globales protégées par le jeton opérateur, comme `/api/files`.
`GET /file-ops/trees` liste les arbres. Sous `/file-ops/`, utiliser `GET ls|directory|cat|stat`,
`POST mkdir|mv`, `DELETE rm` ou `PUT upload` avec les paramètres `tree`, `path` et, pour `mv`,
`target`. Les lectures de métadonnées utilisent [le format structuré](../clients/openapi.yaml) et les clients assurent le rendu. Le corps du PUT est le flux brut, la réponse
indique le nombre d’octets. La lecture binaire utilise `GET /api/files/{tree}/download?path=...`.
L’en-tête `Content-Length` annonce la taille de la version ouverte, y compris pour un fichier vide.
Si la lecture d’un bloc échoue en cours de transfert, la connexion est interrompue. Vérifier la
taille reçue avant de publier le fichier, même avec une réponse HTTP 200.

## Diagnostic réseau

L’onglet [**Membres → Liaisons**](../docs/reference/observability.fr.md#console-web) des deux consoles lance
`POST /api/network?peers=west,east` à la demande. Donnez de un à huit identifiants complets
distincts de membres distants `ALIVE` ou `SUSPECT` dans la vue locale. Le serveur vérifie toute
la liste avant l’envoi et utilise les adresses de ces membres. Une liste invalide donne HTTP 400.
Une seule série de tests est admise à la fois par console (HTTP 429 si elle est occupée).

Chaque cible reçoit un seul ping Legio, avec le délai `LEGIO_PROBE_TIMEOUT_MS`, sans relais
ni nouvelle tentative. La réponse JSON indique le membre source (`localMember`, `generation`),
le début du test en UTC (`started`) et un tableau `peers`. Chaque élément contient `uuid`,
`generation` et `status` (`REACHABLE`, `TIMEOUT`, `MEMBER_CHANGED`, `NO_ACK` ou `FAILED`).
Pour `REACHABLE`, `elapsedMicros` mesure la durée depuis l’appel local jusqu’à l’acquittement
de cette cible, en microsecondes. Le diagnostic ne modifie ni l’état SWIM ni les données.

L’onglet [**Membres → Flux**](../docs/guides/observatory-flux.fr.md) utilise les routes
opérateur `GET /api/observatory/link` et `POST /api/observatory/key` lorsque l’interface
web est activée. Le corps du POST contient trois lignes UTF-8 séparées par LF, sans LF final,
par exemple `string\norders\nA-42`. Limite de 4 096 octets, sans paramètre d’URL.
La réponse contient `partition`, `replicas` (primaire en premier) et `samples` (compteurs
des membres qui ont répondu). Chaque route accepte quatre requêtes par seconde et par
service, puis renvoie HTTP 429. Le serveur ne renvoie ni la clé ni la valeur.

## Administration du cluster

Routes globales opérateur sous `/cluster/`. `GET members|partitions|migrations|quorum|metrics`
répond en JSON ou en texte avec `?format=text`. `GET attribute?key=zone` et
`PUT attribute?key=zone&value=ouest` ciblent le nœud contacté. Les valeurs sont publiques.
`GET state` et `PUT state?value=ACTIVE` conservent le texte par défaut et acceptent
`format=json`. La réponse indique l’état local, la propagation est asynchrone.

## Jobs et applications

Sous `/compute/`, les routes globales `GET jobs|cron|services` et `GET status?id=...` renvoient les
inscriptions et leur état. Les POST exigent un opérateur authentifié. `deploy?id=...` reçoit un JAR
de confiance, limité à 4 096 entrées et 16 Mio décompressés. Les classes s’exécutent dans le processus
des membres. `submit|schedule|service` prennent `id`, `app`, `class` et, pour `schedule`, `cron` en UTC.
`task` prend `app`, `class`, `target=all|member|key` et selon la cible `member` (UUID) ou `map` et `key`.
`cancel?id=...` retire le job. JSON par défaut ou `format=text`. La liste et le retrait des applications
utilisent les routes existantes sous `/applications`.

## État, sauvegarde et restauration

`GET /cluster/persistence`, `POST /cluster/persistence/backup?name=nightly` et
`POST /cluster/persistence/restore?name=nightly` acceptent aussi `format=text`.
Le JSON reste la réponse HTTP par défaut. Le répertoire est celui du serveur contacté.
La CLI choisit le texte sans `--json`. Les autorisations opérateur restent nécessaires.

## Jobs Dataset et suivi des étapes

[Suivre les lots durables](../legio-batch/README.fr.md#suivre-un-lot-et-mesurer-le-risque) avec `GET /api/observatory/batches`,
[comprendre l’exécution d’un workflow](../legio-workflow/README.fr.md#comprendre-une-exécution) avec `GET /api/observatory/workflows`, et
[suivre les tâches distribuées et leurs ressources](../docs/guides/compute-history.fr.md#suivre-les-tâches-et-mesurer-leurs-ressources) avec `GET /api/observatory/compute` lorsque l’interface web est activée.

[Retrouver un calcul et lire un résultat publié](../docs/guides/compute-history.fr.md) depuis Observatory ou avec `GET /api/datasets/result?id=…`.

`POST /api/datasets/run?map=cities&action=count` ou `action=distinct` attend le résultat
et renvoie les champs `id` et `count`. `GET /api/datasets/jobs` accepte un filtre facultatif
`id` et renvoie la progression par étape. Pour une seule réponse de job, l’en-tête
`X-Legio-Job-State` permet au client de terminer le suivi. Les deux routes utilisent
les droits opérateur et acceptent `format=text`. JSON par défaut.

## Flux continus et retard CDC

Dans **Calculs → Flux continus** (`#streams`), la partie haute affiche les mesures du **membre contacté**.
`GET /api/observatory/streams` renvoie son UUID, sa génération et `local` (`null` si le moteur est désactivé).
`subtasks` indique combien de sous-tâches sont actives. Les autres compteurs cumulent les opérations depuis le
démarrage, tous jobs confondus. Les entrées et sorties concernent les échanges entre sous-tâches. Une chaîne
source-destination sans échange peut afficher zéro même si elle traite des données. Une même donnée peut aussi
être comptée à plusieurs étapes. Les éléments tardifs écartés sont comptés séparément. La contre-pression (`backpressureMs`) additionne les millisecondes
d'attente de crédit en aval, y compris les attentes simultanées. La variation entre deux mesures du même membre
et de la même génération permet de voir si l’attente continue à augmenter.

Pour lire la position d’un abonné nommé à une [capture de map](../legio-stream-client/README.fr.md#suivre-les-mutations-dune-map), indiquez la map,
l’abonné, la capacité exacte de la capture et le numéro de partition. Le suivi s'arrête en quittant l’onglet.
L’API prend ces quatre champs en UTF-8 séparés par un saut de ligne LF, sans LF final (4 096 octets au total).
Les identifiants restent dans le corps de la requête. Voici une lecture de la partition 7 de la map `orders`.

```sh
printf 'orders\nfacturation\n10000\n7' | curl -sS -H "Authorization: Bearer $LEGIO_HTTP_TOKEN" \
  --data-binary @- http://127.0.0.1:8080/api/observatory/streams/cursor
```

La mesure porte sur **une partition logique du cluster**. Elle utilise `MapChangeSource.progress` sans créer,
avancer ni réinitialiser de curseur. Si le nom est inconnu, la prochaine lecture part du dernier instantané.
Le résultat ne prouve donc ni l’existence de l’abonné ni l’activité de la capture. Les positions des checkpoints
des jobs et le retard temporel de sources externes restent hors de cette vue.

* `available` indique un retard `lagRecords = end - next` en enregistrements, marqueurs compris. Les positions
  et le retard sont des chaînes décimales pour conserver les 64 bits.
* `expired` indique que la prochaine lecture précède le début conservé (`oldest`). `discontinuity` indique
  qu'elle dépasse la fin exclue (`end`). Dans les deux cas, `lagRecords` vaut `null`.
* Une capture absente, une capacité différente ou une position inaccessible donnent HTTP 503. Le retard est alors
  inconnu. Le serveur limite les lectures simultanées à quatre par console (HTTP 429 au-delà).

## Niveaux de log temporaires

Dans la console, avec le jeton opérateur (`LEGIO_TOKEN_FILE`) :

```text
log
log debug partition --for 10m
log debug stream --member 442f0720
log reset
```

Le niveau (`trace`, `debug`, `info`, `warn`, `error` ou `off`) concerne un domaine
(`cluster`, `partition`, `stream`, `dataset`, `network`, `map`, `compute`, `raft`).
Chaque serveur revient à sa configuration initiale après 10 minutes par défaut
(de `1s` à `24h`, même après fermeture de la console), à la réinitialisation ou au redémarrage.
Un nouveau réglage du même domaine remplace la durée en cours.

Sans préfixe unique de membre, la commande vise tous les membres visibles.
La console interroge directement chaque API HTTP. Pour les autres serveurs,
déclarer dans `LEGIO_MAINTENANCE_SERVERS` les URL annoncées autorisées, séparées
par des virgules (HTTPS ou HTTP en boucle locale). Chaque ligne indique le membre
et sa génération, puis les niveaux et durées restantes, ou la cause de l’échec :
`unsupported` (sans API), `untrusted` (adresse non autorisée), `unavailable`
(sans réponse) ou le statut HTTP. Vérifier les lignes avant de renouveler une demande.
Les changements figurent dans `/cluster/audit` sur chaque serveur sollicité.

### Vues facultatives dans Observatory

La page accepte des [modules locaux de confiance](../docs/guides/observatory-views.fr.md) via `LEGIO_OBSERVATORY_VIEWS`. Aucun module supplémentaire n’est activé par défaut.
