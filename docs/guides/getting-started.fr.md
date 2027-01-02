[Guide de Legio](../README.fr.md) / Démarrage · [English](getting-started.md)

<!-- À garder synchronisé avec getting-started.md. -->

# Lancer un premier cluster

Deux serveurs Legio démarrent sur votre machine avec Docker Compose. Vous écrivez une valeur sur l’un, vous la lisez sur l’autre, puis vous arrêtez un serveur pour vérifier que la valeur reste lisible. Comptez cinq minutes.

Il vous faut [Docker](https://docs.docker.com/get-started/get-docker/) avec Compose, `curl` et les ports 8080 et 8081 libres sur votre machine. Les mêmes étapes fonctionnent [sans Docker](#sans-docker), avec les archives de la version.

Ce guide crée un cluster de test. Pour conserver les données d’un cluster existant, suivez le [passage de la 0.10.0 à la 0.11.0](upgrade.fr.md).

Avec un JDK 25, vous pouvez aussi démarrer sans Docker. Essayez [une map partagée](getting-started-map.fr.md) ou [le calcul de π par Monte-Carlo](getting-started-compute.fr.md).

## 1. Démarrer deux serveurs

```sh
curl -fsSLO https://raw.githubusercontent.com/fg1nc/legio/main/docker/quickstart.yaml
docker compose -f quickstart.yaml up -d --wait
```

La seconde commande rend la main quand les deux serveurs sont prêts. Le fichier fixe la version des deux conteneurs. Pour la 0.11.0, l’image est `ghcr.io/fg1nc/legio:0.11.0`. Le serveur `server-1` répond sur le port 8080 et `server-2` sur le port 8081. Ces deux ports ne sont ouverts que sur votre machine.

Chaque serveur est un membre du cluster. Il héberge une partie des données et sert l’API HTTP et la console web. Aucun des deux ne dirige l’autre.

## 2. Écrire sur un serveur, lire sur l’autre

```sh
curl -X PUT --data monde http://localhost:8080/maps/salutations/bonjour
curl http://localhost:8081/maps/salutations/bonjour
```

La seconde commande affiche `monde`. La map `salutations` est créée à la première écriture.

Demandez l’état du cluster à l’un des serveurs pour voir où se trouve la valeur.

```sh
curl "http://localhost:8080/info?format=text"
```

```text
Cluster 'quickstart', version 0.11.0, 271 partitions, 1 backup, redundancy SAFE
  MEMBER                            ROLE  STATE  PRIMARIES  BACKUPS  ENTRIES  BYTES  BACKUP ENTRIES  BACKUP BYTES
  172.22.0.2:5701 (1fcdde9a)        data  ALIVE        124      147        0    0 B               1          16 B
  172.22.0.3:5701 (b4371f6c) local  data  ALIVE        147      124        1   16 B               0           0 B
  MAP          ENTRIES  BYTES
  salutations        1   16 B
```

Les adresses et les identifiants diffèrent chez vous, et l’affichage compte deux colonnes de plus. Voici comment lire ce résultat.

- **271 partitions.** La clé `bonjour` appartient à l’une d’elles. Chaque serveur est primaire pour une partie des partitions et garde une copie de secours des autres.
- **`ENTRIES` et `BACKUP ENTRIES`.** Un serveur détient la valeur, l’autre sa copie de secours. Le serveur qui reçoit une requête la transmet au primaire de la clé.
- **`redundancy SAFE`.** Chaque partition a sa copie de secours sur un autre membre.

## 3. Observer le cluster

Ouvrez <http://localhost:8080/>. Chaque serveur sert **Legio Observatory** sur son port HTTP, en lecture seule.

- **Accueil** indique « Tout va bien » et deux membres actifs.
- **Membres** liste les deux serveurs avec leurs partitions primaires et leurs copies.
- **Données → Maps → salutations** montre la clé `bonjour` et sa valeur `monde`.

## 4. Arrêter un serveur

```sh
docker compose -f quickstart.yaml stop server-1
curl http://localhost:8081/maps/salutations/bonjour
```

La valeur est toujours `monde`. Le serveur restant détenait une copie de chaque partition et devient primaire pour toutes. Relancez `curl "http://localhost:8081/info?format=text"`. La redondance passe à `AT_RISK`, car il ne reste qu’un exemplaire des données, et le serveur arrêté apparaît avec l’état `LEFT`.

Redémarrez le serveur et attendez que les copies de secours soient refaites.

```sh
docker compose -f quickstart.yaml start server-1
curl http://localhost:8081/health/safe/60
```

La seconde commande attend jusqu’à 60 secondes et affiche `SAFE`. La valeur se lit de nouveau sur le port 8080. Dans cet essai, les serveurs ne gardent rien sur disque. Le serveur redémarré rejoint donc le cluster avec un nouvel identifiant et l’ancien reste affiché `LEFT` quelque temps.

## Arrêter le cluster

```sh
docker compose -f quickstart.yaml down
```

Les données de cet essai étaient en mémoire et disparaissent avec les conteneurs. Pour les retrouver après un arrêt complet, suivez le [guide de persistance](persistence.fr.md).

## Et ensuite

- **Utiliser Legio depuis Java.** [Choisissez vos modules](modules.fr.md), puis [partagez des données](data.fr.md) et [distribuez un calcul](compute.fr.md).
- **Déployer.** [Définissez les nœuds de confiance](trusted-nodes.fr.md) et [installez Legio sur Kubernetes](kubernetes.fr.md). Le fichier `quickstart.yaml` sert à un essai sur une seule machine. Son secret de cluster est public et l’API n’a pas de jeton.
- **Comprendre un état inattendu.** Consultez le [guide de diagnostic](operations.fr.md).

## Sans Docker

Téléchargez les archives `legio-server` et `legio-console` de la [version 0.11.0](https://github.com/fg1nc/legio/releases/tag/v0.11.0) pour votre système, puis décompressez-les. Java est inclus.

| Système | Lanceur du serveur |
| --- | --- |
| Linux | `legio-server/bin/legio-server` |
| macOS | `legio-server.app/Contents/MacOS/legio-server` |
| Windows | `legio-server\legio-server.exe` |

Les lanceurs de `legio-console` suivent le même modèle. Placez-les dans le `PATH` ou utilisez leur chemin complet. Les paquets n’ont pas de signature d’éditeur. macOS et Windows peuvent donc demander une confirmation au premier lancement. Windows est pris en charge [pour le développement, pas pour la production](../reference/windows.fr.md).

Lancez chaque serveur dans son propre terminal. Attendez que le premier indique `ready` avant de lancer le second.

```sh
legio-server --port=5701 --http-port=8080 --seeds=127.0.0.1:5701,127.0.0.1:5702
legio-server --port=5702 --http-port=8081 --seeds=127.0.0.1:5701,127.0.0.1:5702
```

Les étapes 2 et 3 fonctionnent telles quelles. À l’étape 4, arrêtez le premier serveur avec Ctrl-C et relancez sa commande pour le redémarrer. Chaque serveur cite les deux adresses : celui que vous relancez rejoint ainsi le cluster au lieu de démarrer seul. Il reprend son identifiant, conservé sous `~/.legio`, et ne laisse donc pas d’ancienne ligne `LEFT`.

La console rejoint le même cluster depuis un troisième terminal. Elle lit et écrit sans héberger de données.

```sh
legio-console --seeds=127.0.0.1:5701,127.0.0.1:5702
```

```text
legio> get salutations bonjour
monde
legio> members
127.0.0.1:5701 (5a2cbb9e) data ALIVE {http.url=http://127.0.0.1:8080/, legio.type=Server}
127.0.0.1:5702 (959d920b) data ALIVE {http.url=http://127.0.0.1:8081/, legio.type=Server}
127.0.0.1:5703 (a5b907ac) lite (this node) ALIVE {legio.type=Console}
legio> quit
```

La console est le troisième membre, de rôle `lite`. La commande `where salutations bonjour` nomme le membre qui détient la copie primaire de la clé, et `help` liste les autres commandes.

## Relier plusieurs machines

Sur chaque machine, utilisez la même version de Legio, un nom de cluster commun et le même secret. Générez ce dernier une seule fois avec `openssl rand -base64 32`, puis distribuez-le par un canal sécurisé. Dans les exemples ci-dessous, le fichier local est accessible au seul compte qui exécute Legio. Partez de nouveaux terminaux et d’un répertoire de données propre à chaque membre. Les commandes utilisent le lanceur `legio-console` des archives, installé sur chaque machine comme dans la section [Sans Docker](#sans-docker). L’option `--data` fait de la console un membre qui héberge des données, sans serveur.

### Sur le réseau local

```bash
export LEGIO_CLUSTER_NAME=atelier
export LEGIO_CLUSTER_SECRET="$(cat /etc/legio/cluster.secret)"
legio-console --data
```

Sans secret ni TLS, l’écoute est limitée à la boucle locale par défaut. Avec ces réglages, vérifiez que seules les machines de confiance peuvent joindre le port du cluster. Les annonces IPv4 utilisent le multicast UDP `239.255.76.73:54327` sur le réseau local. Les échanges entre membres utilisent TCP, à partir de `5701`. Une isolation Wi-Fi, un réseau de conteneurs ou un routeur peuvent empêcher la découverte. Dans ce cas, indiquez des adresses comme ci-dessous.

### Entre deux sites ou sur Internet

Reliez les machines par un VPN privé et limitez le port du cluster aux membres autorisés. Le secret authentifie les membres. Pour chiffrer les échanges au niveau de Legio, configurez aussi le [mTLS entre nœuds](../reference/security.fr.md#sécurité). N’exposez pas le port du cluster à tout Internet.

Les machines A, B et C ont respectivement les adresses VPN `10.8.0.11`, `10.8.0.12` et `10.8.0.13`. Adaptez la première ligne à chaque machine. Le port `5701` doit être libre, sinon Legio peut choisir le suivant.

```bash
adresse=10.8.0.13
export LEGIO_CLUSTER_NAME=atelier
export LEGIO_CLUSTER_SECRET="$(cat /etc/legio/cluster.secret)"
export LEGIO_BIND_ADDRESS="$adresse"
export LEGIO_PUBLIC_ADDRESS="$adresse"
export LEGIO_SEEDS=10.8.0.11:5701,10.8.0.12:5701
legio-console --data
```

Les adresses de départ désactivent le multicast par défaut. Un nom DNS résolu vers plusieurs adresses convient aussi. Au démarrage, C contacte A et B. Une seule réponse suffit pour obtenir une première liste de membres. Ensuite, SWIM sonde les membres et échange périodiquement les listes. A et B n’ont aucun rôle de pilote.

Chaque nœud doit pouvoir joindre directement l’adresse et le port annoncés par chaque autre membre. `LEGIO_BIND_ADDRESS` désigne une interface locale. `LEGIO_PUBLIC_ADDRESS` est l’adresse annoncée, sans port. Derrière un routeur, renseigner cette adresse ne crée aucune redirection de port.

Si personne ne répond, le membre peut démarrer seul puis réessayer. Avant les écritures, contrôlez `members` et `info` dans chaque console. Pour cet exemple, les trois membres doivent apparaître `ALIVE`. Vérifiez ensuite une écriture et sa lecture depuis une autre machine avec `put salutations bonjour monde` puis `get salutations bonjour`.

### Deux réseaux derrière des routeurs NAT et un serveur public

Supposons dix membres sur le site A, dix sur le site B et un serveur joignable depuis les deux sites. Le serveur peut fournir la liste des membres. Le transport TCP de Legio ouvre ensuite une connexion vers le destinataire à la demande. Le serveur de découverte ne relaie ni les données ni les calculs et Legio ne crée aucun tunnel entre les sites.

Sans route entre A et B, les membres peuvent se voir et indiquer `ready=true` pendant que des copies de partitions attendent encore. Les seules connexions sortantes des deux sites vers le serveur ne suffisent pas.

Pour relier les 21 membres, choisissez l’une de ces configurations.

- Installez un VPN maillé sur chaque machine. Annoncez son IP VPN unique et autorisez TCP sur le port de cluster entre les 21 adresses. Cette option convient aussi si les deux réseaux locaux utilisent la même plage privée.
- Reliez les sites par deux passerelles VPN. Prévoyez des sous-réseaux distincts et des routes aller et retour entre A, B et le serveur. Si celui-ci assure aussi le routage VPN, sa panne coupe ce chemin et le trafic intersite partage sa bande passante.

Par exemple, dans le premier cas, utilisez `10.8.0.1` pour le serveur, `10.8.0.11` à `10.8.0.20` pour A et `10.8.0.21` à `10.8.0.30` pour B. Dans le bloc précédent, remplacez `adresse` par l’IP VPN propre au membre et configurez partout les mêmes contacts.

```bash
export LEGIO_SEEDS=10.8.0.1:5701,10.8.0.11:5701,10.8.0.21:5701
```

Avant la mise en service, vérifiez que chaque membre peut contacter les 20 autres sur leur adresse annoncée, y compris dans le sens B vers A et depuis le serveur. Attendez la fin des migrations et contrôlez la redondance. Testez des lectures et écritures croisées, puis mesurez la latence avec la réplication et les calculs prévus. La découverte d’un membre ne garantit ni la disponibilité de ses partitions ni la survie à la perte d’un site entier.

[Résoudre un problème de démarrage](operations.fr.md) · [Suite — choisir la cohérence](data.fr.md)
