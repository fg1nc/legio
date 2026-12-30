[Guide de Legio](../README.md) / Démarrage

# Partager une valeur entre deux processus

Utilisez un JDK 25 et deux terminaux ouverts à la racine du même dépôt. Les commandes de ce guide utilisent un shell POSIX sur macOS ou Linux. Le wrapper Gradle télécharge les outils du projet au premier lancement. Sous Windows, les lanceurs correspondants sont `gradlew.bat` et `legio-console.bat`.

## 1. Construire la console

```bash
# Si vous avez déjà cloné Legio, ouvrez le dossier du projet et passez à java -version.
git clone https://github.com/fg1nc/legio.git
cd legio
java -version
./gradlew :legio-console:installDist
```

Dans **chacun des deux terminaux**, partez d’un environnement sans configuration Legio préexistante et exécutez ce bloc. Choisissez deux ports libres. Les deux consoles utilisent `--data` pour héberger les données sans serveur. La première console doit écouter sur le port indiqué par `LEGIO_SEEDS`.

```bash
console="$PWD/legio-console/build/install/legio-console/bin/legio-console"
export LEGIO_CLUSTER_NAME=atelier-local
export LEGIO_BIND_ADDRESS=127.0.0.1
export LEGIO_SEEDS=127.0.0.1:15701
export LEGIO_DATA_DIR="$(mktemp -d)"
```

Chaque terminal obtient un dossier distinct pour son identité. Le point de contact explicite désactive la découverte multicast par défaut. Les deux processus restent sur votre machine.

## 2. Écrire dans le premier terminal

```bash
LEGIO_PORT=15701 "$console" --data
```

Dans la console Legio, saisissez ces commandes. Gardez le processus ouvert.

```text
use salutations
put bonjour monde
get bonjour
info
```

La lecture renvoie `monde`. Le statut `AT_RISK` est attendu avec un seul membre de données et une copie de secours demandée.

## 3. Lire depuis le second terminal

```bash
LEGIO_PORT=15702 "$console" --data
```

```text
members
info
get salutations bonjour
where salutations bonjour
```

Attendez deux membres `ALIVE` et une redondance `SAFE` avant de poursuivre. Répétez `info` pendant la synchronisation. La map sélectionnée par `use` appartient à la session, d’où son nom explicite dans le second terminal. La commande `where` indique le membre qui détient la copie primaire de la clé.

## 4. Faire partir le premier membre

Saisissez `quit` dans la première console. Dans la seconde, relancez `get salutations bonjour` et `info`. La réponse reste `monde`. La redondance revient à `AT_RISK` puisqu’il reste un seul membre de données. Le premier peut encore apparaître avec l’état `LEFT`.

Quittez la seconde console avec `quit`. Cette map était en mémoire. Pour retrouver les valeurs au prochain lancement, suivez le [guide de persistance](persistance.md).

## Relier plusieurs machines

Sur chaque machine, utilisez la même version de Legio, un nom de cluster commun et le même secret. Générez ce dernier une seule fois avec `openssl rand -base64 32`, puis distribuez-le par un canal sécurisé. Dans les exemples ci-dessous, le fichier local est accessible au seul compte qui exécute Legio. Partez de nouveaux terminaux et d’un répertoire de données propre à chaque membre.

### Sur le réseau local

```bash
export LEGIO_CLUSTER_NAME=atelier
export LEGIO_CLUSTER_SECRET="$(cat /etc/legio/cluster.secret)"
./legio-console/build/install/legio-console/bin/legio-console --data
```

Sans secret ni TLS, l’écoute est limitée à la boucle locale par défaut. Avec ces réglages, vérifiez que seules les machines de confiance peuvent joindre le port du cluster. Les annonces IPv4 utilisent le multicast UDP `239.255.76.73:54327` sur le réseau local. Les échanges entre membres utilisent TCP, à partir de `5701`. Une isolation Wi-Fi, un réseau de conteneurs ou un routeur peuvent empêcher la découverte. Dans ce cas, indiquez des adresses comme ci-dessous.

### Entre deux sites ou sur Internet

Reliez les machines par un VPN privé et limitez le port du cluster aux membres autorisés. Le secret authentifie les membres. Pour chiffrer les échanges au niveau de Legio, configurez aussi le [mTLS entre nœuds](../../REFERENCE.md#sécurité). N’exposez pas le port de calcul à tout Internet.

Les machines A, B et C ont respectivement les adresses VPN `10.8.0.11`, `10.8.0.12` et `10.8.0.13`. Adaptez la première ligne à chaque machine. Le port `5701` doit être libre, sinon Legio peut choisir le suivant.

```bash
adresse=10.8.0.13
export LEGIO_CLUSTER_NAME=atelier
export LEGIO_CLUSTER_SECRET="$(cat /etc/legio/cluster.secret)"
export LEGIO_BIND_ADDRESS="$adresse"
export LEGIO_PUBLIC_ADDRESS="$adresse"
export LEGIO_SEEDS=10.8.0.11:5701,10.8.0.12:5701
./legio-console/build/install/legio-console/bin/legio-console --data
```

Les adresses de départ désactivent le multicast par défaut. Un nom DNS résolu vers plusieurs adresses convient aussi. Au démarrage, C contacte A et B. Une seule réponse suffit pour obtenir une première liste de membres. Ensuite, SWIM sonde les membres et échange périodiquement les listes. A et B n’ont aucun rôle de pilote.

Chaque nœud doit pouvoir joindre directement l’adresse et le port annoncés par chaque autre membre. `LEGIO_BIND_ADDRESS` désigne une interface locale. `LEGIO_PUBLIC_ADDRESS` est l’adresse annoncée, sans port. Derrière un routeur, renseigner cette adresse ne crée aucune redirection de port.

Si personne ne répond, le membre peut démarrer seul puis réessayer. Avant les écritures, contrôlez `members` et `info` dans chaque console. Pour cet exemple, les trois membres doivent apparaître `ALIVE`. Vérifiez ensuite une écriture et sa lecture depuis une autre machine comme aux étapes 2 et 3.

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

[Résoudre un problème de démarrage](exploitation.md) · [Suite — choisir la cohérence](donnees.md)
