[Guide de Legio](../README.fr.md) / Exploitation · [English](maintenance.md)

<!-- À garder synchronisé avec maintenance.md. -->

# Mettre un serveur en maintenance

Avec quatre serveurs et une console lite, on peut évacuer un serveur avant de
changer son disque, de mettre à jour Java ou de redémarrer sa JVM. Les trois autres
serveurs reprennent ses partitions. La console permet de suivre le transfert.
**Le drain seul laisse le serveur allumé.** L'arrêt exige une deuxième commande.

## Préparer le serveur

Utilisez la même version de Legio pour le serveur et la console. L’identité de la
cible doit être persistante. Un membre lite, une identité éphémère ou un simple
`--node-id` sans profil Trusted Nodes ne peut pas être évacué.

### Essai local sans configuration

Sur le même ordinateur et sous le même compte, ouvrez quatre terminaux.
Dans chacun des trois premiers, lancez la même commande.

```bash
legio-server
```

Dans le quatrième, ouvrez la console.

```bash
legio-console --ui
```

Attendez **SAFE** puis [sélectionnez un serveur](#depuis-la-console-web).
Pour essayer aussi le redémarrage, utilisez `legio-server --supervise` dès le départ.
Un serveur lancé sans cette option peut être arrêté.

Chaque serveur local réserve un secret aléatoire sous `~/.legio-maintenance/`.
La console le retrouve grâce au cluster, à l’identité, à la génération et à l’adresse
exacte du serveur. Le secret reste hors du navigateur et des annonces du cluster.
Il autorise uniquement la maintenance de cette JVM. Il est supprimé à la fermeture
normale et devient inutilisable après un crash. Tout processus du même compte
pouvant lire ce dossier peut piloter le serveur. Utilisez un compte privé.

Ce mode exige les réglages locaux par défaut, dont le transport du cluster sur
`127.0.0.1`, une console web en boucle locale et des fichiers privés. Une API
configurée avec un jeton, des clients nommés ou TLS conserve sa propre protection.
L’administration automatique est désactivée sur un réseau non sécurisé. Si la
console hérite de `LEGIO_MAINTENANCE_SERVERS`, la liste explicite est prioritaire.
Pour revenir à la découverte locale, retirez cette variable et relancez la console.

### Cluster Trusted Nodes

Sur l’autorité, désignez un [profil approuvé](trusted-nodes.fr.md) réservé à la
maintenance. Ici son identifiant est `exploitation`. Conservez le même répertoire
d’autorité et, le cas échéant, votre réglage `LEGIO_TRUST_OBSERVER`.

```bash
LEGIO_MAINTENANCE_ADMIN=exploitation legio-console --trust-admin
```

Sur le poste opérateur, ouvrez la console avec ce profil et les paramètres de
découverte habituels du cluster. Le nom du dossier peut différer de l’identifiant.

```bash
LEGIO_TRUST_DIR="$HOME/exploitation" legio-console --ui
```

Chaque [serveur géré](trusted-nodes.fr.md) conserve ses propres identifiants HTTP.
La console n’a besoin ni de ces jetons ni d’une liste d’URL. Utilisez le certificat
HTTPS du profil et le nom d’hôte approuvé pour chaque serveur. Les deux extrémités
consultent l’autorité à chaque commande. La console vérifie le certificat attendu
du serveur. Le serveur compare le certificat client TLS à celui du profil désigné.
Une autorité inaccessible, un certificat expiré, une quarantaine ou une révocation
bloquent la commande. Le droit d’observation seul ne confère aucun droit de retrait.

La maintenance des membres de données gérés garde son marqueur et son verrou
dans `trusted-<id>` sous `LEGIO_DATA_DIR` ou, par défaut, `~/.legio/<cluster>/`.
Gardez ce répertoire lors du redémarrage. Les chemins des données existantes restent
inchangés. Le profil de la console ne doit jamais être copié sur les serveurs.

### Accès explicite par jeton

Pour un accès direct par `legio`, une API protégée par un jeton ou un déploiement
avec certificat HTTPS personnalisé, configurez le serveur comme dans cet exemple.
Le fichier contient le jeton opérateur, au moins 16 caractères. Pour une machine
distante, utilisez [HTTPS](trusted-nodes.fr.md) avec un certificat approuvé.

```bash
legio-server --supervise --data-dir="$HOME/.legio/demo/serveur-2" \
  --port=5702 --http-port=8081 --http-token-file="$HOME/.legio/operateur" \
  --bind-address=127.0.0.1 --public-address=127.0.0.1 --seeds=127.0.0.1:5701
```

`--supervise` est facultatif. Il démarre une JVM parente qui surveille le processus
serveur. Le parent ne rejoint pas le cluster. Une sortie inattendue du serveur
provoque une relance après 1, 2, 4, 8 puis 16 secondes. Après cinq relances
rapprochées, le parent abandonne. Une minute de fonctionnement remet le compteur
à zéro. Une JVM figée doit être traitée depuis l'hôte. Un superviseur de processus
ne détecte pas un blocage sans sortie du processus.

Dans la distribution Gradle, le parent lance directement Java pour le serveur.
Utilisez `JAVA_TOOL_OPTIONS` pour les réglages JVM à transmettre aux deux processus.
Le serveur reprend aussi les options mémoire du parent (`-Xmx`, `-XX:MaxRAMPercentage`, choix du
ramasse-miettes). Les autres options du seul script de lancement, comme un agent dans `JAVA_OPTS`,
restent sur le parent.

Avec systemd, Docker ou Kubernetes, gardez un seul superviseur. Utilisez le drain,
puis votre procédure de remplacement habituelle. Le gestionnaire externe peut
redémarrer aussi un processus arrêté volontairement selon sa politique.

## Lancer le drain et surveiller les copies

Les commandes directes `legio` de cette section utilisent l’accès explicite par jeton.

Avant toute intervention, vous pouvez [simuler le retrait](maintenance-simulation.fr.md)
avec **Simuler le retrait** ou `legio maintenance preview <uuid> <génération>`.
Les écritures restent ouvertes pendant cette estimation.

```bash
export LEGIO_TOKEN_FILE="$HOME/.legio/operateur"
export LEGIO_SERVER=http://127.0.0.1:8081
legio maintenance status
```

Recopiez les deux premiers champs de la sortie. L'UUID désigne une identité et
la génération désigne le processus qui la détient actuellement. Vérifiez que
l'adresse et l'identité correspondent à la machine prévue.

```bash
id='<UUID du serveur>'
generation='<génération affichée>'
legio maintenance start "$id" "$generation"
legio maintenance status --json
```

| État | Ce que fait le serveur |
| --- | --- |
| `ACTIVE` | Le serveur participe normalement au placement. |
| `PREPARING` | Dès la demande opérateur validée pour ce processus, il ferme l'admission locale et interroge les pairs. Un refus rétablit le service. |
| `DRAINING` | Les autres membres apprennent le retrait par SWIM. Le serveur transfère ses copies et conserve les données sources jusqu'aux confirmations. |
| `BLOCKED` | Le dernier contrôle a échoué ou le serveur a redémarré en maintenance. Consultez `reason`. |
| `READY` | Les dernières vérifications ont réussi. L'opérateur peut demander l'arrêt ou le redémarrage. |

Pendant la maintenance, adressez les clients à un autre serveur. Les routes de
données et `/health/ready` renvoient HTTP 503. Le suivi, `/info` et
`/health/live` restent disponibles. Les messages en transit peuvent encore
arriver. Le nœud refuse les nouvelles écritures et les nouvelles copies,
termine les opérations déjà engagées et continue les échanges internes utiles
au transfert et à la fin des calculs.

La commande de suivi indique les copies locales restantes, les blocs et leur taille,
la date du contrôle en millisecondes Unix et le motif éventuel. Le drain continue
si le terminal se déconnecte. Depuis un autre serveur, consultez la dernière
observation reçue par SWIM avec `legio --server http://127.0.0.1:8080 maintenance status "$id"`.
Le préfixe `OBSERVED_` signale un résultat potentiellement décalé.

## Depuis la console web

Utilisez la page ouverte par `legio-console --ui`. La page fournie par le serveur
reste en lecture seule. Les modes local et Trusted Nodes ci-dessus ne nécessitent
aucune URL d’administration à saisir.

Dans **Membres**, sélectionnez le serveur et ouvrez l’onglet **Maintenance** de son volet. Cliquez sur
**Mettre en maintenance**, vérifiez l'adresse, l'UUID et la génération, puis confirmez.
Le volet indique les copies restantes et le dernier contrôle. **Réintégrer le nœud**
annule le retrait.

Quand le serveur affiche **Prêt à arrêter** (`READY`), deux boutons apparaissent.

- **Arrêter** termine la JVM du serveur et son éventuel superviseur Legio.
- **Redémarrer** relance la JVM en maintenance, avec une [autre mémoire Java](#changer-la-mémoire-java) si vous en
  indiquez une. Ce bouton est grisé si le serveur
  a démarré sans `--supervise`. Après la relance, sélectionnez à nouveau le serveur
  et cliquez sur **Réintégrer le nœud** pour lui rendre des partitions.

Vérifiez l’adresse, l’UUID et la génération dans la confirmation. Si la connexion
est interrompue ou que le contrôle date de dix secondes ou plus, les boutons
disparaissent. Si vous avez laissé la confirmation ouverte, une nouvelle demande
peut être nécessaire. Le serveur vérifie à nouveau les copies et les quorums
avant de quitter.

Le shell de la console accepte aussi `maintenance status <uuid>` et les commandes
`maintenance start|resume|stop|restart <uuid> <génération>`. La page web servie
par `legio-server` reste en lecture seule.

### Console configurée pour un jeton explicite

Dans l'environnement de la console, déclarez les URL d'administration approuvées,
séparées par des virgules. Elles doivent correspondre aux URL HTTP publiées par
les serveurs. Seules les origines HTTPS ou HTTP sur la boucle locale sont acceptées.
Le jeton est lu par la console locale et reste hors du navigateur.

```bash
export LEGIO_TOKEN_FILE="$HOME/.legio/operateur"
export LEGIO_MAINTENANCE_SERVERS=http://127.0.0.1:8080,http://127.0.0.1:8081
legio-console --ui --seeds=127.0.0.1:5701
```

## Arrêter, redémarrer ou annuler

Depuis le client `legio` connecté au serveur cible, choisissez **une** commande.

```bash
legio maintenance stop "$id" "$generation"      # arrêt volontaire, superviseur inclus
legio maintenance restart "$id" "$generation"   # nouvelle JVM avec --supervise
legio maintenance resume "$id" "$generation"    # annulation ou réintégration
```

`stop` et `restart` exigent `READY` et redemandent des confirmations en direct.
Une ancienne observation ne suffit jamais. Après un redémarrage, la nouvelle JVM
retrouve le marqueur de maintenance dans son répertoire avant de rejoindre le
cluster. Relisez `maintenance status`, utilisez la **nouvelle génération** avec
`resume`, puis vérifiez la redondance et le rééquilibrage dans Observatory.

### Changer la mémoire Java

La taille du tas se fixe au démarrage de la JVM. Un serveur lancé avec `--supervise` et prêt à s’arrêter
(`READY`) peut redémarrer avec une autre taille, en mégaoctets (`512m`) ou en gigaoctets (`8g`).

```bash
legio maintenance restart "$id" "$generation" --heap=8g
```

Dans la console web, remplissez **Mémoire Java** avant de cliquer sur **Redémarrer**. Laissez le champ vide
pour garder la taille actuelle. Réintégrez ensuite le serveur, comme après tout redémarrage.

- Le serveur refuse avant de s’arrêter une taille inférieure à `128m`, ou qui ne tient pas dans la mémoire de la
  machine ou du conteneur avec `LEGIO_OFFHEAP_MAX_BYTES`. Il ne vérifie pas que ses données tiendront dans le
  nouveau tas : gardez de la marge.
- Si le serveur s’arrête avant d’être prêt avec la nouvelle taille, le superviseur le relance avec la précédente.
  La console et les logs l’indiquent.
- Avec `--data-dir` ou un profil Trusted Nodes, la taille est gardée dans `server.heap`, à côté de l’identité du
  serveur. Elle s’applique aussi quand vous relancez le superviseur et passe avant un `-Xmx` donné au lancement.
  Supprimez ce fichier pour revenir aux options de lancement. Sans répertoire indiqué, la taille dure autant que le
  superviseur.
- Un `-Xmx` écrit dans le fichier `legio-server.cfg` de l’archive, ou dans `_JAVA_OPTIONS`, passerait avant la
  nouvelle taille. Le serveur refuse alors la demande : retirez-le d’abord.

Avec Docker ou Kubernetes, n’utilisez ni `--supervise` ni `--heap`. L’image donne au tas 70 % de la limite mémoire
du conteneur. Changez cette limite, puis redémarrez le conteneur en lui laissant le temps de transmettre ses données.

```bash
docker update --memory 8g --memory-swap 8g <conteneur>
docker restart -t 60 <conteneur>
```

Avec le [chart Helm](../../charts/legio/README.fr.md), changez `resources.requests.memory` et `resources.limits.memory`.

## Comprendre un refus

- Le cluster doit être `ACTIVE`. Un seul retrait est admis dans une même vue.
  Toutes les copies doivent être actives. Les serveurs restants doivent satisfaire
  le nombre de copies, les contraintes de topologie et les quorums des maps.
- Un membre votant Raft est refusé pour préserver son journal. Il n'y a pas de
  changement automatique de composition des groupes CP.
- Un calcul ou un coordinateur toujours actif peut retarder l'arrêt. Terminez ou
  annulez les travaux longs avant l'intervention.
- Une destination inaccessible ou pleine empêche la confirmation. Le contrôle
  initial estime les besoins en blocs et mémoire native. Il ne réserve pas de
  place et ne prédit pas la mémoire disponible pour les objets Java.
- Si l'ensemble des serveurs ou une génération change, stabilisez le cluster,
  réintégrez le membre puis faites une nouvelle demande. Une console lite peut
  se reconnecter entre deux contrôles.
- Les contrôles portent sur les membres connus du cluster. Ils ne protègent pas
  contre une perte simultanée de toutes les copies ou un arrêt forcé par l'hôte.
  `SIGTERM` et `LegioNode.shutdown()` conservent leur procédure de départ habituelle.
