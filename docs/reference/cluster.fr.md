[Guide de Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](cluster.md)

<!-- À garder synchronisé avec cluster.md. -->

# Cluster

Ce que fait le cluster quand un membre manque ou revient : réparation, coupure réseau, conflits, états, topologie, membres légers et mode CP.

## Réparation en arrière-plan

Le primaire compare périodiquement sa copie de chaque partition aux sauvegardes actives.
Chaque partition est coupée en 64 plages, chacune avec son empreinte. Si les empreintes sont identiques,
les nœuds ne transfèrent aucune entrée. Sinon, ils échangent les données des seules plages dont les empreintes diffèrent,
y compris les suppressions encore conservées. Les nœuds travaillent sur les octets
stockés, même pour les maps chiffrées.

`LegioConfig.builder().antiEntropyInterval(Duration.ofSeconds(30))` règle la pause
après chaque tour. Utilisez `Duration.ZERO` pour arrêter les comparaisons périodiques.
Un tour tourne sur son propre fil, jamais deux à la fois. Chaque écriture met à jour l'empreinte de sa
plage : un tour ne lit donc aucune entrée d'une partition dont les copies concordent, quel que soit le
nombre d'écritures reçues. L'empreinte couvre la version de chaque entrée (date, auteur, expiration), pas
sa valeur. Une fois tous les dix tours, chaque partition est lue en entier des deux côtés, valeurs
comprises, ce qui rattrape aussi une entrée changée dans le stockage sans passer par Legio (disque abîmé,
fichier modifié à la main) : comptez dix intervalles pour cette réparation. Cette lecture avance par
tranches d'au plus 1 000 entrées, entre lesquelles les lectures et écritures de la partition continuent.
`legio_anti_entropy_round_seconds` ([métriques](observability.fr.md)) donne la durée d'un tour. Prévoyez un délai
de conservation des suppressions supérieur aux coupures et au temps de réparation.
Une valeur dont aucune copie ne subsiste ne peut pas être reconstituée.

Lancez `./gradlew demo -Pdemo=merkle` pour observer le retour d’une entrée perdue
sur une sauvegarde sans lecture de la map.

## Protection split brain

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
  l'itération et les [requêtes](maps.fr.md#requêtes), ainsi que les succès du [near cache](maps.fr.md#near-cache) ;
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
  réduit la fenêtre, au prix de fausses morts sur un réseau lent. Pour une garantie stricte, utilisez le
  [mode CP (Raft)](#mode-cp-raft).
- **Avec le reste** : `PASSIVE` refuse les écritures avant tout compte ; `FROZEN` ne change pas le
  compte (il suit la liste des membres, pas la table gelée) ; un membre absent dont la
  réservation (`LEGIO_BASELINE_DELAY_MS`) garde les partitions ne compte pas ; les niveaux
  `QUORUM` et `ALL` comptent les copies d'une partition, ce réglage les membres du cluster : les
  deux s'ajoutent.
- **Maps non protégées** : au retour d'une coupure, les copies se fusionnent (transfert des copies,
  puis comparaison Merkle de fond) et, pour chaque clé écrite des deux côtés, la version au plus grand
  horodatage HLC gagne : l'écriture de l'autre côté est perdue sans erreur, sauf si la map a son
  propre [résolveur de conflits](#conflits-entre-copies).
- **Stockage externe** ([MapStore](maps.fr.md#map-devant-une-base-de-données)) : un membre sans quorum pour les
  écritures ne vide pas la file d'écriture différée de la map, même à l'arrêt : l'autre côté a pu
  stocker des valeurs plus récentes des mêmes clés. La file reste copiée et se vide au retour, une
  fois fusionnée. Il ne charge pas non plus une clé pour une opération qu'il refuse.
- **Observer** : `LegioMap.hasQuorum()`, `ClusterInfo.quorums()` (tableau `QUORUM` de `info`,
  champ `quorums` de `GET /info`), carte « Quorum » de la console web, jauges
  `legio_quorum_protected` et `legio_quorum_missing`, et un avertissement dans les logs
  (`Quorum lost for map orders: this member sees 2 data members, it needs 3`).
- Donnez le même réglage à tous les membres : chacun applique le sien.

`./gradlew demo -Pdemo=split-brain` coupe cinq nœuds 2 | 3 : le côté à deux refuse les écritures de
`orders` et lit encore, le côté à trois écrit, et au retour tous lisent ses valeurs.

## Conflits entre copies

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
  [écouteurs](maps.fr.md#écouteurs-dentrées) ne la voient pas) ; elle envoie aux abonnés le `RESET` de la
  partition, si bien que les [near caches](maps.fr.md#near-cache) l'oublient. Les [index](maps.fr.md#requêtes) voient
  la valeur fusionnée. Pour une map à écriture différée ([MapStore](maps.fr.md#map-devant-une-base-de-données)),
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

## État du cluster

Lire avec `legio.clusterState()` ou `state` dans legio-console. Utiliser `legio.setClusterState(ClusterState.FROZEN)` ou `state FROZEN` pour suspendre les migrations, `PASSIVE` pour interdire aussi les écritures et `ACTIVE` pour reprendre. Attendre la diffusion sur chaque membre avant intervention. Le réglage est en mémoire.

Par HTTP, `GET` et `PUT /cluster/state` de [`legio-server`](../../legio-server/README.fr.md#sans-jeton) demandent
le jeton opérateur. Sans authentification configurée, `GET` est ouvert et `PUT` ne répond qu’à la boucle locale.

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
  copie (`blocksAtRisk`, [détails](files.fr.md#copies-dun-fichier)) ; `NO_DATA_MEMBER` sans membre de données.
- **Copies et époques** : chaque `PartitionInfo` donne l'époque de la partition (elle augmente à
  chaque changement de ses copies) et l'état de chaque copie connue (`copies`) : `SYNCING`
  (récupère ses données), `ACTIVE`, `LEAVING` (ancien détenteur qui transmet encore). Chaque
  `MemberInfo` donne la génération du membre (heure de démarrage de son processus, plus grande à
  chaque redémarrage) et son incarnation.
- Les entrées et octets (clés et valeurs sérialisées, suppressions exclues) sont comptés sur les
  copies primaires (`ENTRIES`, `BYTES`, et les maps) et sur les copies de secours à part.
- `BLOCKS` et `BLOCK BYTES` : blocs des fichiers que garde le membre, copies primaires et de secours,
  déjà comptés dans les colonnes précédentes (voir [Statistiques des blocs](files.fr.md#statistiques-des-blocs)).
- Le résultat est fait de records immuables (`ClusterInfo`, `MemberInfo`, `PartitionInfo`,
  `MapInfo`, `MigrationInfo`) ; le détail par partition (primaire et copies) est dans
  `ClusterInfo.partitions()`, pas dans le tableau. Libellés en anglais, comme les logs.
- `legio-server` : `curl localhost:8080/info` en JSON, `curl 'localhost:8080/info?format=text'` en tableau.
- Dans les deux consoles, `info` interroge tous les membres. Les alias `info --cluster` et
  `info -c` restent disponibles. La console embarquée interactive affiche un résumé local au démarrage.

## Topologie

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
  `topology.kubernetes.io/zone` est sur le pod (voir [le chart](../../charts/legio/README.fr.md#topologie)).
- Limite : des zones de tailles très différentes chargent plus les membres des petites zones. Avec
  deux zones, dont une d'un seul membre, ce membre reçoit une copie de presque chaque partition :
  gardez des zones de tailles voisines.

Démo : `./gradlew :legio-examples:run -Pdemo=topology`.

## Membre « lite »

Un membre « lite » fait partie du cluster (liste des membres, table des partitions) et envoie chaque
opération directement au nœud qui possède la clé, mais ne stocke aucune partition : son démarrage
et son arrêt ne déplacent aucune donnée. C'est le bon choix pour une application qui redémarre
souvent (déploiements, autoscaling) : elle embarque Legio en membre « lite »
(`LegioConfig.builder().liteMember(true)`), et les données vivent sur des membres de données stables,
par exemple des conteneurs `legio-server`. `legio.localMember().lite()` indique le rôle du nœud.

Il faut au moins un membre de données : dans un cluster qui n'a que des membres « lite », chaque
opération échoue au bout de `operationTimeout` avec « No data member in the cluster ».

## Mode CP (Raft)

Pour les structures CP, installez [`legio-cp`](../../legio-cp/README.fr.md) sur tous les votants et tous
les membres appelants. Avec la sélection automatique, cela comprend tous les membres de données
susceptibles de remplacer un votant. Le serveur et la console incluent ce module.
Chaque membre configuré avec `cpMemberCount` positif ou `cpVoters` doit disposer de
[`legio-raft`](../../legio-raft/README.fr.md). Les modules `legio-cp` et `legio-coordination`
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
Il active le registre utilisé par [les jobs Dataset avec reprise](../../legio-dataset/README.fr.md#reprendre-un-job-après-la-perte-de-c).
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
- **Disque.** Avec des [maps persistantes](maps.fr.md#maps-persistantes), le terme, le vote et le journal de
  chaque groupe vont sous `<persistenceDir>/raft`, synchronisés avant chaque réponse : un membre CP
  redémarré reprend sa place. Sans disque, un membre redémarré revient vide, comme un nouveau membre,
  et le membre perdu est remplacé. Une écriture interrompue en fin de journal (coupure de courant
  avant l'accusé) est ignorée au redémarrage ; tout autre dégât (CRC faux au milieu du journal, fichier
  de vote ou de snapshot illisible) et toute erreur d'écriture ou de synchronisation arrêtent le
  groupe sur ce membre, pour de bon : il ne vote plus, n'accuse plus, ne mène plus, son rôle dans
  `legio.cp().groups()` devient `FAILED` et le journal dit pourquoi (niveau ERROR). Les autres membres
  CP continuent sans lui ; réparer le disque, puis redémarrer le membre.
- **Snapshots.** Un groupe prend un snapshot et coupe son journal dès qu’il a appliqué
  `LEGIO_CP_SNAPSHOT_ENTRIES` entrées ou que leur taille encodée atteint le seuil en octets.
  Ce seuil vaut 16 Mio ou la taille de l’état du dernier snapshot si elle est supérieure. Un membre trop en retard
  pour lire les entrées conservées reçoit le snapshot par morceaux de 64 Kio.

Démo : `./gradlew demo -Pdemo=cp-raft`.

### Verrous, compteurs et sémaphores CP

Avec des membres CP (`cpMemberCount`), `legio.cp()` donne trois structures tenues par Raft,
utilisables depuis tout membre (membre CP ou non) ; sans membres CP, ces méthodes lèvent
`IllegalStateException`. Deux autres, la [référence atomique](#références-atomiques) et le
[compte à rebours](#comptes-à-rebours), ont leur propre section :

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
long n = numeros.incrementAndGet();      // les autres opérations : « Compteurs atomiques » plus bas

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
  Si toutes les réponses à `unlock()` ou `release()` se perdent, le membre lève `UnknownOutcomeException`.
  Un nouvel appel envoie une autre commande et peut libérer une seconde prise ou rendre trop de permis.
  Vérifiez `getLockCount()` pour un verrou réentrant. Le nombre de permis libres ne suffit pas à identifier les détenteurs.
- **Coût.** Chaque écriture est une commande Raft (un aller-retour vers la majorité) ; `get()`,
  `isLocked()` et `availablePermits()` sont des lectures linéarisables sans entrée de journal. Un
  thread qui attend un verrou ou des permis prend place dans une file, dans le groupe : une seule
  commande, quelle que soit l'attente, et il est servi dans l'ordre d'arrivée dès que le verrou ou
  les permis se libèrent (pas de sondage).

### Possession et interruption d'un verrou

Un thread peut demander ce qu'il tient, et cesser d'attendre quand sa tâche est annulée :

```java
FencedLock lock = legio.cp().lock("commandes");
try {
    long jeton = lock.lockInterruptibly();
    try {
        stockage.ecrire(enregistrement, jeton);   // lock.getFence() == jeton, lock.getLockCount() == 1
    } finally {
        lock.unlock();
    }
} catch (InterruptedException e) {
    // rien n'est tenu : n'appelez pas unlock()
}
```

| Appel | Le thread tient le verrou | Le thread ne le tient pas, ou sa session a expiré |
|---|---|---|
| `isLockedByCurrentThread()` | `true` | `false` |
| `getLockCount()` | le nombre de `unlock()` qu'il doit encore | `0`, même si un autre thread tient le verrou |
| `getFence()` | le jeton rendu par ses prises | `IllegalMonitorStateException` |
| `unlock()` | libère une prise | `IllegalMonitorStateException` |
| `isLocked()` | `true` | `true` si un autre propriétaire tient le verrou |

- **Confirmé par le cluster.** Un thread dont ce membre sait qu'il ne tient rien a sa réponse sans réseau. Sinon, les
  trois méthodes d'inspection confirment la possession par une lecture linéarisable. Un membre resté coupé trop longtemps
  apprend donc que son verrou est perdu. Sans majorité, la possession ne peut être ni confirmée ni
  démentie : elles lèvent une `LegioException`.
- **Pas une protection.** Le verrou peut être perdu juste après la réponse. Seul le jeton, vérifié par la ressource, arrête une écriture tardive.
- **Interruption.** `lockInterruptibly()` finit de deux façons. Soit elle rend le jeton, et le thread
  tient le verrou. Soit elle lève `InterruptedException`, et cet appel ne tient rien. Quand l'octroi et l'interruption arrivent
  ensemble, le premier reçu par le thread qui attend l'emporte. Si c'est l'octroi, le verrou est tenu et le thread reste marqué comme interrompu.
- **Restitution.** Après l'exception, le membre retire l'attente de la file, ou rend le verrou si le
  cluster venait de l'accorder. Il le fait en arrière-plan, de nouveau après un échec, jusqu'à la confirmation du groupe ou l'expiration de la session.
  Si le même thread reprend le verrou avant, il peut recevoir un jeton qu'il avait déjà, car personne n'a eu le verrou entre-temps.
- **Prise imbriquée.** Un `lockInterruptibly()` imbriqué et interrompu laisse les prises précédentes telles quelles.
- **Autres méthodes.** Une interruption pendant `lock()` ou `tryLock(Duration)` rend aussi l'attente, mais lève une `LegioException`,
  et le thread reste marqué comme interrompu. `unlock()` libère le verrou même dans un thread interrompu : il est sûr dans un `finally`.
- **Depuis Nuntius.** Ces méthodes appartiennent à un thread d'un membre : un client ne les a donc pas. Un client verrouille avec
  `openSession` : le propriétaire est la session, quel que soit le thread. `tryLock` rend le jeton, à garder pour chaque écriture, et son attente est
  plus courte que le bail. Un appel interrompu lève `InterruptedException`, mais le serveur continue et peut
  prendre le verrou pour la session : fermez la session pour le rendre. Les opérations sont dans [Collections et services](services.fr.md).
- **Mise à jour.** Le journal et les instantanés CP de la version 0.9.0 s'ouvrent sans conversion. Les méthodes d'inspection demandent la version 0.10.0
  ou plus sur chaque membre CP.

`./gradlew demo -Pdemo=cp-lock` : deux membres se disputent un verrou qui garde une ressource ; le
détenteur est tué (`kill -9`), l'autre obtient le verrou après le TTL avec un jeton plus grand, et la
ressource refuse l'écriture retardée qui porte l'ancien jeton. Le nouveau détenteur inspecte ensuite son verrou pendant
qu'une tâche annulée quitte la file.

### Permis des sémaphores

`init` donne une fois ses permis à un sémaphore. Trois opérations les changent ensuite pendant qu'il sert :

```java
CpSemaphore connexions = legio.cp().semaphore("connexions");
connexions.init(10);
connexions.reducePermits(6);             // 4 at once, as soon as enough come back
connexions.increasePermits(6);           // the members that wait go on at once
int pris = connexions.drainPermits();    // takes what is free: nothing new starts
connexions.release(pris);
```

`acquire()`, `tryAcquire()`, `tryAcquire(Duration)` et `release()` prennent ou rendent un seul permis.

| Opération | Effet | Refusée, sans rien changer |
|---|---|---|
| `increasePermits(n)` | Ajoute `n` permis, qui n'appartiennent à personne. La file des membres en attente est servie tout de suite, dans l'ordre d'arrivée | Avant `init`, ou si le total dépassait `Integer.MAX_VALUE` |
| `reducePermits(n)` | Retire `n` permis, sans attendre et sans en reprendre à ceux qui les tiennent | Avant `init`, ou si le sémaphore a moins de `n` permis |
| `drainPermits()` | Prend tous les permis libres pour le membre appelant et rend leur nombre, 0 ou plus | Jamais : rend 0 si rien n'est libre, avant `init`, ou tant qu'un `acquire` antérieur attend |

- **Total.** Le total compte les permis libres et ceux que tiennent les membres. Il reste entre 0 et
  `Integer.MAX_VALUE`. Seuls `init`, `increasePermits` et `reducePermits` le changent. Un changement de 0 ne fait
  rien, un argument négatif lève `IllegalArgumentException`, et un changement refusé lève `IllegalStateException`.
- **Réduction sous les permis en usage.** Les détenteurs gardent les leurs. `availablePermits()` passe sous 0, et les
  permis rendus comblent ce manque avant que quiconque en prenne de nouveau.
- **Membres en attente.** Un `acquire` garde sa place dans la file, même s'il demande plus de permis que le
  sémaphore n'en a désormais. Il finit quand des permis sont ajoutés, ou à son délai. Ceux de derrière attendent aussi.
- **Session.** Les permis vidés sont tenus comme les autres : ils reviennent quand la session du membre
  expire, dans le total de ce moment. Les permis ajoutés restent quand le membre qui les a ajoutés part.
- **Échecs.** Une commande renvoyée après un changement de leader est appliquée une fois. Quand la réponse de
  `increasePermits` ou `reducePermits` est définitivement perdue, `UnknownOutcomeException` dit que le changement est
  appliqué une fois ou pas du tout : lisez `availablePermits()` avant de recommencer. Un `drainPermits` en échec ne
  garde rien : le membre rend en arrière-plan ce qu'il a pu prendre.
- **Par HTTP.** Une session de [Nuntius](services.fr.md) offre les trois mêmes opérations, avec la capacité
  `cp-semaphore-permits/1`.
- **Données de la version 0.9.0.** Le journal et les instantanés CP de la version 0.9.0 s'ouvrent sans conversion. Les
  trois opérations demandent la version 0.10.0 ou plus sur chaque membre CP : un membre en 0.9.0 ne sait pas les appliquer.

`./gradlew demo -Pdemo=cp-semaphore` : des travaux sur trois membres se partagent une limite relevée, abaissée sous
le nombre en usage, puis suspendue.

### Compteurs atomiques

Un `CpAtomicLong` part de 0 et offre les opérations de `java.util.concurrent.atomic.AtomicLong`,
des changements calculés par une fonction, et une variante de chacune qui ne bloque pas.

```java
CpAtomicLong stock = legio.cp().atomicLong("stock");
stock.set(100);
long avant = stock.getAndDecrement();          // 100, la valeur est maintenant 99
long remplace = stock.getAndSet(80);           // 99, la valeur est maintenant 80

// jamais sous zéro, quoi que fassent les autres membres entre-temps
long reste = stock.alterAndGet(n -> Math.max(0, n - 30));     // 50
String etat = stock.apply(n -> n == 0 ? "vide" : "en vente"); // lit, ne change rien

// sans bloquer le thread ; chaînés, donc dans cet ordre
CompletableFuture<Void> vente = stock.decrementAndGetAsync()
        .thenCompose(n -> n < 10 ? stock.setAsync(100) : CompletableFuture.completedFuture(null));

try {
    stock.decrementAndGet();
} catch (UnknownOutcomeException incertain) {
    long relu = stock.get();                   // appliqué une fois, ou pas du tout : relire avant de décider
}
```

| Opérations | Ce qu'un appel envoie |
|---|---|
| `get`, `apply` | Une lecture linéarisable, sans entrée de journal |
| `set`, `getAndSet`, `addAndGet`, `getAndAdd`, `incrementAndGet`, `decrementAndGet`, `getAndIncrement`, `getAndDecrement`, `compareAndSet` | Une commande Raft |
| `alter`, `alterAndGet`, `getAndAlter` | Une lecture et une commande, de nouveau après chaque conflit ; aucune commande si la fonction rend la valeur reçue |

- **Échecs.** Un changement qui a rendu la main est appliqué une fois, même si le leader tombe juste
  après. Un changement envoyé sans réponse d'une majorité pendant `operationTimeout`, ou dont le
  thread est interrompu, lève `UnknownOutcomeException` : il est appliqué une fois ou pas du tout,
  peut-être peu après l'exception. Toute autre `LegioException` signifie que la valeur n'a pas été changée.
- **Fonctions.** Elles tournent dans la JVM de l'appelant et ne sont jamais envoyées : les autres membres
  n'ont besoin ni de leur classe ni de leur déterminisme, et le journal ne contient que des nombres. La
  valeur lue est remplacée si elle n'a pas changé, sinon la fonction **tourne de nouveau** sur la valeur
  à jour après une courte pause aléatoire. Elle doit donc être courte et sans effet de bord. Après un
  `operationTimeout` de conflits, `CpConflictException` indique que rien n'a été appliqué. Une fois un
  remplacement envoyé sans réponse, la fonction ne tourne plus : l'appel lève `UnknownOutcomeException`.
  Pour une addition, préférez `addAndGet`, qui n'a jamais de conflit.
- **Appels asynchrones.** `getAsync`, `setAsync`, `alterAndGetAsync` et les autres rendent tout de suite
  un `CompletableFuture`. Aucun thread du membre appelant n'attend la réponse, sauf un thread virtuel
  par appel qui prend une fonction. Au plus 1 024 appels sont en cours sur un membre
  (`CpAtomicLong.MAX_ASYNC`), tous compteurs confondus : un de plus échoue tout de suite, sans rien
  envoyer. Deux appels en cours peuvent s'appliquer dans n'importe quel ordre : chaînez-les si l'ordre
  compte. Annuler le futur ne retire pas la commande.
- **Depuis Nuntius.** [`client.openSession(...)`](../../legio-nuntius/README.fr.md#calcul-distant-et-sessions-cp)
  donne accès à `get`, `set`, `addAndGet`, `getAndAdd` et `compareAndSet` par HTTP. Un incrément
  s'écrit `addAndGet(nom, 1)`. `getAndSet`, les fonctions et les variantes
  asynchrones demandent un membre du cluster.

### Références atomiques

`legio.atomicReference(nom, codec)` donne une `LegioReference<T>` : une seule valeur, remplacée en entier, que
tous les appelants voient pareil. Le même code tourne sur un membre, un membre lite et un
[client Nuntius](../../legio-nuntius/README.fr.md#référence-atomique). Sans codec, la valeur est du texte. Sur un
membre, `legio.cp().atomicReference(nom, codec)` donne la même référence.

```java
record Grid(int version, String author) {}
Codec<Grid> grids = Codec.of(
        grid -> grid.version() + ":" + grid.author(),
        text -> new Grid(Integer.parseInt(text.split(":", 2)[0]), text.split(":", 2)[1]));

LegioReference<Grid> active = legio.atomicReference("price-grid", grids);
Grid seen = active.get();                          // null avant la première écriture
Grid next = new Grid(seen == null ? 1 : seen.version() + 1, "node-7");
try {
    if (!active.compareAndSet(seen, next)) {
        // un autre appelant a remplacé la grille avant : la lire, puis décider de nouveau
    }
} catch (UnknownOutcomeException lost) {
    boolean mine = next.equals(active.get());      // true : appliqué. false : pas encore appliqué, ou remplacé depuis
}
```

| Opération | Réponse | Ce qu'un appel envoie |
|---|---|---|
| `get()` | la dernière valeur écrite, ou `null` | Une lecture linéarisable, sans entrée de journal |
| `set(value)` | rien | Une commande Raft |
| `getAndSet(value)` | la valeur remplacée, ou `null` | Une commande Raft |
| `compareAndSet(expected, update)` | `true` si la valeur a été remplacée | Une commande Raft |

- **Valeur initiale et `null`.** Une référence vaut `null` jusqu'à sa première écriture. `null` est permis
  partout : `compareAndSet(null, x)` n'écrit que s'il n'y a pas de valeur, et `set(null)` efface la
  valeur. Le texte vide est une valeur, différente de `null`. Le codec ne reçoit jamais `null`.
- **Comparaison.** `compareAndSet` compare les **octets encodés** (le texte UTF-8 rendu par le codec), jamais
  `equals` ni l'identité des objets : deux JVM sont donc toujours d'accord. De plusieurs remplacements concurrents
  de la même valeur par des valeurs distinctes, un seul réussit. Seule compte la valeur courante : une valeur passée
  de A à B, puis revenue à A, correspond à A. Mettez une version dans la valeur si cela compte.
- **Codec.** Il doit être déterministe, et le même pour tous les utilisateurs d'une référence. S'il peut écrire une
  valeur de plusieurs façons (les champs d'une `HashMap`, une date d'écriture), `compareAndSet` peut répondre
  `false` pour une valeur égale. S'il perd un détail, deux valeurs différentes correspondent. S'il ne sait pas lire
  l'ancienne valeur, `getAndSet` lève son exception alors que le remplacement a eu lieu.
- **Taille.** Au plus 64 Kio de texte encodé (`LegioReference.MAX_BYTES`), la taille d'un morceau de snapshot Raft :
  chaque changement passe par le journal de chaque membre CP, qui garde aussi toutes les valeurs en mémoire. Une valeur
  plus longue lève `IllegalArgumentException` avant tout envoi. Mettez les grandes données dans une map ou
  un fichier, et leur clé dans la référence. Les noms suivent les règles des maps.
- **Échecs.** Le membre renvoie une commande dont la réponse s'est perdue, pendant `operationTimeout` : elle est
  appliquée une fois et garde sa première réponse, donc `compareAndSet` ne répond jamais `false` pour un remplacement
  qu'il a fait. Sans réponse d'une majorité, ou si son thread est interrompu, un changement lève
  `UnknownOutcomeException` : il est appliqué une fois ou pas du tout, peut-être peu après. Relisez la valeur avant de
  recommencer, et rendez chaque valeur unique (une version, un auteur) pour reconnaître la vôtre. Toute autre
  `LegioException` signifie que la valeur n'a pas été changée. Une lecture sans majorité lève une `LegioException`.
- **Depuis Nuntius.** Le client a besoin du jeton opérateur et d'un serveur qui offre
  [`atomic-reference/1`](maps.fr.md#capacités-dun-serveur). Sinon, la première opération lève
  `UnsupportedCapabilityException` et ne change rien. Avec plusieurs serveurs, chaque opération va à un serveur
  prêt et n'est jamais envoyée deux fois par le client : une réponse HTTP perdue pendant un changement lève
  `UnknownOutcomeException`.
- **Sans membres CP**, l'appel lève `IllegalStateException` : tout de suite sur un membre, à la
  première opération sur un client.

Il n'y a pas de variante à fonction ni asynchrone : bouclez sur `get` et `compareAndSet`.

Démo : `./gradlew demo -Pdemo=cp-reference`.

### Comptes à rebours

`legio.countDownLatch(nom)` donne un `LegioCountDownLatch` : un nombre partagé par tout le cluster, qui libère
ensemble tous ceux qui attendent quand il arrive à zéro. Le même code tourne sur un membre, un membre lite et un
[client Nuntius](../../legio-nuntius/README.fr.md#compte-à-rebours). Sur un membre,
`legio.cp().countDownLatch(nom)` donne le même compte à rebours.

```java
LegioCountDownLatch loads = legio.countDownLatch("loads-2026-12-31");
loads.trySetCount(3);                               // avant le départ des trois chargements

// chaque chargement, une fois, à la fin de son travail :
loads.countDown();

// qui a besoin des trois chargements :
if (!loads.await(Duration.ofMinutes(5))) {
    // un chargement tarde, ou son membre est mort avant de compter : il en manque loads.getCount()
}
```

| Opération | Réponse | Ce qu'un appel envoie |
|---|---|---|
| `trySetCount(count)` | `true` si cet appel a fixé le compte, `false` s'il n'était pas à zéro | Une commande Raft |
| `countDown()` | rien | Une lecture linéarisable, puis une commande Raft si le compte n'est pas à zéro |
| `getCount()` | ce qui reste à compter | Une lecture linéarisable, sans entrée de journal |
| `await(timeout)` | `true` à zéro, `false` une fois le délai passé | Une lecture linéarisable, puis une attente chez le leader, sans entrée de journal |

- **Compte initial.** Le compte vaut zéro jusqu'à `trySetCount`, et `await` rend alors `true` aussitôt : fixez le
  compte avant que quelqu'un attende. Il va de 1 à `Integer.MAX_VALUE`, et `countDown` ne le fait jamais passer sous zéro.
- **Tours.** À zéro, `trySetCount` peut ouvrir un autre tour sous le même nom. Les tours ne se mélangent pas : un
  appelant attend la fin du tour qu'il a trouvé ouvert, même si le suivant s'ouvre aussitôt, et un
  `countDown` retardé par une panne ne compte jamais dans un tour postérieur à celui qu'il a trouvé ouvert. Un appel fait après
  l'ouverture du tour suivant compte pour celui-là : si des participants peuvent tarder, prenez un nom par tour, comme la date ci-dessus.
- **Attente.** De 0 à 300 secondes, sur tout membre et tout client. Un changement de leader ne l'interrompt pas. Si aucune
  majorité ne répond pendant `operationTimeout`, `await` lève une `LegioException`, qui peut arriver après sa limite.
  Au-delà de 300 secondes, rappelez-le : avec un nom par tour, aucune fin ne peut être manquée.
- **Échecs.** Le membre renvoie une commande dont la réponse s'est perdue, pendant `operationTimeout` : elle est
  appliquée une fois et garde sa première réponse. Sans réponse d'une majorité, ou si son thread est interrompu, un changement
  lève `UnknownOutcomeException` : il est appliqué une fois ou pas du tout, peut-être peu après. Ne rappelez pas
  `countDown` dans ce cas : si le premier appel a compté, le second compterait pour un autre participant et libérerait les
  appelants trop tôt. Toute autre `LegioException` signifie que le compte n'a pas été changé.
- **Membres morts.** Le compte n'appartient à personne. Ce qu'un membre a compté reste quand il meurt, et personne ne compte à sa
  place : donnez toujours à `await` une limite adaptée au travail. Un tour que personne ne termine reste ouvert, en mémoire, sur chaque
  membre CP : pour le fermer, appelez `countDown` jusqu'à ce que `getCount()` vaille zéro, ce qui libère ceux qui l'attendent.
- **Redémarrage.** Avec des groupes CP persistants, un tour ouvert survit à un redémarrage du cluster entier. En mémoire seulement, il
  disparaît avec le dernier membre CP et le compte revient à zéro : un appelant encore en attente peut alors repartir.
- **Depuis Nuntius.** Le client a besoin du jeton opérateur et d'un serveur qui offre
  [`count-down-latch/1`](maps.fr.md#capacités-dun-serveur). Sinon, la première opération lève
  `UnsupportedCapabilityException` et ne change rien. Une attente occupe une requête HTTP, que le client n'envoie jamais
  deux fois : si son serveur s'arrête, `await` lève une `LegioException`.
- **Sans membres CP**, l'appel lève `IllegalStateException` : tout de suite sur un membre, à la
  première opération sur un client.

Démo : `./gradlew demo -Pdemo=cp-latch`.

### Maps CP et transactions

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

Long deja = comptes.putIfAbsent("carol", 50L); // null : cet appel a ouvert le compte, sinon son solde
comptes.set("carol", 60L);                   // comme put, sans rapporter l'ancienne valeur
comptes.delete("carol");                     // comme remove, sans rapporter l'ancienne valeur
```

- **Opérations.** `get`, `containsKey`, `size` et `keySet` sont des lectures linéarisables (ReadIndex,
  sans entrée de journal) ; `put`, `putIfAbsent`, `set`, `remove`, `delete` et `compareAndSet` sont des écritures,
  une commande Raft chacune. Clés et valeurs
  passent par le sérialiseur du nœud ; deux valeurs sont égales quand leurs octets le sont.
- **Un seul créateur par clé.** `putIfAbsent` n'écrit qu'une clé absente et rend `null`. Si la clé est présente,
  il ne change rien et rend la valeur en place. Le groupe décide au moment d'appliquer la commande, sans lecture préalable : parmi
  des appels concurrents, de n'importe quels membres, un seul reçoit `null`. Une clé retirée est de nouveau absente.
- **Écritures sans réponse.** `set` et `delete` font ce que font `put` et `remove`, et l'ancienne valeur ne
  voyage pas : le groupe répond un octet. À préférer quand les valeurs sont grosses et que l'ancienne ne sert à rien.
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
  est soumise de nouveau avec le même identifiant (3 fois) et le groupe ne l'applique qu'une fois, avec la
  réponse de la première : un `putIfAbsent` dont la réponse s'est perdue rend quand même `null`, jamais sa propre valeur.
  Le groupe garde la réponse 5 minutes, dans la limite de 10 000 réponses et 4 Mio (la réponse d'un `put`
  contient la valeur remplacée). Au-delà, les plus anciennes sont oubliées : une soumission répétée
  dont la réponse a pu être oubliée n'applique rien.
- **Issue inconnue.** Dans ce cas, et si aucune soumission n'obtient de réponse, l'écriture lève
  `UnknownOutcomeException` : elle est appliquée une fois ou pas du tout, peut-être peu après. Relire la clé avant
  d'appeler de nouveau : un second appel est une nouvelle écriture, et un second `putIfAbsent` peut trouver la valeur du premier.
  Une valeur propre à chaque appelant (un nom, un UUID) les distingue.
- **Depuis Nuntius.** [`client.openSession(...)`](../../legio-nuntius/README.fr.md#calcul-distant-et-sessions-cp)
  lit et écrit les maps qui contiennent du texte, ou un type qu'un `Codec` écrit en texte. `putIfAbsent`, `set` et `delete` demandent un serveur
  qui a la capacité `cp-map-writes/1`. Une transaction s'écrit comme une liste de valeurs attendues et nouvelles.
- **Mise à jour depuis la 0.9.0.** Le journal et les instantanés sur disque s'ouvrent tels quels, une fois
  [tous les membres dans cette version](../guides/upgrade.fr.md).

Démo : `./gradlew demo -Pdemo=cp-transactions`.
