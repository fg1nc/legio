# legio-examples

Une démo courte et lisible par fonction clé de Legio, pour montrer comment s'en servir. Chaque démo
démarre elle-même ses nœuds (2 ou 3, dans la même JVM, sur des ports libres de 127.0.0.1, dans un
cluster à elle), montre une fonction, vérifie ce qu'elle affiche, puis arrête ses nœuds. La démo Arrow demande un environnement Python (voir ci-dessous).

```bash
./gradlew demo                      # liste les démos (ou ./gradlew :legio-examples:run)
./gradlew demo -Pdemo=redundancy    # lance une démo
./gradlew demo -Pdemo=all           # les lance toutes
./gradlew demo -Pdemo=map -Plogs=info   # avec tous les logs des nœuds (avertissements seuls par défaut)
legio-demo redundancy               # même chose sans Gradle, après ./gradlew devInstall (voir CONTRIBUTING.fr.md)
```

Tout passe par le logger (slf4j, rendu par Logback selon `src/main/resources/legio-examples-logback.xml`) : ce que montre la démo, en lignes
simples sur la sortie standard (sans date ni niveau ; un avertissement ou une erreur garde son
niveau) ; les logs des nœuds, sur la sortie d'erreur, avertissements seuls par défaut.

Pour accéder à un serveur existant sans JVM côté client, voir la
[bibliothèque Python](../clients/python/README.md) et les
[exemples HTTP en six langages](../clients/README.md#essayer-en-local).

## Rostra

Rostra est une démo de discussion en temps réel. Utilisez la même révision de Legio et un
JDK 25 sur chaque poste. Les commandes Gradle se lancent à la racine du dépôt.

| Démonstration | Commande depuis les sources | Après installation |
| --- | --- | --- |
| Trois membres sur un seul poste | `./gradlew demo -Pdemo=rostra` | `legio-demo rostra` |
| Un membre par poste sur le réseau local | `./gradlew demo -Pdemo=rostra --lan` | `legio-demo rostra --lan` |
| Afficher le lien sans ouvrir le navigateur | `./gradlew demo -Pdemo=rostra --no-browser` | `legio-demo rostra --no-browser` |

Le navigateur par défaut s’ouvre dès que le serveur répond. Le terminal affiche toujours
l’adresse **Rostra** en `http://127.0.0.1:…/`. Chaque participant ouvre celle de **son propre poste**.
Les options se combinent, par exemple `legio-demo rostra --lan --no-browser`. Sous Windows,
remplacez `./gradlew` par `.\gradlew.bat`. Arrêtez la démo avec `Ctrl+C` dans le terminal.

### Sur un seul poste

1. Lancez la première commande du tableau ou, dans la [galerie](#galerie-web-locale),
   cliquez sur **Rostra**, **Lancer la démo** puis **Ouvrir Rostra**. La galerie laisse le choix
   du moment d’ouverture et arrête la session après 30 minutes.
2. La flèche à côté de **Messages privés** ouvre un autre profil dans un nouvel onglet.
   Les trois profils **Démo** répondent automatiquement en privé. Pour partir d’un forum vide,
   définissez `LEGIO_ROSTRA_EMPTY=true` dans l’environnement avant le lancement.
3. Cliquez sur **A**, **B** ou **C** pour changer le membre utilisé par l’onglet. Dans
   **Gérer les nœuds**, arrêtez le membre actif, relisez la conversation puis redémarrez-le.

Les trois membres TCP tournent dans la même JVM, avec une copie de secours. Ce mode reste
isolé du réseau. Le mode `-Pdemo=all` vérifie la reprise automatiquement puis se termine.

### Sur trois postes du réseau local

Utilisez un réseau de confiance. La démo garde son interface HTTP sur la boucle locale.
Seuls les membres Legio communiquent entre les machines. Le secret authentifie les membres.
Sans TLS, le trafic entre eux circule en clair. Les réglages `LEGIO_TLS_*` sont disponibles
pour [configurer TLS](../REFERENCE.md#sécurité). Réservez cette démo à des données fictives.

**Avec [Trusted Nodes](../docs/guides/trusted-nodes.md)**, donnez à chaque poste un profil
approuvé différent. Sur chaque machine, définissez `LEGIO_TRUST_DIR` avec le chemin du profil
local et lancez `legio-demo rostra --lan`. Laissez l’autorité en fonctionnement. Les liaisons
entre les postes utilisent le mTLS. Les deux étapes suivantes concernent le mode manuel.

**1. Générer un seul secret pour les trois postes.** Utilisez l’une des commandes suivantes
sur le premier poste et partagez la valeur par un canal privé. Utilisez un secret dédié à
cette session, distinct de celui d’un autre cluster.

Sur macOS ou Linux avec OpenSSL

```bash
openssl rand -base64 32
```

Sous Windows PowerShell

```powershell
$bytes = New-Object byte[] 32
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$rng.GetBytes($bytes)
$rng.Dispose()
[Convert]::ToBase64String($bytes)
```

**2. Lancer Rostra sur les trois postes.** Dans chaque terminal, collez la même valeur à
l’invite. Commencez par le premier poste puis lancez les deux autres.

Sur macOS ou Linux avec Bash ou Zsh

```bash
printf 'Secret partagé : '
read -rs LEGIO_CLUSTER_SECRET
printf '\n'
export LEGIO_CLUSTER_SECRET
./gradlew demo -Pdemo=rostra --lan
```

Sous Windows PowerShell

```powershell
$secret = Read-Host "Secret partagé" -AsSecureString
$env:LEGIO_CLUSTER_SECRET = [System.Net.NetworkCredential]::new('', $secret).Password
.\gradlew.bat demo -Pdemo=rostra --lan
```

**3. Vérifier la démo.** Dans **Cluster Legio**, attendez **3 nœuds en ligne** et vérifiez
les adresses dans **Détails du réseau**. **Ici** désigne le membre local. Le forum
démarre vide. Chaque personne peut changer de nom et de portrait en bas à gauche.

- Le premier poste écrit dans **Général**. Le deuxième crée un sondage et le troisième vote.
- Le premier envoie un fichier en privé au deuxième. Vérifiez que le troisième ne voit pas
  cette conversation dans son interface.
- Quand la réplication est à jour, fermez le troisième membre avec `Ctrl+C`. Vérifiez que
  les deux autres continuent à discuter. Relancez le troisième et retrouvez le fil public.
  En mode LAN, chaque poste contrôle uniquement son propre membre.

**Si un poste reste seul**, vérifiez le secret et les autorisations réseau de Java,
notamment **Réseau local** sur macOS. Le multicast utilise **UDP 54327** par défaut.
Autorisez entre les postes le port **TCP** indiqué sur la ligne **Nœud Legio** (5701 par
défaut, puis le prochain port libre). Le port HTTP de Rostra reste privé. Un Wi-Fi invité
peut interdire toute communication directe entre ses clients.

Si seul le multicast est bloqué, laissez le premier membre en marche et relancez les autres
avec son adresse **Nœud Legio**. Remplacez l’adresse d’exemple et gardez le même secret.

```bash
export LEGIO_SEEDS=192.168.1.10:5701
./gradlew demo -Pdemo=rostra --lan
```

```powershell
$env:LEGIO_SEEDS = '192.168.1.10:5701'
.\gradlew.bat demo -Pdemo=rostra --lan
```

Si le poste annonce une adresse VPN, définissez `LEGIO_PUBLIC_ADDRESS` avec sa propre
adresse LAN. Pour revenir au multicast par défaut, retirez `LEGIO_SEEDS` et tout réglage
`LEGIO_MULTICAST` explicite. Après la démo, fermez le terminal ou effacez les variables
d’environnement de la session.

**Limites.** Chaque conversation conserve au plus 100 messages en mémoire. Chaque processus
accepte jusqu’à 32 Mio de fichiers cumulés, avec 2 Mio maximum par pièce jointe. Les profils
sont temporaires et sans mot de passe. Arrêter le dernier membre efface les données.

## Galerie web locale

Depuis la racine du dépôt, lancez `./gradlew demoWeb` ou, après installation, `legio-demo --web`.
Ouvrez l’adresse `http://127.0.0.1:…` affichée dans le terminal. La galerie fonctionne hors ligne
et écoute uniquement sur cette adresse locale, sur un port libre.

1. Recherchez une démo par nom, classe ou mot clé. Vous pouvez aussi filtrer par thème.
2. Choisissez **Perte d’un nœud** (`redundancy`). Cliquez sur les étapes du scénario pour
   prévisualiser le cluster, puis sur **Lancer la démo** pour démarrer trois vrais nœuds locaux.
3. Quand la démo se termine, sélectionnez **Panne** pour retrouver le nombre de partitions
   à risque, puis **Récupération** pour vérifier les 1 000 entrées relues. La vue reprend les
   états observés dans la sortie du programme, même si le passage par `AT_RISK` a été bref.
4. Consultez **Étapes**, **Sortie** ou **Code Java**. Les messages du programme gardent leur
   langue d’origine. Les journaux des nœuds et les traces d’erreur restent dans le terminal.

La galerie accepte une seule démo du catalogue à la fois, dans une JVM distincte, pendant
deux minutes au maximum (30 minutes pour Rostra). **Arrêter** interrompt la JVM et ses processus enfants. **Relancer**
remplace les résultats précédents. Fermer un onglet laisse la démo en cours. Utilisez
`Ctrl+C` dans le terminal pour arrêter la galerie et la démo. Pour Arrow, configurez
[`LEGIO_PYTHON`](#cpython-et-arrow) avant de démarrer la galerie.

## Démos

| Nom | Classe | Ce qu'elle montre | Durée |
|---|---|---|---|
| `map` | `map.MapDemo` | Map distribuée : `put` sur un nœud, `get` sur l'autre ; `putIfAbsent`, `compute`, `merge` atomiques entre nœuds ; valeurs records et enums | < 1 s |
| `entry-processor` | `map.EntryProcessorDemo` | `executeOnKey` : deux nœuds retirent 200 pommes en même temps, sans perte ; exception du traitement renvoyée à l'appelant, rien d'écrit ; `executeOnKeys`, `executeOnEntries` | < 1 s |
| `affinity` | `map.AffinityDemo` | Clés d'affinité : un client et ses cinq commandes dans la même partition, sur le même primaire ; une tâche `submitToKeyOwner` les totalise depuis la mémoire locale ; `executeOnKeys` sur les cinq ; après le départ d'un nœud, chaque commande toujours avec son client | < 1 s |
| `mapstore` | `map.MapStoreDemo` | Map devant une table H2 (`JdbcMapStore`, JDBC simple) : lecture à la demande au premier accès, écriture immédiate visible dans la table, écriture refusée par une contrainte `CHECK` sans changer la map, 1 000 écritures différées sur 50 clés arrivées en quelques lots, `clear()` qui garde la table, `loadAll()`, arrêt propre qui stocke la file | ~2 s |
| `dataset-shared` | `dataset.DatasetSharedDemo` | Variables partagées : une table clients → pays diffusée une fois (`broadcast`) pour totaliser 5 000 commandes par pays en deux étages, des accumulateurs (commandes rejetées, montant maximal) remplis par le même job, comptés à nouveau par une seconde action | ~3 s |
| `dataset-cache` | `dataset.DatasetCacheDemo` | `cache()` : 20 000 commandes lues une fois dans leur map, chaque partition rangée dans le cluster par la première action ; les actions suivantes (totaux par pays, grosses commandes) relisent les partitions rangées sans relire la map (un accumulateur le compte), même après le départ d'un membre de données ; `unpersist()` et la map est relue | ~4 s |
| `queries` | `map.QueryDemo` | Requêtes sur 40 000 produits et trois nœuds : prédicat lambda, ajout et retrait à chaud, index hash et trié contre parcours complet (temps mesurés), projection, agrégations (`count`, `avg`, `max`, `groupBy`), réponses complètes après le départ d'un nœud | ~8 s |
| `merkle` | `cluster.MerkleDemo` | Restaurer une copie passée de 100 à 99 entrées sans lecture applicative | < 1 s |
| `expiry` | `map.ExpiryDemo` | TTL d'une entrée, durée d'inactivité d'une map, éviction au-delà d'une taille maximale, `MapStats` | ~3 s |
| `offheap` | `map.OffHeapDemo` | Maps hors tas (`legio-offheap`) : mémoire native bornée par membre, tas et ramasse-miettes épargnés, éviction ou refus à la limite | ~15 s |
| `listeners` | `map.EntryListenerDemo` | Écouteurs d'entrées : chaque changement dans l'ordre (ajout, mise à jour, suppression, expiration), écouteurs locaux, aucune perte pendant le départ d'un nœud | ~4 s |
| `near-cache` | `map.NearCacheDemo` | Near cache : un membre lite lit 500 produits 20 fois, avec et sans near cache (temps par lecture, taux de succès) ; un prix changé sur un autre nœud, vu après l'invalidation ; `clear` ailleurs, cache vidé | ~2 s |
| `spring-cache` | `spring.SpringCacheDemo` | Cache Spring sur Legio : deux contextes Spring, chacun avec son nœud, et un troisième membre dans une autre JVM ; un produit lu en 500 ms puis en 1 ms, aussi par l'autre instance ; dix appels `@Cacheable(sync = true)` simultanés sur les deux instances pour un seul calcul ; un prix recalculé après sa durée de vie d'une seconde ; `@CacheEvict` vu par l'autre instance ; 1 000 lectures servies par le cache proche ; `kill -9` du troisième membre, 50 produits relus sans requête à la base | ~9 s |
| `jcache` | `cache.JCacheDemo` | JCache (`javax.cache`, fournisseur trouvé par `Caching.getCachingProvider()`) : une cotation calculée par le nœud 1, relue par le nœud 2 sans recalcul (temps mesurés) ; une session qui expire après 1 s, un écouteur du nœud 2 qui affiche création et expiration ; 1 000 incréments par 8 threads sur deux nœuds avec un `EntryProcessor` exécuté sur le primaire ; `kill -9` du troisième nœud, les 1 000 entrées relues | ~20 s |
| `serializers` | `serial.SerializerDemo` | Records et enums compacts, `TypeSerializer` personnalisé, évolution de schéma entre deux versions d'un record, sérialisation Java refusée | < 1 s |
| `rolling` | `cluster.RollingDemo` | Attendre SAFE avant le prochain arrêt | ~2 s |
| `wire` | `cluster.WireDemo` | Relier deux générations du protocole TCP | ~2 s |
| `baseline` | `cluster.BaselineDemo` | Réserver les partitions pendant un redémarrage | ~2 s |
| `topology` | `cluster.TopologyDemo` | Topologie déclarée (zone, hôte) : six nœuds dans trois zones, les deux copies de chaque partition dans deux zones ; une zone entière tuée (`kill -9` de ses deux nœuds), 1 000 entrées toutes relues, copies réparties sur les deux zones restantes | ~4 s |
| `states` | `cluster.StatesDemo` | Geler le placement puis passer en lecture seule | ~2 s |
| `redundancy` | `cluster.RedundancyDemo` | Un nœud tué (`kill -9`), les données restent : `clusterInfo()` SAFE → AT_RISK → SAFE | ~2 s |
| `consistency` | `cluster.ConsistencyDemo` | Deux membres suffisent à QUORUM, ALL exige le troisième | ~1 s |
| `persistence` | `cluster.PersistenceDemo` | Map persistante : `kill -9` des trois membres de données (JVM filles). Un membre redémarre seul : une lecture de la map persistante attend les deux autres, puis les 1 000 commandes reviennent ; la map ordinaire repart vide | ~20 s |
| `backup` | `cluster.BackupDemo` | Sauvegarde des maps persistantes pendant qu'un client écrit (ses écritures sont refusées le temps de la copie) : elle contient toutes les écritures confirmées avant elle et aucune après ; un second cluster vide la restaure et relit exactement ces entrées | ~5 s |
| `restart` | `cluster.RestartDemo` | Un nœud redémarre sur son dossier de données (`dataDir`) : même uuid, génération plus grande, aucune autre partition ne bouge, ses copies se resynchronisent ; 1 000 entrées relues par lui | ~3 s |
| `split-heal` | `cluster.SplitHealDemo` | Cinq nœuds coupés 2 \| 3 (réseau en mémoire sur `io.fginc.legio.spi.Transport`), écritures des deux côtés ; au retour, 300 entrées, aucune perdue, la plus récente gagne | ~5 s |
| `split-brain` | `cluster.SplitBrainDemo` | Protection split brain : `orders` exige 3 membres de données sur 5 (`minClusterSize`) ; après une coupure 2 \| 3, le côté à deux refuse ses écritures (`QuorumException`) et lit encore, le côté à trois écrit ; `cart`, sans protection, garde la plus récente écriture au retour | ~5 s |
| `cp-lock` | `cp.CpLockDemo` | `FencedLock` du mode CP : trois membres CP, un quatrième nœud (JVM fille) prend le verrou qui garde un stockage et y écrit avec son jeton ; `kill -9` de ce nœud : sa session CP expire après son TTL (3 s), le nœud 1 obtient le verrou avec un jeton plus grand, et le stockage refuse l'écriture retardée qui porte l'ancien jeton | ~9 s |
| `conflicts` | `cluster.ConflictResolverDemo` | Résolveur de conflits : le même panier rempli des deux côtés d'une coupure 2 \| 2 ; au retour, `carts` (union par `ConflictResolver.merging`) garde tous les articles sur chaque nœud, `carts-latest` (sans résolveur) seulement le dernier panier | ~3 s |
| `metrics` | `metrics.MetricsDemo` | Une écriture observée avec JMX, Prometheus et un exporteur de traces OpenTelemetry en mémoire | < 1 s |
| `lite` | `cluster.LiteMemberDemo` | Membre « lite » : une application membre du cluster qui ne stocke rien ; son départ ne déplace aucune donnée | < 1 s |
| `cp-raft` | `cp.RaftDemo` | Mode CP : 5 membres dont 3 membres CP ; le leader du groupe Raft `metadata` s'arrête, les deux autres élisent un nouveau leader dans un terme supérieur, sans perdre d'entrée validée, puis prennent un ancien membre non CP comme troisième membre CP (`legio.cp().groups()`) | ~7 s |
| `cp-transactions` | `cp.CpTransactionsDemo` | Maps CP : 3 membres CP dans d'autres JVM, 4 clients sur 2 autres membres font des virements entre 10 comptes par transactions multi-clés (`legio.cp().map(...).transact(...)`) ; le leader Raft est tué (`kill -9`), les virements reprennent après l'élection, le total reste exact et chaque virement acquitté est appliqué une fois | ~13 s |
| `files` | `files.FilesDemo` | `LegioFiles.on(legio, nom)` : écriture et lecture en flux, `Files.copy` vers `legio:/…`, renommage, listage, suppression | < 1 s |
| `directories` | `files.DirectoryDemo` | Déplacement atomique d'un répertoire de 1 000 fichiers et d'un fichier de 12 Mio en quelques millisecondes (`Files.move` avec `ATOMIC_MOVE`, aucun octet copié) ; listage d'un répertoire par son index, sans parcourir l'arborescence | ~2 s |
| `files-on-disk` | `files.DiskBlocksDemo` | Blocs des fichiers sur disque (`LEGIO_FILES_STORE=disk`) : débit mémoire et disque pour 64 Mio, un nœud redémarré retrouve ses blocs sans en réécrire aucun, un bloc abîmé est relu sur l'autre copie et réparé | ~3 s |
| `files-dedup` | `files.DedupDemo` | Blocs dédupliqués : six instantanés quotidiens de 16 Mio dont un bloc change chaque nuit, dans une arborescence dédupliquée et une autre sans (`deduplicated(false)`) ; blocs stockés, ratio, relecture, blocs libérés avec le dernier fichier qui les utilise | ~2 s |
| `files-stats` | `files.BlockStatsDemo` | Statistiques des blocs : blocs et octets sur le disque de chaque membre (`clusterInfo()`), blocs partagés, ratio de déduplication et suppressions en attente (`files.stats()`) pour un rapport, sa copie et une deuxième version ; un bloc libéré dès la suppression | ~2 s |
| `files-copies` | `files.FileCopiesDemo` | Copies d'un fichier : dix fichiers envoyés puis un nœud tué, tous relus ; envoi refusé quand la deuxième copie n'a pas de place ; `fileMinCopies(2)` : un nœud seul refuse les envois jusqu'à l'arrivée d'un autre ; `fileMinCopies(1)` : `clusterInfo()` compte les blocs sans leur copie, puis `SAFE` revient | ~21 s |
| `payments` | `compute.DetachedPayments` | La JVM cliente s’arrête sur le reçu. Deux membres additionnent les paiements positifs avec `Mandatum.aggregate` et vérifient les 2 042 centimes contre le total séquentiel. | ~2 s |
| `compute` | `compute.ExecutorDemo` | `ClusterExecutor` : `submit`, `submitToKeyOwner`, `broadcast`, map/reduce `aggregate`, soumis par un membre « lite » | ~1 s |
| `executor-service` | `compute.ExecutorServiceDemo` | Mêmes `Callable` de tarification en local puis sur trois JVM dont un membre lite. Vérification des montants, de leur ordre et des processus exécutants | ~2 s |
| `encryption` | `crypto.EncryptionDemo` | Chiffrement côté client : une application écrit, une autre lit ; le nœud de stockage, sans clé, ne lit rien ; rotation de clé (anciennes valeurs lisibles, nouvelle clé refusée par une JVM qui ne l'a pas) ; arborescence de fichiers chiffrée | < 1 s |
| `client-rights` | `security.ClientRightsDemo` | Deux clients HTTP, lecture autorisée et écriture refusée | ~1 s |
| `server-extension` | `security.ServerExtensionDemo` | Ajouter à `legio-server` une connexion par badge et un audit nominatif avec une extension externe. Quand l’extension manque, le membre fonctionne et seul le jeton opérateur ouvre l’API. | ~5 s |
| `secure-cluster` | `security.SecureClusterDemo` | mTLS 1.3 et secret de cluster : deux nœuds forment le cluster, un troisième au bon certificat mais au mauvais secret reste seul (certificats faits par `keytool`) | ~3 s |
| `failover` | `compute.TaskFailoverDemo` | Une tâche dont le nœud est tué reprend sur le nouveau primaire de sa clé (au moins une fois) | ~2 s |
| `var` | `compute.VarDemo` | VaR Monte Carlo distribuée : 10 000 positions (actions, calls, obligations) dans 25 portefeuilles, un portefeuille par partition (clé d'affinité) ; 4 000 scénarios régénérés sur chaque nœud depuis une graine (`SplittableRandom`, `StrictMath`) ; `aggregate` réévalue chaque portefeuille sur son primaire, sur tous les cœurs du nœud, et renvoie un vecteur de P&L au centime ; le membre lite en tire la VaR 99 % et l'ES 97,5 %. Même résultat au centime dans un seul thread de l'application (temps des deux), puis après le `kill -9` d'un nœud dans sa propre JVM en plein calcul | ~8 s |
| `batch-monte-carlo` | `compute.BatchMonteCarlo` | Estimer π sur un million de points, lire par pages de 1 000 et comparer au calcul séquentiel. | variable |
| `var-detached` | `compute.DetachedVar` | Le client quitte dès le reçu. Le cluster réduit les 25 contributions et publie le rapport. Une nouvelle JVM vérifie la VaR et l’Expected Shortfall au centime. | ~3 s |
| `durable-batch` | `compute.DurableClosing` | Figer le JAR et les positions d’une clôture, modifier la map source, puis comparer les 1 000 résultats au calcul séquentiel sur les positions d’origine. Un JAR incomplet est refusé en nommant la classe absente. Après l’arrêt des trois membres, la même demande retrouve son reçu et ses objets sur disque. | ~20 s |
| `durable-command` | `compute.DurableCommand` | Figer des positions et lancer une clôture avec la commande `legio`, sur trois `legio-server` qui ne connaissent pas le JAR. Un serveur est tué par `kill -9` : le calcul continue et `batch status` signale qu’il n’a plus de marge. Les deux autres sont tués à leur tour, puis tous sont relancés. La même commande retrouve le reçu, et les 1 000 résultats sont comparés au calcul séquentiel. | ~25 s |
| `batch-recovery` | `compute.ClosingRecovery` | Arrêter les trois membres en plein calcul et les voir terminer la clôture sans renvoyer la demande. Sauvegarder pendant une seconde clôture, puis la reprendre sur trois membres sans données. Oublier les lots finis et nettoyer sans toucher aux résultats. | ~40 s |
| `dataset` | `dataset.DatasetDemo` | API Dataset soumise par un membre « lite » : plan découpé en étages à chaque shuffle (`explain`), comptage de mots avec `countBy`, puis de commandes par client avec `countByKey`, 5 000 commandes totalisées par client là où elles sont et enregistrées dans une map (`saveToMap`), jointure avec le pays de chaque client | ~2 s |
| `distributed-stream` | `dataset.DistributedStreamDemo` | Additionner les paiements positifs sur deux membres de données avec `Dataset.stream()`, vérifier l’absence de redistribution et comparer la somme à Dataset et au Stream Java local | ~1 s |
| `dataset-actions` | `dataset.DatasetActionsDemo` | Explorer six partitions avec `take`, `first` et `isEmpty`, arrêter la lecture locale au premier identifiant recherché avec `anyMatch`, puis reproduire un échantillon de quatre identifiants avec `sample` | ~1 s |
| `dataset-locality` | `dataset.DatasetLocalityDemo` | Localité des tâches : 300 capteurs, relevés aplatis puis regroupés par capteur ; le shuffle, aligné sur les maps, est lu à 100 % en local et les pics sont écrits par les primaires de leurs clés ; regroupés par région en 6 partitions de hachage, une partie des octets passe par le réseau (`localStats()`) | < 1 s |
| `dataset-copartition` | `dataset.DatasetCopartitionDemo` | Co-partitionnement : clients et soldes, deux maps de même clé, joints en un seul étage sans aucun octet de shuffle ; la même jointure forcée en `hash(12)` mélange les deux maps (trois étages) ; des commandes totalisées par client (un shuffle comme les maps) jointes aux clients sans second shuffle | ~4 s |
| `dataset-shuffle` | `dataset.ShuffleDemo` | Shuffle trié avec 256 Kio de mémoire par nœud : les sorties de map débordent sur disque (fichiers comptés pendant que les réductions attendent, effacés à la fin du job) ; puis un nœud lancé dans sa propre JVM est tué en plein job, et les deux autres recalculent ses partitions (lignage) : résultat exact | ~4 s |
| `dataset-jobs` | `dataset.DatasetJobsDemo` | `datasets.jobs()` et identifiant de `countTracked()`, un job à deux étages soumis par un membre lite, vu depuis un membre de données pendant que son second étage tourne (premier étage complet, tâches réparties entre les trois exécuteurs), puis fini ; un job échoué listé avec son erreur ; la même liste en JSON par `GET /api/datasets/jobs` (`HttpApi.local`) | ~2 s |
| `dataset-adaptive` | `dataset.DatasetAdaptiveDemo` | Exécution spéculative et adaptative : le même comptage avec une tâche bloquée 4 s, lent depuis un membre sans spéculation et rapide depuis un membre qui copie la tâche en retard (accumulateur compté une fois) ; un `groupByKey` à trois clés chaudes dont les partitions déséquilibrées sont coupées par clé ; 64 partitions pour 5 clés lues par quelques tâches (`adaptiveStats()`) | ~5 s |
| `dataset-io` | `dataset.DatasetIoDemo` | Sources et puits externes : 20 000 ventes écrites en Parquet (un fichier par partition, row groups de 1 000 lignes), relues avec un filtre poussé à la source qui saute 18 row groups sur 20 grâce à leurs min/max ; les lignes gardées insérées dans une table H2 (chaque partition une fois), relues par plages d'id avec le filtre traduit en SQL, puis écrites en CSV et relues typées | ~1 s |
| `sql-parquet` | `dataset.SqlParquetDemo` | Un seul fichier Parquet de 24 000 ventes, dont les colonnes sont lues sans être déclarées, chargé dans une map par trois nœuds ; groupes de lignes lus et ventes détenues par chaque nœud, [synthèse SQL par ville](#synthèse-sql-dun-fichier-parquet), puis la même synthèse directement sur le fichier | ~2 s |
| `stream-windows` | `stream.StreamWindowsDemo` | Flux continu sur trois membres : 3 serveurs × 600 clics sur 6 minutes de temps d'événement, un peu désordonnés (watermark à 5 s, inactivité à 1 s), filtrés puis comptés par page et par minute (fenêtres sautantes, chaque fenêtre au clic près) ; 6 clics bien trop tardifs envoyés à leur propre sink (`lateTo`) et comptés (`StreamStats.lateElements`) ; puis les sessions de chaque utilisateur coupées par 30 s sans clic | ~1 s |
| `stream-exactly-once` | `stream.StreamExactlyOnceDemo` | Exactement une fois malgré une panne : 4 splits de 1 500 nombres, un compteur par clé en état, un sink transactionnel (transactions préparées puis committées dans deux maps) ; checkpoint toutes les 500 ms, le troisième membre (JVM à part) tué par `kill -9` en plein flux ; le job repart du dernier checkpoint complet, et à la fin chaque nombre est committé une fois et chaque clé compte 1, 2, 3... sans trou ni doublon | ~9 s |
| `stream-io` | `stream.StreamIoDemo` | Sources et destinations des streams : 2 000 commandes publiées en deux vagues dans un topic Legio ; un stream garde les grosses (montant ≥ 900) et les écrit dans des fichiers roulants de `legio:/stream-io/large`, un nouveau fichier publié entier à chaque commit ; un second stream, lancé sur l'autre membre, surveille ce répertoire, lit chaque nouveau fichier ligne à ligne et publie la ville de chaque commande dans un second topic, où un abonné compte 40 commandes par ville | ~3 s |
| `plan` | `compute.Plan` | Deux étapes validées et un résultat de 42 | variable |
| `durable` | `compute.Durable` | Le survivant retrouve la valeur 42 | variable |
| `detached` | `compute.Detached` | Calcul détaché : un client dans sa propre JVM soumet et s'arrête (`Runtime.halt`) sur le reçu ; suivi depuis un autre membre, demande rejouée par une nouvelle JVM (même calcul), autre définition refusée (`CONFLICT`), total de 100, annulation refusée à un lecteur et acceptée d'un contrôleur | ~3 s |
| `publication` | `compute.JobPublicationDemo` | Rapport de 400 Kio publié sous forme de référence pendant 16 h. Le client quitte, un membre sans droit est refusé et une nouvelle JVM autorisée vérifie la référence puis lit une seule ligne. | ~3 s |
| `cron` | `compute.Periodic` | Lecture des inscriptions sur un autre membre et compteur de 1 par seconde observée | variable |
| `service` | `compute.Singleton` | Le service change de membre après l’arrêt du primaire | variable |
| `deploy` | `compute.Deploy` | Deux applications avec la même classe donnent 1, 2 et 1 ; liste (classes, octets, date), retrait (`undeploy` : nouvelle tâche refusée) et nettoyage (`retain("blue-", 1)` ne garde que `blue-v3`) | < 1 s |
| `python` | `compute.Python` | GraalPy renvoie 21 | variable |
| `arrow` | `compute.Arrow` | Deux processus CPython échangent une table Arrow et vérifient la somme 21 | variable |
| `client-v1` | `client.ProtocolDemo` | Écriture et lecture HTTP v1 sur deux membres | variable |
| `nuntius` | `compute.Client` | Lecture et suppression de Paris via HTTP avec deux membres dans le cluster | variable |
| `doctor` | `cluster.DoctorDemo` | Diagnostic HTTP avant et après le retour de la redondance | variable |
| `replicated-map` | `structures.LocalPrices` | `replicatedMap` : le deuxième membre lit le prix 3 sur sa copie locale | < 1 s |
| `queue` | `structures.WorkQueue` | `queue` : la file refuse un deuxième travail, puis retrouve sa capacité après consommation | < 1 s |
| `topic` | `structures.NewsFeed` | `topic` : relecture de « first » par séquence, puis reprise de l’abonnement sur un autre membre à « second » | < 1 s |
| `counter` | `structures.SalesCounter` | `counter` : les contributions +9 et −2 donnent 7 sur les deux membres | < 1 s |
| `set` | `structures.SharedTags` | `crdtSet` : chaque membre retrouve les deux couleurs ajoutées séparément | < 1 s |
| `ids` | `structures.OrderedIds` | `nextId()` : trois identifiants distincts, triés par date | < 1 s |
| `rostra` | `rostra.Rostra` | Chat interactif sur trois nœuds. Ouvrez deux onglets, votez, échangez un fichier puis arrêtez le nœud actif pour observer la reprise de la discussion. | interactive |
| `web-console` | `web.WebConsole` | Console web de deux nœuds, chacune liée à l'autre : maps, commandes rendues sans leurs classes, map chiffrée vue « chiffrée », fichiers ; `-Pserve=600` la garde ouverte 600 s pour le navigateur | ~1 s |

Les classes sont dans `io.fginc.legio.examples`. Chacune a un `main` (lancement direct depuis l'IDE) et
commence par une Javadoc : ce qu'on montre, ce qu'on doit voir.

## VaR détachée

Depuis la racine du dépôt, lancez `./gradlew demo -Pdemo=var-detached`.
La [démo](src/main/java/io/fginc/legio/examples/compute/DetachedVar.java) reprend les
10 000 positions et les 4 000 scénarios de [`var`](src/main/java/io/fginc/legio/examples/compute/VarDemo.java).

1. Trois membres de données conservent les positions. Une JVM cliente soumet
   `var-cloture` et s’arrête dès le reçu. Les membres peuvent signaler son départ dans les journaux.
2. Le programme attend la fin effective de cette JVM avant de donner le départ
   dans la map `depart`. Cette synchronisation sert uniquement à la démonstration.
   Le cluster réévalue chaque portefeuille, additionne les vecteurs et publie le rapport.
3. Une nouvelle JVM autorisée retrouve le rapport par identifiant. Elle vérifie les
   portefeuilles `PF-0` à `PF-24` et compare les deux montants à la référence séquentielle.

Avec ces données fixes, la **VaR à 99 % vaut 40 791 776,39** et l’**Expected Shortfall
à 97,5 % vaut 42 886 351,02**. Une contribution manquante ou répétée fait échouer la démo.

La rétention demandée est de 24 h. La lecture a lieu aussitôt après publication
et le programme arrête ensuite le cluster. Les positions restent stables et le
coordinateur reste disponible pendant tout le calcul.

## Consulter la Javadoc en anglais

Importez le dépôt comme projet Gradle dans votre IDE et ouvrez par exemple
[`DatasetActionsDemo`](src/main/java/io/fginc/legio/examples/dataset/DatasetActionsDemo.java).
Demandez la documentation rapide sur `range`, `filter` ou `take` pour voir les bornes,
le moment où le calcul est lancé et les données renvoyées.

Dans un projet externe, importez la [dépendance Gradle](../REFERENCE.md#dépendance-gradle-et-publication)
et téléchargez les sources ou la Javadoc **de la même version** dans l’IDE. Le module
`io.fginc.legio:legio` fournit les deux archives. Pour lancer vos propres lambdas, suivez le
[guide de calcul](../docs/guides/calcul.md) pour autoriser leurs classes sur les membres.

Pour lire la documentation de votre copie locale hors ligne, lancez `./gradlew :legio-core:javadoc`
puis ouvrez `legio-core/build/docs/javadoc/index.html`.

## Synthèse SQL d’un fichier Parquet

```bash
./gradlew demo -Pdemo=sql-parquet
```

La démo [`sql-parquet`](src/main/java/io/fginc/legio/examples/dataset/SqlParquetDemo.java) part d’un seul fichier et de trois nœuds :

1. **Charger.** Chaque groupe de lignes du fichier est lu par une tâche. Les nœuds se partagent ces tâches, et les lignes
   vont dans une map, réparties entre eux. La démo affiche combien de groupes chaque nœud a lus, puis combien de ventes il
   détient.
2. **Résumer.** Un nœud demande le nombre, le total et la moyenne des ventes par ville. Chaque nœud agrège les lignes qu’il
   détient, puis les résultats partiels sont réunis par ville.
3. **Comparer.** La même requête, lancée directement sur le fichier, donne le même résultat.

Pour choisir entre les deux, voir [charger ou interroger le fichier](../legio-sql/README.md#charger-un-fichier-parquet-ou-linterroger-directement).

## CPython et Arrow

Le programme `arrow` requiert CPython, NumPy, pandas et PyArrow sur les membres qui
l'exécutent. Pour inclure ce test dans le build, indiquez le chemin de l'interpréteur.
Exemple avec uv depuis la racine du dépôt :

```sh
uv venv --python 3.13 build/python
uv pip install --python build/python/bin/python numpy pandas pyarrow
export LEGIO_PYTHON="$PWD/build/python/bin/python"
./gradlew :legio-examples:test
```

Sans cette variable, le test Arrow est ignoré et le programme utilise `python3`. Si l'interpréteur ou un module manque, la démo le dit, rappelle ces commandes et s'arrête sans erreur.
GraalPy est fourni par Gradle dans le module Python.

## Ajouter une démo

Chaque fonction clé arrive avec sa démo, dans la même pull request :

1. une classe dans `io.fginc.legio.examples.<domaine>` (un paquet par domaine : `map`, `serial`,
   `cluster`, `files`, `crypto`, `security`, `compute`, `structures`, ou un nouveau), sur le modèle des autres : Javadoc de tutoriel,
   `public static void run(DemoOutput out)`, et `main` qui appelle `Demos.main("<nom>")` ;
2. une ligne dans `Demos.ALL` (nom, description d'une ligne, `MaClasse::run`) ;
3. une ligne dans le tableau ci-dessus et dans celui de la référence.

Le test `DemosTest` exécute chaque démo de `Demos.ALL` : rien d'autre à écrire.

Règles (vérifiées par `ExamplesArchitectureTest` quand c'est possible) :

- **API publique seulement** : `io.fginc.legio`, `io.fginc.legio.api` et `io.fginc.legio.spi`, jamais `io.fginc.legio.internal`.
- **Tout passe par le logger** : ce qu'on montre par `DemoOutput` (`step` pour une étape,
  `println`, `printf`), qui écrit dans le logger slf4j `io.fginc.legio.examples` ; jamais `System.out`
  ni `System.err`, même pour la liste des démos. Le test lit ce logger.
- **Ce qu'on affiche est vérifié** : `Expect.that(condition, "ce qui doit arriver")` là où la démo dit
  au lecteur ce qu'il doit voir, pour que le test échoue si Legio cesse de le faire.
- **Attendre une condition, jamais un temps fixe** : `cluster.awaitMembers(…)`,
  `DemoCluster.awaitRedundancy(…)`, `Await.until(…)` (30 s au plus) ; une démo reste rapide sur une
  machine libre et juste sur une machine chargée.
- **Quelques secondes au plus** par démo.

Outils communs, dans `io.fginc.legio.examples` :

| Classe | Rôle |
|---|---|
| `DemoCluster` | Les nœuds d'une démo : `withSlots(n)`, `start(i)`, `start(i, config -> …)` pour un réglage propre au nœud, `startInChildJvm(i)`, `awaitMembers`, `awaitRedundancy` ; `close()` arrête tout. Détection des pannes en 1 s environ (5 s par défaut) |
| `ChildNode` | Un nœud dans une JVM à part, même classpath : `kill()` le tue comme une machine qui plante (`kill -9`), seul moyen de le faire avec l'API publique. Il s'arrête de lui-même si la démo meurt |
| `Await`, `Expect` | Attendre une condition, vérifier ce qu'on montre |
| `DemoOutput` | Ce que montre la démo, par le logger `io.fginc.legio.examples` (une ligne simple, le niveau seulement pour un avertissement ou une erreur) |

## Pas encore de démo

- **Simulation déterministe** (une coupure réseau rejouée à partir d'une graine) : le testkit
  `io.fginc.legio.sim` vit dans les sources de test de `legio-core` et s'appuie sur des classes internes ;
  il n'est pas publié. Sa démo viendra avec le module `legio-testkit` (voir ARCHITECTURE.md, §10).
