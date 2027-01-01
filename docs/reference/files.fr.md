[Guide de Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](files.md)

<!-- À garder synchronisé avec files.md. -->

# Fichiers

Ajoutez [`legio-files`](../../legio-files/README.fr.md) et activez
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
  [Chiffrement](security.fr.md#chiffrement).
## Blocs sur disque

Le stockage local `LEGIO_FILES_STORE=disk` utilise [`legio-persistence`](../../legio-persistence/README.fr.md)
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
  planifier toutes les écritures. Voir aussi la [cohérence par opération](maps.fr.md#cohérence-par-opération).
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
  Seuls les blocs partent : les entrées des [maps persistantes](maps.fr.md#maps-persistantes) du nœud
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

## Blocs dédupliqués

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

## Copies d'un fichier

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

## Statistiques des blocs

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
