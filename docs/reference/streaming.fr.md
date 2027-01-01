[Guide de Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](streaming.md)

<!-- À garder synchronisé avec streaming.md. -->

# Streaming

Depuis un membre du cluster, [`legio-stream-client`](../../legio-stream-client/README.fr.md)
permet de lancer et de suivre un flux avec `StreamClient.connect(node)`.

Ajoutez [`legio-stream`](../../legio-stream/README.fr.md) et activez
`LegioConfig.builder().service(Streams.SERVICE).build()` sur les membres qui
coordonnent ou exécutent les flux. Seuls les participants au flux prennent des checkpoints.
Un flux peut traiter un fichier local sans Dataset ni Fichiers. Pour une URI
`legio:`, activez aussi [Fichiers](files.fr.md#fichiers) sur les exécuteurs concernés.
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

## Suivre une map ou une table JDBC

Avec [`MapChangeSource`](../../legio-stream-client/README.fr.md#suivre-les-mutations-dune-map), chaque
partition fournit une image initiale et ses changements. Pour assurer la relève, inscrivez
des candidats avec `autoCapture` sur les membres de données. Après un `RESET`, écartez l’ancienne
image de cette partition et attendez `READY` avant de présenter la nouvelle comme complète.
Une interruption peut faire perdre des états intermédiaires. Après la perte de toutes les copies du
journal d’une partition, les abonnés nommés, les jobs en cours et les positions restaurées d’un point
de sauvegarde reprennent tous avec le `RESET` de l’image suivante.

La [console](../../legio-server/README.fr.md#flux-continus-et-retard-cdc) mesure le retard des abonnés nommés.
Un job de flux conserve ses propres positions dans ses checkpoints. Pour modifier son parallélisme,
consultez le guide des [points de sauvegarde](../../legio-stream/README.fr.md#reprendre-un-flux-depuis-un-point-de-sauvegarde).

## Exactement une fois : checkpoints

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
  (`Writer.recover`, par exemple les fichiers `.pending` de `FileStreamSink`).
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
  L'état d'une sous-tâche est sérialisé sur son propre fil au passage de la barrière, et ses
  morceaux sont écrits pendant ce temps : l'état ne passe jamais par un seul tableau et n'a pas de
  taille maximale. La sous-tâche s'arrête le temps de le sérialiser (de l'ordre de la seconde par Go).
  Les morceaux que la map n'a pas encore pris attendent en mémoire, jusqu’à un huitième du tas par
  sous-tâche (64 Mio au moins) ; au-delà, la sous-tâche attend aussi la map. Un morceau impossible à écrire, ou un membre qui meurt
  entre-temps, laisse servir le dernier checkpoint complet.
- **Annulation.** À la fin du job, chaque sous-tâche publie les sorties du dernier checkpoint
  complet connu (`commit`). Elle abandonne le reste (`abort`) uniquement si la décision est définitive
  et la publication a réussi. Si la publication échoue ou si le membre ne peut pas confirmer le
  dernier checkpoint, des fichiers `.pending` peuvent subsister. Vérifiez le journal et les fichiers
  déjà publiés avant de réutiliser le même préfixe. L'arrêt ne relance pas la publication.
- **Coupure réseau.** Sans votants CP, chaque côté peut croire l’autre parti et
  redéployer le job. Deux générations peuvent alors écrire dans la destination.
  Pour protéger la validation des checkpoints, configurez les mêmes [votants CP](cluster.fr.md#mode-cp-raft)
  sur tous les membres. Le registre Raft vérifie le mandat et la génération au moment de
  la validation. Une minorité isolée ne peut plus valider de nouveau checkpoint.
  La destination doit toujours accepter la répétition du même `commit` sans doubler son effet.
- Sans sink transactionnel (un `commit` qui n'est pas idempotent), la garantie retombe à « au moins
  une fois ». Démo : `./gradlew demo -Pdemo=stream-exactly-once`.

## Sources et destinations des streams

Un stream lit une `StreamSource` et écrit dans des `StreamSink`. Le cœur en fournit deux paires,
sans dépendance ; Kafka est dans le module optionnel [`legio-stream-kafka`](../../legio-stream-kafka/README.fr.md).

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
- **Topic recréé.** Si un topic est [détruit](objects.fr.md) puis réutilisé, c’est un autre journal : avec une
  position gardée de l’ancien, le nouveau topic est lu depuis son plus ancien
  message, avec un avertissement, au lieu d’attendre en silence.
- **Kafka.** `KafkaStreamSource` (une split par partition, position = offsets, `group(...)` engage les
  offsets des checkpoints complets, sans attendre Kafka : un engagement refusé est journalisé et le
  job continue) et `KafkaStreamSink` (producteur idempotent, au moins une fois). Un offset gardé que
  Kafka ne retient plus est signalé par un avertissement (nombre d'enregistrements perdus), puis la
  lecture reprend au plus ancien.
