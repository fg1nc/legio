<!-- À garder synchronisé avec CHANGELOG.md. -->

# Journal des versions

[English](CHANGELOG.md)

## 0.11.0

### Avant de mettre à jour

- Sans contrôle d’accès, `legio-server` écoute désormais sur `127.0.0.1` par défaut.
  Vérifiez [les clients distants et les sondes](guides/upgrade.fr.md#lapi-http-sans-contrôle-daccès)
  avant la mise à jour. L’image Docker et le chart Helm de Legio gardent leur réglage actuel.
- Renommez les clients HTTP et lecteurs JDBC appelés `anonymous`, `unauthenticated` ou `audit`, et les
  lecteurs JDBC appelés `operator`.
  Ces noms sont réservés au journal. Utilisez des mots de passe d’au moins 16 caractères
  pour les lecteurs JDBC embarqués et TLS 1.3 pour JDBC en HTTPS.

- **Arrêtez tous les membres avant de changer de version.** La 0.11.0 vérifie la suppression
  sur toutes les copies. Le protocole 4 empêche un membre de la 0.10.0 de confirmer la suppression
  sur le seul primaire. Finissez les lots et workflows en cours, sauvegardez les maps et copiez
  les répertoires de données à froid. Suivez le [guide de migration](guides/upgrade.fr.md).

### Compatibilité des API Java depuis la 0.10.0

- `StreamJob.status()` et `awaitTermination(...)` renvoient `UNKNOWN` quand le cluster
  a oublié le flux. Prévoir ce cas dans les `switch` exhaustifs sur `StreamJob.Status`.
  `CANCELLED` reste réservé aux annulations enregistrées.
- `CsvSource` ajoute les composants `multiline` et `partBytes`, et `CsvSource.FileSplit`
  ajoute `from` et `to`. Adapter les motifs de déconstruction de ces records. Les anciens
  constructeurs restent disponibles et lisent chaque fichier en entier.
- `OperatorReports.restart(target, heap, format)` permet de changer la taille du tas.
  Les fournisseurs existants continuent de compiler. Redéfinir cette méthode pour proposer
  cette opération, sinon elle lève `UnsupportedOperationException`.
- Sur le chemin de modules, le protocole interne `io.fginc.legio.compute.protocol` est
  désormais réservé aux modules Legio de traitement, de rapports et au serveur.

### JDBC sur les données du cluster

- Le [pilote JDBC Java 17](../legio-jdbc/README.fr.md) se distribue en un JAR autonome ou en ZIP.
  Le [serveur](../legio-server/README.fr.md#jdbc) active Apache Avatica à la demande avec `--jdbc`.
  La découverte des maps compatibles donne accès en lecture aux données autorisées. (#249, #250, #253)
- Les [tables gérées](../legio-jdbc-server/README.fr.md) admettent la création, l’ajout de colonnes,
  les écritures par clé primaire et les lots préparés. Accordez explicitement les droits d’écriture.
  Pour retrouver les tables après un arrêt complet, activez la persistance du catalogue et celle
  des maps de données. Les lots peuvent réussir en partie. (#255, #257)

### Flux, reprise et exploitation

- L’image du serveur utilise le ramasse-miettes G1 quelle que soit la taille du conteneur. Les petits pods
  prenaient Serial : ils s’arrêtent maintenant moins longtemps, et peuvent calculer plus lentement. Si vous
  réglez un autre ramasse-miettes dans `JAVA_TOOL_OPTIONS`, déplacez-le dans
  [`JDK_JAVA_OPTIONS`](../legio-server/README.fr.md). Avec le chart, `jvm.extraOptions` marche toujours. (#329)
- Raft écrit chaque snapshot par tranches et évite trois copies supplémentaires de l’état encodé.
  Les groupes qui reçoivent des commandes volumineuses peuvent désormais
  [prendre un snapshot](reference/cluster.fr.md#mode-cp-raft) avant d’atteindre `LEGIO_CP_SNAPSHOT_ENTRIES`.
  Le format sur disque reste identique.
- À l’arrêt d’un flux, le membre conserve les fichiers `.pending` si le dernier renommage échoue.
  Si le balayage précède le message d’arrêt, il vérifie les checkpoints complets avant le nettoyage.
- Après dix échecs d’authentification HTTP consécutifs, le serveur répond 429 pendant
  1 à 30 secondes. Respectez `Retry-After`. Les clients derrière un même proxy
  [partagent ce délai](reference/security.fr.md).
- [La capture CDC](../legio-stream-client/README.fr.md#suivre-les-mutations-dune-map) suit une map ou une table
  JDBC par partition. Plusieurs membres peuvent appeler `autoCapture` pour assurer la relève.
  Après un `RESET`, reconstruisez la partition jusqu’à `READY`. Une interruption peut faire perdre
  les états intermédiaires. (#261, #3)
- Les [points de sauvegarde](../legio-stream/README.fr.md#reprendre-un-flux-depuis-un-point-de-sauvegarde)
  permettent de reprendre un flux compatible avec un autre parallélisme. Les [événements versionnés
  et les rejets](guides/rejected-events.fr.md) permettent un rejeu par date ou position. (#263)
- Sur les membres Java, [`DurableQueue`](../legio-collections/README.fr.md#file-de-travail-avec-acquittement)
  réserve la tête d’une petite file jusqu’à acquittement. Une réservation expirée peut être reprise
  avec le même identifiant de message. Dédupliquez les effets du traitement. (#3)
- Dans [Calculs → Flux continus](../legio-server/README.fr.md#flux-continus-et-retard-cdc), la console
  affiche la contre-pression locale et mesure le retard d’un abonné CDC sur une partition. (#3)
- Les membres et Nuntius peuvent réserver des blocs d’identifiants 64 bits, suivre des tâches
  durables et retirer leurs résultats sous condition. `LiveTopic` diffuse des messages éphémères
  entre membres. Le serveur peut redémarrer avec une autre taille de tas. (#258, #259, #260, #262)
- La console [signale une nouvelle version](reference/configuration.fr.md#nouvelle-version-disponible) de Legio dans un
  terminal interactif, avec une requête par jour au plus. `LEGIO_UPDATE_CHECK=false` coupe cette vérification. Sur un
  serveur, elle est désactivée par défaut.
- La version au pied du menu de la console web ouvre la page
  [À propos](reference/observability.fr.md#console-web) : édition, date de construction, Java, système et cluster, à
  copier en un clic.
- L’option `--log-operations` du serveur écrit les accès HTTP et JDBC et les demandes de calcul
  dans un [journal local](guides/audit.fr.md). Elle est désactivée par défaut.

### Workflows durables

- **Fichiers YAML.** Le nouveau module `legio-workflow-yaml` lit un workflow décrit dans un fichier, sans code Java :
  lire un CSV, filtrer, totaliser, écrire. Une faute est signalée avec sa ligne et son étape avant tout calcul. (#241)
- **Colonnes dans un fichier YAML.** Sept étapes de plus : `Select`, `Drop`, `Rename`, `Apply` pour calculer, `Cast` pour
  convertir, `Fill` pour remplacer les valeurs nulles et `Distinct` pour retirer les doublons. (#241)
- **Croisements dans un fichier YAML.** `Join` croise deux étapes, `Lookup` complète des lignes avec une petite table et
  `Union` réunit plusieurs étapes. (#241)
- **Parquet dans un fichier YAML.** `ParquetReader` et `ParquetWriter` lisent et écrivent des fichiers Parquet. (#241)
- **Bases de données dans un fichier YAML.** `JdbcReader` et `JdbcWriter` lisent et remplissent une table. Le fichier ne
  donne que le nom de la base : l’adresse et le mot de passe restent sur les membres. (#241)
- **Maps dans un fichier YAML.** `MapReader` lit une copie de la map, faite à la soumission. `MapWriter` range chaque ligne
  sous la valeur d’une colonne. (#241)
- **Contrôles dans un fichier YAML.** `Check` arrête le workflow si une colonne est vide, si une valeur vient deux fois, si
  une condition est fausse ou si le nombre de lignes n’est pas celui attendu. Les étapes suivantes n’ont alors rien
  écrit. (#241)
- **Gros fichiers CSV.** `CsvSource.multiline(false)` lit un fichier de plus de 64 Mio en plusieurs parts, sur plusieurs
  membres. C’est le réglage par défaut du `CsvReader` d’un fichier YAML : mettez `multiline: true` si un champ contient un
  retour à la ligne. (#241)
- **Lancer un fichier YAML.** `legio workflow submit ventes.yaml day=2026-12-31` lance un fichier sur des `legio-server`,
  sans application Java. `workflow check` signale les fautes et `workflow status` montre chaque étape. Les mêmes actions
  existent par HTTP, avec Nuntius et en Python. Le droit `workflow` les ouvre à un client sans jeton opérateur. (#241)
- **Workflows sur le serveur.** Un `legio-server` avec `LEGIO_CP_VOTERS` mène les workflows, comme il le faisait pour les
  lots. Il contient `legio-workflow` et `legio-workflow-yaml`.
- **Lecture hors du cluster.** Une étape Dataset ou d’export ouvre une `DataSource` par `in.read(…)`. Un composant
  `List<Output<K, V>>` déclare un nombre variable de sorties à lire.
- **Pages Workflows.** Le serveur et la console montrent chaque workflow dans **Workflows** : le graphe, la
  chronologie, les attentes et leurs causes, les tentatives de chaque étape, la comparaison de deux workflows et le déroulé
  pas à pas des faits enregistrés. (#14)
- **Le fichier dans la page Workflows.** La page range les exécutions sous leur fichier YAML et montre ce fichier, avec ses
  valeurs et la durée de chaque étape en face. L’exploitation lit donc le fichier et ses paramètres : n’y mettez aucun mot
  de passe. (#281)
- **Historique.** `workflows.history(id)` et `GET /api/observatory/workflows` rendent les faits datés d’une exécution. Ils
  survivent à l’arrêt de tous les membres. Un workflow de la 0.10.0 reste lisible, sans ses dates.

### Corrections

- **`clear()` sur une map non persistante.** Une sauvegarde retardée pouvait faire revenir une
  entrée après le vidage. Chaque partition conserve désormais une marque pendant `tombstoneTtl`.
- **`putAll` sur une map persistante.** Avec `persistenceSync=always`, `putAll` attendait le disque et les copies à
  chaque entrée. Il les attend maintenant une fois par partition et par envoi. Avec un niveau de cohérence, un `putAll`
  de plus de 5 secondes ne ralentit plus en cours de route. Un workflow dont deux étapes lisent la même sortie n’est
  plus ralenti par son enregistrement. (#276)
- **Reprise d’un workflow par erreur.** Le membre qui venait d’accepter ou d’annuler un workflow pouvait le reprendre
  aussitôt, comme après un redémarrage. La première étape comptait alors un essai de trop, et l’historique montrait une
  reprise qui n’avait pas eu lieu. Le résultat restait juste. (#50)
- **Remplacer un résultat sans le perdre.** Avec `overwrite`, CSV et Parquet gardent les anciens fichiers jusqu’à ce que
  les nouveaux soient tous écrits. Un job qui échoue avant ne change plus rien au répertoire.
- **Source en très nombreuses parts.** Un job échouait quand une source, ou un mélange, comptait plus de parts que le
  cluster n’a de partitions (271 par défaut) : plus de 271 fichiers CSV ou Parquet dans un dossier, par exemple.
- **Dates anciennes d’une base.** `JdbcSource` rend les dates telles qu’elles sont dans la base : `0001-01-01` ne devient
  plus `0001-01-03`. Les horodatages d’avant 1901 sont corrigés aussi. Si le pilote ne sait pas donner ces valeurs, le
  journal du membre le signale.
- Si une lecture JDBC est annulée pendant la connexion, la tâche peut se terminer sans
  attendre le pilote. Dès son arrivée, la connexion est fermée sans lancer la requête. (#51)
- **Membre démarré seul.** Un membre dont les adresses de départ ne répondaient pas démarrait seul, puis retrouvait
  le cluster et reprenait des partitions vides : environ la moitié des valeurs n’étaient plus lisibles, alors que la
  redondance était annoncée `SAFE`. Les deux côtés échangent maintenant leurs copies avant de servir.
  C’est aussi le cas d’un membre arrêté net puis relancé seul avant que les autres ne l’aient déclaré mort, et d’un
  membre resté figé plus longtemps que le délai de détection : les écritures qu’il a acceptées, ou manquées, pendant
  ce temps restent lisibles de tous. Entre deux clusters de plusieurs membres, une lecture attend cet échange au lieu
  de répondre un court instant que la valeur est absente. (#191)

## 0.10.0

Deuxième bêta publique. Cette version complète les objets distribués, donne les mêmes opérations
à un membre et à un client HTTP, et ajoute les workflows durables. Les API et les formats peuvent
encore évoluer.

### Avant de mettre à jour

- **Arrêtez tous les membres, puis relancez-les en 0.10.0** avec les mêmes répertoires. Les maps persistantes et l’état
  CP s’ouvrent sans conversion. Finissez d’abord les lots durables en cours. La page
  [Passer de la 0.9.0 à la 0.10.0](guides/upgrade-0.10.fr.md) donne les étapes et le retour en arrière.
- **Un cluster ne mélange plus deux versions.** Un membre 0.10.0 qui démarre à côté de membres 0.9.0 s’arrête avec une
  erreur claire, et des membres 0.10.0 refusent un membre 0.9.0. Un `helm upgrade` simple s’arrête donc au premier pod,
  sans perte de données : suivez la page de mise à jour.
- **Clients.** Les clients Java et Python 0.9.0 fonctionnent avec des serveurs 0.10.0. Un client 0.10.0 sur des serveurs
  0.9.0 refuse les nouvelles opérations par une `UnsupportedCapabilityException`, sans rien changer.

### Corrections importantes de la 0.9.0

- **CP, démarrage.** Un membre qui rejoignait plusieurs groupes en même temps pouvait rester bloqué. (#218)
- **CP, redémarrage.** Un membre qui revient sur son disque sous un autre identifiant garde sa place. Un groupe
  pouvait compter deux fois le même disque. (#221)
- **CP, maps.** Une écriture dont la réponse se perdait pouvait, dans de rares cas, être appliquée deux fois.
- **Maps, écriture différée.** Une valeur en attente d’écriture vers le stockage externe pouvait être perdue.
- **CP, arrêt.** Quand un membre s’arrête sans majorité joignable, ses appels CP en cours se terminent tous par une
  erreur. Ils pouvaient rester bloqués.
- **Maps, expirations.** La fin de vie d’une entrée donne toujours son événement `EXPIRED`, même si le primaire change au
  même moment. (#229)
- **Maps, écouteurs.** Un écouteur ou un cache local ne reste plus sourd quand toutes les copies d’une partition ont été
  perdues : il reçoit `onLost`, puis les changements suivants. (#228)
- **Lots durables.** Un lot garde son identifiant d’exécution après l’arrêt de tous les membres, même si un autre membre
  l’a remis en marche pendant sa soumission. (#231)
- **Datasets, JDBC.** `JdbcSink` annule la transaction quelle que soit l’erreur. Avec certains pilotes, une partition
  incomplète pouvait être notée comme écrite. (#224)
- **Datasets, annulation.** Un calcul annulé ou arrêté par son délai ne repart plus. (#203)
- **Topics.** Un abonnement ne relit plus les anciens messages après certaines coupures. (#213)

### Un même contrat sur un membre et par HTTP

- `Legio` et `LegioMap` décrivent les opérations communes. Le même code Java fonctionne sur un membre, un membre
  lite et un client Nuntius. Le client Python propose les mêmes opérations.
- `Legio.capabilities()` indique ce que le serveur sait faire. Un serveur trop ancien donne une
  `UnsupportedCapabilityException`, jamais une réponse fausse.
- Files, ensembles, topics et maps CP ont des vues typées par un `Codec`.

### Maps

- **Écouteurs.** `addEntryListener` accepte une clé ou un prédicat, évalué sur le membre primaire. `onLost` annonce ce
  qui n’a pas pu être livré.
- **Durées de vie.** `setTtl` change la durée de vie sans renvoyer la valeur. `put`, `putIfAbsent`, `set` et
  `putChecked` acceptent une durée de vie et une inactivité propres à l’entrée.
- **Prédicats.** `removeAll(predicate)` et `executeOnEntries(processor, predicate)` agissent sur les entrées qui le
  vérifient au moment du changement.
- **Stockage externe.** `evict`, `evictAll`, `putTransient`, `flush` et `loadAll(clés)`.
- **Sans attendre.** `getAsync`, `putAsync`, `setAsync`, `removeAsync`, `deleteAsync` et `putAllAsync`.
- **Vue locale.** Le module `legio-query-cache` garde dans l’application les entrées qui vérifient un prédicat et
  les tient à jour.
- **Maps répliquées.** Une durée de vie par entrée, avec la même échéance sur tous les membres.

### Collections et topics

- `multiMap` associe plusieurs valeurs distinctes à une clé.
- `ringBuffer` garde les derniers éléments d’un flux et les relit par numéro de séquence.
- `list` : une liste ordonnée avec doublons, lue et modifiée par indice, jusqu’à 10 000 éléments et 1 Mio.
- Topics : `addMessageListener`, `publishAsync`, `publishAllAsync` et `publishAll`.
- Écouteurs des maps répliquées, des files et des ensembles.
- Files : `addAll`, `drainTo` et `clear` travaillent par lots. Si la réponse de `drainTo` se perd, jusqu’à 128 éléments
  peuvent avoir quitté la file. Demandez un maximum plus petit pour limiter cette perte.
- Files : `offer` avec attente. Ensembles : `contains` et `size`.

### Coordination (CP)

- **Verrous.** `lockInterruptibly`, `isLockedByCurrentThread`, `getLockCount` et `getFence`.
- **Sémaphores.** `increasePermits`, `reducePermits` et `drainPermits`.
- **Compteurs.** `CpAtomicLong` a les opérations atomiques complètes, les changements par fonction et les variantes
  asynchrones. Un changement sans réponse lève `UnknownOutcomeException`.
- **Référence atomique.** `atomicReference` garde une valeur typée partagée.
- **Compte à rebours.** `countDownLatch` fait attendre plusieurs membres ou clients la fin d’un nombre donné de tâches.
- **Maps CP.** `putIfAbsent`, `set` et `delete`.
- Compteurs CRDT : arithmétique complète, et `session()` pour relire ses propres changements.

### Workflows durables

- Le nouveau module `legio-workflow` enchaîne des étapes Batch et Dataset, avec des branches parallèles. Un workflow
  reprend après la perte d’un membre ou l’arrêt de tous, sans recalculer les étapes finies.
- Une étape d’export écrit un résultat dans une base ou des fichiers, une seule fois même après un arrêt complet.
  Les identifiants de la destination restent sur les membres.
- `forget` efface un workflow terminé et ce que ses étapes ont laissé.
- `dataset.write(identifiant, sink)` relance un export après un arrêt sans doublon, en CSV, Parquet et JDBC.

### Tâches

- `schedule` accepte une exécution après un délai, à fréquence fixe ou avec un délai après chaque fin. `runs` donne les
  dix dernières exécutions, et `cancel` arrête une planification.
- `ClusterExecutor.submitToMembers` choisit les membres par liste ou par attributs.

### Exploitation

- `GET /metrics` nomme le membre mesuré et donne les ressources de la JVM. Un client peut recevoir ce seul droit
  (`nom:jeton:metrics` dans `LEGIO_HTTP_CLIENTS`).
- Chart Helm : `legio.ui: false` coupe la console web des pods. L’API HTTP et `/metrics` restent.
- `legio.objects()` liste les objets distribués, les mesure et les détruit, sur un membre, par Nuntius et en Python. Une
  destruction est définitive : une copie isolée moins longtemps que `tombstoneTtl` ne ramène pas l’ancien contenu.

## 0.9.0

Première bêta publique de Legio, une grille de données et de calcul distribuée pour la JVM.
Les API et les formats de stockage et d’échange peuvent encore évoluer. Utilisez la même
version pour les membres du cluster, les clients et la console.

### Essayer Legio

- **Java.** Avec le JDK 25, ajoutez `io.fginc.legio:legio:0.9.0` pour rejoindre le cluster.
  Pour accéder au serveur par HTTP depuis Java 17 ou plus récent, utilisez
  `io.fginc.legio:legio-nuntius:0.9.0`. Les modules sont disponibles sur le
  [dépôt Maven public](https://maven.getlegio.dev/io/fginc/legio/legio-nuntius/maven-metadata.xml) et sur GitHub Packages.
- **Serveur et console.** Les images `ghcr.io/fg1nc/legio:0.9.0` et
  `ghcr.io/fg1nc/legio-console:0.9.0` ciblent Linux amd64 et arm64. Le chart Helm
  permet de déployer le serveur sur Kubernetes.
- **Archives.** Les fichiers de la version comprennent la CLI native, les distributions
  du serveur et de la console, le client Python `legio_client-0.9.0` et le chart Helm.
  Vérifiez les fichiers avec `SHA256SUMS`. Le fichier `SOURCE` indique le tag et le commit.

### Données et calcul

- **Maps distribuées.** Legio répartit les partitions entre les membres et réplique les entrées.
  Lorsque la topologie est déclarée, le placement tient compte des hôtes, des racks et des zones.
  La persistance facultative permet de reprendre les données après un arrêt complet.
- **Reprise.** Si toutes les copies d’une partition persistante manquent au redémarrage,
  le cluster refuse les accès à cette partition jusqu’au retour d’une copie ou à
  l’acceptation explicite de la perte. Après une longue pause, un membre suspend les
  écritures pendant `callTimeout`. Ce délai vaut 5 s par défaut et doit atteindre au moins 1 ms.
- **JCache.** Le gestionnaire réserve le nom pendant `destroyCache`. Si une écriture de
  chargement reste engagée à la fin du délai de fermeture, `destroyCache` lève une
  `CacheException` sans vider la map. Attendez la fin de l’écriture avant de réessayer.
- **Partage du cluster.** Les applications peuvent répartir les créneaux de calcul par priorité
  et par quota. Ces quotas s’adressent à des applications de confiance. `SubmissionQueue`
  permet de différer les tâches et de limiter le débit de soumission.
- **Lots et simulations.** Les membres libres peuvent reprendre les plages disponibles.
  `PhaseBarrier` attend les contributions distinctes. `SimulationSeed` dérive les graines
  par indice et `BatchReduction` rassemble les résultats dans l’ordre des indices.
  La spéculation est désactivée par défaut. Réservez `Datasets.forPureFunctions()` aux
  traitements déterministes sans effet externe.
- **Suivi des calculs.** Chaque exécution de `ClusterJobs` garde son UUID lors des reprises.
  Les extensions peuvent suivre ses événements avec `ServerExtension.executionAudit()`.
  En cas d’échec, `ClusterJobs.result` lève une `JobFailedException`, la route HTTP
  `result` répond 409 et `legio job result` renvoie le code de sortie 6.
