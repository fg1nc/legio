# Journal des versions

Les versions 1.0 à 1.6.0 datent d’avant l’ouverture de ce dépôt. Elles n’y sont pas téléchargeables.
Leurs notes expliquent d’où viennent les formats, les API et les limites actuels.

## 1.7.0-RC3

### Changements depuis la RC2

- **Migration depuis la RC2.** Vérifiez les configurations qui fixent `callTimeout` à moins
  de 1 ms. Le démarrage refuse désormais ces valeurs. La valeur par défaut reste de 5 s.
  Entre 1 et 10 ms, la surveillance des pauses adapte sa fréquence pour éviter de bloquer
  les écritures en continu. Après une pause, le membre vérifie de nouveau qu’il peut écrire
  ou exécuter un `clear` une fois le verrou de partition acquis.
- **JCache.** Pendant `destroyCache`, le gestionnaire réserve le nom du cache. Un `loadAll`
  tardif ne peut plus remplir le cache recréé. Si une écriture du chargement reste en cours
  à la fin du délai de fermeture, `destroyCache` lève une `CacheException` sans vider la map.
  Attendez la fin de l’écriture puis relancez `destroyCache` avant de réutiliser le nom.
- **Calcul.** `SubmissionQueue` libère la place d’une tâche annulée avant d’appeler ses
  continuations. Un délai extrême ne bloque plus les tâches à échéance proche. Pour vérifier
  les capacités d’un exécutant précis, le membre consulte directement sa génération dans
  l’annuaire du cluster.
- **Résultat d’un calcul.** Pour un job en échec, `ClusterJobs.result` lève désormais
  `JobFailedException`, une sous-classe de `LegioException`. La réponse HTTP 409 conserve
  l’erreur de cette exécution même si un autre job reprend son nom.
- **Banc d’essai en charge.** Le banc limite les relectures finales à 32 requêtes simultanées,
  reconnaît les réponses 200 et 201 de `map.set` et demande une coupure brutale à Hyper-V
  pour le scénario `vm-crash`.
- **Livraison.** Les images du serveur et de la console ciblent Linux amd64 et arm64.
  Le fichier `SOURCE` indique le tag et le commit. L’attestation GitHub couvre les fichiers
  joints à la version, y compris `SOURCE` et le manifeste `SHA256SUMS`.

### Autres changements de la 1.7.0

- **Migration depuis la RC1.** Les messages de calcul de la 1.7.0-RC1 sont incompatibles
  avec ceux des RC2 et RC3. Terminez les calculs et les lots durables avant la mise à jour.
  Sauvegardez les données à conserver, car un arrêt complet perd les données en mémoire.
  Arrêtez tous les membres RC1 avant de démarrer ceux de la RC3. Si vous passez directement
  de la 1.6.2 à la RC3, les requêtes de calcul ordinaires restent compatibles. Attendez la mise à niveau de tous
  les exécutants avant de compter sur les [quotas par application](legio-compute/README.md).
- **Partage du cluster.** Chaque membre répartit ses créneaux entre les jobs en attente.
  Les appels simples d’un même soumetteur partagent un tour. Avec `ComputeScheduling.POLICY`,
  on peut regrouper les membres soumetteurs par application, plafonner les créneaux sur
  chaque exécutant et relever progressivement la priorité des applications en attente.
  Les sous-tâches soumises depuis le fil de la tâche conservent le quota du soumetteur initial.
  Depuis un autre fil, elles comptent pour le membre qui exécute la tâche, sauf si l’on passe
  `PaidCompute.payer()` à `PaidCompute.submit(...)` ; ces quotas partagent les créneaux entre
  applications de confiance sans les isoler. Pour libérer le créneau pendant l’attente,
  appelez `get()` ou `join()` sur chaque future. Avec `CompletableFuture.allOf`,
  une tâche qui occupe le dernier créneau peut bloquer ses propres sous-tâches.
  Côté soumission, [`SubmissionQueue`](legio-compute/README.md) accepte un délai minimal,
  une priorité et une limite de débit par file. La file reste en mémoire.
- **Lots.** Une indication de placement permet de calculer les plages près de leurs données.
  Un membre libre peut reprendre des indices encore disponibles. Les résultats restent ordonnés.
  [`BatchCursor.estimatedRemaining()`](legio-batch/README.md) estime le temps de lecture restant,
  hors pauses, d’après le débit des indices livrés, quelle que soit la taille des pages.
  Une `PhaseBarrier` attend tous les indices distincts et signale les échecs.
- **Simulations.** `SimulationSeed` dérive les tirages de la graine globale et de l’indice absolu.
  `BatchReduction.fold` agrège dans l’ordre des indices. Pour additionner des valeurs finies
  de type `double` sans arrondi intermédiaire, utilisez `BatchReduction.sum`. Cette précision
  supplémentaire augmente le coût de calcul.
- **Migration Dataset.** Les jobs existants ne déclenchent plus de copie spéculative par défaut.
  Mettez les coordinateurs à niveau avant d’utiliser `Datasets.forPureFunctions()`. Réservez
  cette déclaration aux traitements déterministes et sans effet externe, sources comprises.
  Le plafond de copies simultanées par tour, `LEGIO_DATASET_MAX_SPECULATIVE_COPIES`, vaut
  par défaut `LEGIO_TASK_CONCURRENCY`. La valeur zéro désactive les copies.
- **Calcul distribué.** Chaque exécution finie de `ClusterJobs` dispose d’un UUID stable pendant
  les reprises. Un lot durable repris après l’arrêt de tous les membres garde son UUID, sans
  second événement `submitted`. Les extensions peuvent suivre la soumission et l’issue du calcul avec
  `ServerExtension.executionAudit()`. Voir le [guide du calcul](docs/guides/calcul.md).
- **Résultat d’un calcul en échec.** La route HTTP `result` répond 409 avec l’erreur du calcul
  au lieu de 503. `legio job result` écrit cette erreur et sort avec le nouveau code 6, aussi
  pour un calcul annulé, au lieu du code 3 réservé aux pannes du serveur.
- **Détection des pannes.** Lorsqu’un serveur sollicité s’arrête brutalement et que sa
  machine refuse les connexions, les autres membres peuvent détecter son arrêt en une
  seconde environ. Une machine silencieuse reste soumise au délai de suspicion habituel.
  Un membre qui continue d’écrire aux autres alors qu’ils ne peuvent pas le joindre (pare-feu
  qui rejette dans un seul sens) n’est plus retiré en boucle : dès son premier message, il garde
  le délai de suspicion et peut réfuter.
- **Membre figé puis réveillé.** Une écriture restée en attente sur un primaire figé, déclaré mort
  entre-temps, ne remplace plus à son réveil une écriture plus récente confirmée par le nouveau
  primaire, et n’apparaît plus après coup quand son appelant a reçu une erreur. Cela vaut aussi
  pour une écriture ou un `clear` reçus par le membre figé lui-même : un membre arrêté au moins
  `callTimeout` refuse les écritures pendant `callTimeout` après son réveil.
- **Banc de comparaison.** Après chaque essai, le banc libère le port des serveurs figés.
  Le rapport présente la moyenne des durées observées sur plusieurs essais. Si le trafic
  ne revient pas au seuil attendu, le temps retenu couvre toute la période d’observation
  après la panne.
- **JCache.** `close` et `destroyCache` arrêtent les `loadAll` encore en cours. Avant de fermer
  le chargeur, ils attendent jusqu’à dix secondes la réponse d’un appel déjà commencé. Un chargeur
  fermé n’est plus rappelé, et un cache détruit ne reçoit plus d’entrées d’un chargement en retard.

## 1.6.2

- **Serveur.** Les extensions peuvent recevoir les décisions HTTP sur les accès aux données et les
  calculs via `ServerExtension.operationAudit()`. Ce point d’extension facultatif est désactivé par
  défaut. Le journal d’administration existant ne reçoit aucun trafic supplémentaire. Pour un calcul,
  la décision décrit la réponse HTTP à la demande, sans garantir la fin du traitement distribué.
- **Observatory.** La console et le serveur peuvent charger des vues locales de confiance avec
  `LEGIO_OBSERVATORY_VIEWS`. Aucune vue supplémentaire n’est activée par défaut.
  Consultez le [guide des vues locales](https://github.com/fg1nc/legio/blob/v1.6.2/docs/guides/observatory-views.md).

## 1.6.1

Première version publiée sous licence [Apache 2.0](LICENSE). Ses fonctions sont celles de la 1.6.0, avec un
changement dans l’audit et une correction au redémarrage.

- **Nouveau nom.** Le groupe Maven et les paquets Java s’appellent `io.fginc.legio` au lieu de `io.legio`. Depuis une
  version précédente, changez vos dépendances et vos `import`, puis recompilez.
- **Téléchargement.** Les modules sont dans [GitHub Packages](README.md#dépendance-gradle-et-publication), qui demande
  un compte GitHub et un jeton de lecture. L’image Docker s’appelle `ghcr.io/fg1nc/legio`.
- **Cluster neuf.** Ne mélangez pas des membres 1.6.1 avec des membres plus anciens. La reprise de leurs fichiers de
  données n’a pas été essayée.
- **Audit avant la réponse.** Une demande d’administration est transmise aux extensions d’audit avant que l’appelant
  reçoive sa réponse. Une extension qui l’écrit sur disque ne perd donc plus une demande confirmée si le serveur est
  tué. Une [extension d’audit](legio-server/README.md#extensions) fait attendre l’appelant : limitez sa durée.
- **Arrêt juste après le premier démarrage.** Un cluster tué en entier peu après son premier démarrage pouvait, au
  retour, déclarer perdues des données intactes et les refuser. Il les sert maintenant.

## 1.6.0

### Lots durables

- **Code et entrées figés.** `DurableBatches` de
  [legio-batch](legio-batch/README.md#figer-le-code-et-les-entrées) copie sur disque les JAR et les
  maps d’un lot avant de l’accepter. Modifier la map source ou déployer une autre version du code ne
  change plus le calcul. Un membre qui perdrait ces données au redémarrage fait refuser le lot.
- **Objets vérifiés.** Un JAR ou une copie absent ou altéré arrête le lot et son nom figure dans l’erreur.
  Aucune autre version ne le remplace.
- **Versions tenues.** Un lot accepté ne continue pas avec une autre version de Legio ou une autre
  version majeure de Java. Terminez les lots durables avant une mise à jour.
- **Machines déclarées.** Chaque membre de données et chaque votant déclare la sienne avec `topology` ou
  `LEGIO_HOST`. Deux votants sur la même machine font refuser le lot.
- **Segments confirmés.** Un segment de résultats est écrit d’un seul bloc et n’est publié qu’une fois sur
  le disque de deux membres. Il attend tant qu’une copie manque. Deux coordinateurs simultanés ne peuvent
  pas publier deux fois le même indice.
- **Segments vérifiés.** Leurs empreintes forment une chaîne dont le registre garde la tête. Un segment
  altéré arrête le lot avant d’atteindre la sortie.
- **Membre affaibli.** Si un membre redémarre sans écriture disque pendant un lot, plus rien n’est publié
  et l’erreur le nomme.
- **Lancement sans application Java.** [`legio batch freeze` et `legio batch submit`](legio-cli/README.md#lancer-un-lot-durable)
  envoient les JAR, les paramètres et les copies à trois `legio-server` qui ne connaissent pas votre code.
  HTTP, Nuntius et le client Python font de même. La démonstration `durable-command` tue les trois
  serveurs en plein calcul.
- **Reprise automatique.** Après l’arrêt de tous les membres, les lots repartent seuls après leur dernier
  segment validé. Une pause, une annulation ou un retrait survit aussi à l’arrêt.
- **Restauration sur des machines vierges.** Une sauvegarde des maps suffit. `restoreMaps` puis
  `DurableBatches.recover()` relancent les lots inachevés. Un lot en cours attend pendant la sauvegarde au lieu d’échouer.
- **Nettoyage.** `forget` efface un lot terminé et ses pages. `clean` efface le code et les copies que plus
  aucun lot n’utilise. Les résultats restent.
- **Avancement et risque.** L’onglet **Calculs → Lots** de la console et `legio batch status` séparent ce qui est
  enregistré sur deux disques de ce qu’un arrêt ferait recalculer, avec les indices en échec et recalculés. Ils disent
  aussi [combien de pannes les lots supportent encore](legio-batch/README.md#suivre-un-lot-et-mesurer-le-risque).
  `legio batch status --json` change de forme pour un lot durable.
- **Alertes.** Les métriques `legio_batch_…` et `legio_voters_absent` préviennent quand les lots n’ont plus de marge ou
  qu’un lot n’enregistre plus rien. [Deux règles Prometheus](docs/guides/metriques-grafana.md#surveiller-les-lots-durables)
  sont prêtes à copier. Aucune métrique ne porte le nom d’un lot.
- **Copies en retard.** Un lot repris pendant que les copies se reconstituent attend leur retour pour relire son
  code et ses entrées. Il s’arrêtait définitivement en `FAILED`. Figer un JAR ou une map attend jusqu’à dix secondes
  une copie qui manque avant de rendre l’erreur.
- **Membre de calcul perdu.** Un lot coordonné ou durable recalcule la plage en cours au lieu d’échouer. Il s’arrête
  après dix tentatives de suite sans nouveau segment. Un travail détaché dont l’étape échoue pendant la
  maintenance de son membre recommence sur un autre.

### Maps persistantes

- **Machine vide au redémarrage.** Après un arrêt de tout le cluster, une machine au disque vide démarrée avec
  les autres ne masque plus leurs données. Des lectures pouvaient rendre `null` et un `putIfAbsent` écraser une
  écriture confirmée. Elle attend maintenant que les autres aient relu leurs disques, et en reçoit les copies.
  Voir [Machine remplacée](README.md#maps-persistantes).
- **Partitions perdues refusées partout.** Après un arrêt de tout le cluster, les partitions que seuls des membres
  absents ou remplacés détenaient pouvaient être servies vides sans avertissement. Tous les membres les refusent
  maintenant, même après leur propre redémarrage, jusqu’au retour d’un détenteur ou à l’accord d’un opérateur.
- **Appel interrompu pendant une écriture.** Interrompre un appel au moment où il écrivait sur le disque, comme le
  fait la pause d’un lot, pouvait passer pour une panne de disque. Le membre refusait alors toute écriture
  persistante jusqu’à son redémarrage. Une interruption n’atteint plus les fichiers.
- **Retour d’un membre absent.** Les partitions perdues redeviennent disponibles seules quand un membre qui les détenait
  revient. Elles restaient signalées perdues, et bloquaient les sauvegardes et la reprise des lots durables. Voir
  [Membres absents](README.md#maps-persistantes).

### Serveur

- **Extensions.** Un module externe peut ajouter à `legio-server` une connexion, une destination pour l’audit
  d’administration ou un service de membre. `LEGIO_EXTENSIONS` nomme celles à démarrer. Une extension absente ou en
  panne n’arrête pas le membre et n’ouvre jamais l’API. Voir [le guide](legio-server/README.md#extensions) et la démo
  `server-extension`.

### Passer de la 1.5 à la 1.6

Alignez les modules Legio sur `1.6.0` et mettez à jour **tous les membres** avant de soumettre un premier lot
durable.

- **Lots existants.** `Batch.run`, `Batch.cursor`, `Batch.detached` et `Batch.coordinated` ne changent pas d’usage.
- **Lots durables.** Ils demandent des votants fixes sur des machines distinctes et déclarées, et des maps
  persistantes. Voir [les prérequis](legio-batch/README.md#figer-le-code-et-les-entrées).
- **Scripts.** Un script qui lit `legio batch status --json` doit accepter la nouvelle forme pour un lot durable.

## 1.5.0

### Lots détachés

Soumettez un lot, quittez le cluster et retrouvez-le depuis une autre JVM autorisée. Le module
[legio-batch](legio-batch/README.md#détacher-un-lot)
conserve une ligne par indice dans une map de votre application, erreurs métier comprises.

- **Soumission.** `Batch.detached` prépare le lot et `ClusterJobs.submitDetached` rend un reçu.
  Répétez la même demande après une réponse perdue pour retrouver ce reçu. Une définition
  différente sous le même identifiant est refusée.
- **Reprise à chaud.** `Batch.coordinated` valide les résultats par segments de 256 indices au plus.
  Si le membre qui exécute le lot disparaît, un autre reprend après le dernier segment validé.
  Sans majorité des votants, aucun nouveau segment n’est validé.
- **Pilotage.** Consultez l’état, lisez jusqu’à 256 résultats par page, mettez en pause, reprenez
  ou annulez depuis Nuntius (`DetachedBatches.on(client)`), HTTP (`/batches/`), le client Python et
  `legio batch`. Chaque commande de contrôle porte la révision lue. Si le lot a changé
  entre-temps, elle est refusée (HTTP 409) et rien ne change.
- **Droits.** Dans `LEGIO_HTTP_CLIENTS`, `batch-read=id` permet la lecture d’un lot et
  `batch-control=id` y ajoute le contrôle. Ces droits n’ouvrent aucune map. Le lot conserve ses
  32 dernières actions avec l’heure et le membre.

### Passer de la 1.4 à la 1.5

Alignez les modules Legio sur `1.5.0` et mettez à jour **tous les membres** avant de soumettre un
premier lot détaché. Un membre en 1.4 ne connaît ni la pause ni l’historique et peut les effacer
en modifiant le même travail. Les travaux détachés acceptés par la 1.4 restent lisibles, sans pause
ni pages de résultats.

- **Lots liés à la session.** Les appels à `run` et `cursor` ne changent pas.
- **Dépendances.** `legio-batch` apporte aussi `legio-operations-api`, `legio-coordination` et
  `legio-raft`. `legio-server` inclut désormais `legio-batch`.
- **Reprise à chaud.** Sur chaque coordinateur possible, activez `service(Batch.COORDINATION)` avec les
  mêmes `cpVoters`. `legio-server` et `legio-console` n’activent pas ce service. Un lot coordonné
  demande donc des membres embarqués dans votre application.
- **Maps du lot.** Prévoyez une map de résultats par lot, et une seconde pour les segments d’un lot
  coordonné, sans éviction ni expiration. L’application les nettoie après usage.

### Limites

Aucune reprise n’est garantie après l’arrêt de tout le cluster. Une pause ou un départ de membre peut rejouer des
indices, la fonction doit donc être déterministe et sans effet de bord. Les pages distantes montrent
les valeurs sous forme de texte.

### Démos

Lancez un `main()` de `legio-examples` depuis IntelliJ sans modifier sa configuration.

## 1.4.0

### Calcul par lots en Java

Le module facultatif [legio-batch](legio-batch/README.md)
distribue une fonction sur les indices d’une plage `[début, fin)`. Le client reçoit les
résultats dans l’ordre des indices. Une exception métier produit une erreur à son indice
et laisse les autres calculs continuer.

- **Répartition.** Choisissez des paquets fixes ou laissez chaque membre adapter leur taille
  au temps de calcul et au volume des réponses. Le mode adaptatif écarte temporairement
  les membres dont tous les créneaux sont occupés.
- **Mémoire.** `Batch.Credits` limite le nombre de paquets et le volume des charges utiles
  en vol. `Batch.cursor` livre les résultats par pages et conserve les crédits des paquets
  partiellement lus. Fermez le curseur pour arrêter la lecture et annuler le travail restant.
- **Suivi.** Dans la vue Tâches d’Observatory, retrouvez le lot avec `cursor.jobId()`.
  Chaque membre indique les indices traités, le débit moyen pendant le calcul et les erreurs
  par index. Le curseur compte séparément les résultats et les erreurs déjà lus.
- **Exemple.** Lancez `./gradlew demo -Pdemo=batch-monte-carlo` pour comparer un million
  de points lus par pages de 1 000 au calcul séquentiel sur les mêmes indices.

### Passer de la 1.3 à la 1.4

Pour utiliser les lots, installez `legio-batch` sur l’appelant et les
exécuteurs. Alignez les modules Legio sur `1.4.0`, activez `ClusterExecutor.SERVICE`
et rendez la fonction et ses captures disponibles et autorisées sur chaque membre.

Le lot reste lié à la session. En mode adaptatif, la perte d’un exécuteur ou une réponse
dépassant le crédit réservé interrompt le lot. La fermeture du client ne permet pas de
reprendre le curseur dans une autre JVM.

## 1.3.0

### Passer de la 1.2 à la 1.3

**Préparez la migration avant de remplacer les membres.** Files, les collections distribuées,
le registre des moteurs Raft et les registres des calculs et des applications changent de format.
Pour ces usages, prévoyez un cluster neuf avec des répertoires vierges. Conservez les données
d’origine et vérifiez leur reprise avant la bascule. Redéployez les applications. Les archives
de sauvegarde des maps persistantes restent lisibles.

Pour un membre embarqué, [vérifiez les modules nécessaires](docs/guides/modules.md#application-java),
alignez leurs versions sur `1.3.0` et recompilez les applications. Les sections ci-dessous
détaillent les changements d’imports et les interfaces concernées.

### Nouveautés principales

- **Exploitation.** La console regroupe les logs des membres et suit les calculs détachés.
  L’export OTLP relie logs, métriques et traces.
- **Disponibilité.** Le renouvellement des certificats TLS se fait sans redémarrage.
  L’arrêt propre laisse les écritures reçues se terminer.
- **Analyse.** SQL Studio interroge notamment Parquet et JDBC et compare les stratégies
  de jointure. Les connecteurs CSV, Parquet et JDBC évoluent avec les filtres de datasets.

### Logs des membres

Dans `legio-console --ui`, la page Logs regroupe les lignes des serveurs de confiance.
Avec `LEGIO_LOG_DIR`, chaque serveur conserve aussi un historique local borné consultable
par `log tail --history`. Les fichiers sont désactivés par défaut. Le tampon et les fichiers
regroupent les avertissements répétés.

### Version des programmes

`legio-server`, `legio-console` et `legio` affichent avec `--version` la bannière, la date de build, le type
d’exécution (JVM ou exécutable natif) et le système. La première ligne reste `<programme> <version>`. Un script
qui comparait toute la sortie doit lire cette seule ligne.

### Persistance et blocs de fichiers en mode embarqué

Pour les maps persistantes et les blocs de fichiers sur disque, ajoutez
[`legio-persistence`](legio-persistence/README.md) sur chaque membre de données concerné.
Les journaux, instantanés et blocs existants gardent leur format. Le serveur
et la console embarquent le module.

Installez `legio-crypto` avant tout appel aux fabriques de `KeyProvider` et
`legio-nearcache` avant de construire ou de lire les réglages du cache.
Les appels des applications restent identiques. Les implémentations personnalisées
de `NearCacheProvider` doivent fournir `defaults()` et être recompilées.

### Requêtes Java sur les maps et index

Pour les requêtes distribuées et les index, installez [`legio-query`](legio-query/README.md)
sur les appelants et sur chaque primaire potentiel. Le serveur et la console
l’incluent. Les parcours simples et les opérations sur clé restent dans le cœur.

Remplacez `import io.fginc.legio.Predicates;` par `import io.fginc.legio.query.Predicates;` et
`import io.fginc.legio.Aggregators;` par `import io.fginc.legio.query.Aggregators;`. Recompilez
les consommateurs. Les signatures de `LegioMap` sont conservées. Pour le premier
démarrage, utilisez la même version partout, car les classes sérialisées ont changé.
Voir le [premier exemple](legio-query/README.md#première-requête).

### Logs dans Grafana

`legio-server` peut envoyer ses logs par OTLP, vers Loki ou un collecteur OpenTelemetry. L’image Docker contient
le nouveau module [`legio-otlp`](legio-otlp/README.md). Il reste inactif tant que `OTEL_EXPORTER_OTLP_ENDPOINT`
n’est pas définie. Voir [Lire les logs dans Grafana](docs/guides/logs-grafana.md).

### Métriques par OTLP

Le même module envoie les mesures de `/metrics`, sous les mêmes noms, avec `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` ou
`OTEL_METRICS_EXPORTER=otlp`. `/metrics` et JMX ne changent pas. En Java, `NodeMetrics.measures()` donne ces mesures.
Voir [Suivre les métriques dans Grafana](docs/guides/metriques-grafana.md).

### Traces par OTLP

Avec `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` ou `OTEL_TRACES_EXPORTER=otlp`, `legio-server` envoie un span par opération de
map, pour une opération sur cent par défaut. Une requête HTTP avec `traceparent` rattache les siennes à la trace de
l’appelant. Les logs, métriques et traces portent aussi la version. `docker/observability.yaml` démarre Grafana, Loki,
Prometheus et Tempo avec un tableau de bord. Voir [Suivre les traces dans Grafana](docs/guides/traces-grafana.md).

### Structures CP et registre des moteurs

Les structures de `node.cp()` et les sessions de coordination sont fournies par
[`legio-cp`](legio-cp/README.md). En mode embarqué, ajoutez le module aux membres
appelants, aux votants et à leurs remplaçants potentiels. Le serveur et la console
l’incluent. Les types des poignées Java deviennent abstraits. Les appels existants
à `lock`, `semaphore`, `atomicLong`, `map` et `openSession` gardent leur signature.

Sur un membre configuré avec `cpVoters` ou `cpMemberCount` positif, installez
[`legio-raft`](legio-raft/README.md). Les modules `legio-cp` et `legio-coordination`
l’apportent automatiquement à l’exécution. Un votant de stockage peut ainsi
répliquer le registre sans charger les structures CP ni les moteurs.

Le journal et les instantanés du groupe `legio.engines` utilisent un nouveau
format. Utilisez un cluster neuf, sans réutiliser d’anciens répertoires Raft.

### Stockage et sauvegardes

Pour un membre embarqué, installez [`legio-backup`](legio-backup/README.md)
sur celui qui appelle `backupMaps` ou `restoreMaps`. Les archives existantes
des maps persistantes restent lisibles. Le serveur et la console incluent le module.

**Cluster neuf pour Files.** Les arbres utilisent désormais `__legio.binary:files`
et le rôle de stockage `@blocks`. Les anciens noms de maps et volumes de blocs
ne sont pas migrés. Démarrez tous les membres sur la même version avec des
répertoires de données vierges.

### Collections distribuées

Pour les maps répliquées intégralement, compteurs, ensembles, files ou topics,
installez [`legio-collections`](legio-collections/README.md) sur tous les membres,
y compris pour les connecteurs de flux sur topics. Le serveur et la console
embarquent le module. Une map partitionnée ordinaire ne le requiert pas.

Recompilez les applications Java qui utilisent `CrdtCounter`, `ReplicatedMap`
ou `ReliableTopic`. Les appels sur `LegioNode` restent les mêmes. Démarrez
un cluster neuf avec une seule version des modules. Les formats des échanges,
les noms des maps de stockage et les curseurs changent, sans migration automatique.

### Calcul des membres embarqués

Recompilez les applications Java qui utilisent `ClusterExecutor` ou `ClusterJobs`,
désormais des interfaces. Pour les intégrations de moteurs, `io.fginc.legio.engine.Compute`
ne conserve que l’exécution locale, la soumission à un membre et l’attente.
Le runtime Java des tâches devient interne au module de calcul. Installez [`legio-compute`](legio-compute/README.md) pour
les requêtes portables et les applications déployées. Remplacez
`ApplicationArchive.deploy(node, id, input)` par `node.applications().deployArchive(id, input)`.
Activez `ClusterExecutor.SERVICE` pour les tâches et les jobs, directement ou via Dataset.

Démarrez un cluster neuf et redéployez les applications. Les registres des jobs
et des applications utilisent de nouveaux noms et types de données internes.
Cette version ne migre pas les anciens registres et ne prend pas en charge
une mise à jour progressive entre ces deux formats.

### Rendus de commandes

Les classes `MapLines` et `ServiceLines` quittent `io.fginc.legio.api.protocol` et rejoignent
`ComputeLines` dans `io.fginc.legio.operations`. Mettez à jour les imports et recompilez avec
`legio-operations-api` et [`legio-render`](legio-render/README.md) à l’exécution.

Les membres embarqués utilisent [`legio-reports`](legio-reports/README.md) pour la bannière,
le tableau du cluster et les descriptions de valeurs. Installez [`legio-metrics`](legio-metrics/README.md)
sur les membres dont vous souhaitez consulter les mesures JVM. Le serveur et la console
incluent ces fournisseurs.

### Chiffrement, cache local et membres administrés

Les applications Java embarquées doivent ajouter à l’exécution les modules correspondant à leur configuration.
Utilisez [`legio-crypto`](legio-crypto/README.md) pour le chiffrement applicatif, [`legio-nearcache`](legio-nearcache/README.md)
pour le cache local et [`legio-trust`](legio-trust/README.md) pour les membres administrés. Le serveur et la console
incluent les trois modules. Les formats stockés et le TLS du transport restent inchangés.

### Client Micronaut retiré

`legio-nuntius-micronaut` a été retiré. Dans une application Micronaut, utilisez
[`legio-nuntius`](legio-nuntius/README.md) et déclarez vous-même le client, avec `Nuntius.connect(uri, token)`.

### SQL sur les datasets

- **Interroger un fichier Parquet depuis la console.** [SQL Studio](legio-console/README.md#sql-studio), dans
  `legio-console --ui`, charge un fichier Parquet du poste, en lit un dans `legio:/` ou à une URL, puis exécute la requête
  sur le cluster et affiche ses lignes. `legio-server` et la console incluent `legio-sql`. L’éditeur est Monaco,
  celui de VS Code. Avec Calcite et Monaco, la console passe d’environ 7 à 37 Mo.
- **Comparer deux stratégies de jointure depuis la console.** SQL Studio laisse [choisir](legio-console/README.md#comparer-les-jointures)
  entre copier la petite table et redistribuer les deux. Il affiche la stratégie réellement utilisée, la durée et les octets
  échangés de chaque exécution. `DatasetDiagnostics.Stage.receivedBytes()` donne les octets reçus d’autres membres.
- **Interroger une base depuis la console.** `legio-console --ui --sql-databases=<fichier>` trouve et propose dans SQL Studio les
  [tables d’une base JDBC](legio-console/README.md#tables-dune-base-de-données). Le pilote JDBC
  se dépose dans un dossier `drivers`, pour la console comme pour `legio-server`.
- **Annuler un job JDBC arrête la requête de la base.** Elle continuait jusqu’à son terme en gardant sa connexion.
- **Interroger une map depuis la console.** `SqlMaps.of(legio).declare("clients", schéma)` déclare les colonnes d’une map de `Row`
  pour tout le cluster. SQL Studio la propose comme une table, à joindre à une autre map ou à un fichier Parquet.
- **Interroger une table en SQL.** Le module facultatif [`legio-sql`](legio-sql/README.md) exécute
  `SELECT … FROM` une table `WHERE …` sur le cluster. Les tables se déclarent avec leur schéma, à partir
  de fichiers Parquet, d’une base JDBC ou d’une map de `Row`. Apache Calcite analyse la requête et Dataset
  l’exécute. Une syntaxe non prise en charge est refusée avant l’exécution.
- **Un résultat porte son schéma.** `query` rend un `SqlDataset` : `schema()` donne le nom et le type de chaque colonne sans
  lancer de job, `rows()` est le `Dataset<Row>` à calculer. Le schéma peut déclarer la table qui reçoit ce résultat.
- **Plan lisible d’une requête.** `SqlDataset.plan()` liste les étapes sans lancer de job : lecture, filtre, jointure,
  regroupement, `HAVING` et colonnes du résultat, avec les noms de la requête. Une lecture sépare les conditions transmises à
  la source des autres ; une jointure donne sa stratégie. Voir le [détail](legio-sql/README.md#plan-dune-requête).
- **Endroit d’une erreur SQL.** `SqlRefusedException.line()` et `column()` situent le problème dans la requête, quand il est connu.
- **Table Parquet sans schéma à écrire.** `withTable(nom, ParquetSource)` lit les colonnes et leurs types dans les fichiers.
  Il refuse et nomme les colonnes sans type SQL ; `ParquetSource.columns(…)` choisit les autres. Voir les
  [règles](legio-sql/README.md#sources).
- **Démo d’un fichier Parquet sur trois nœuds.** [`sql-parquet`](legio-examples/README.md#synthèse-sql-dun-fichier-parquet)
  répartit un fichier entre les nœuds et le résume par ville : `./gradlew demo -Pdemo=sql-parquet`. `legio-demo` contient
  désormais Calcite, soit environ 29 Mo de plus.
- **Fichiers Parquet avec `INT96` ou UUID.** Une telle colonne ne fait plus refuser tout le fichier : `ParquetFile`
  la rend en `byte[]` et la signale par `annotation(colonne)`. SQL Studio lit les autres colonnes et nomme celles qu’il ignore.
- **Fichiers Parquet avec des colonnes imbriquées.** Une liste, une map ou une structure ne fait plus refuser tout le
  fichier : les autres colonnes se lisent, et `ParquetFile.unreadColumns()` nomme celles qui manquent. SQL Studio les
  signale aussi.
- **Types logiques Parquet.** `ParquetFile.annotation(colonne)` signale une heure, un horodatage
  ou un entier non signé, que le lecteur rend sous sa forme brute. `legio-sql` refuse ces colonnes.
- **Joindre.** `JOIN`, `LEFT JOIN`, `RIGHT JOIN` et `FULL JOIN` avec au moins une égalité, entre maps, fichiers
  Parquet et bases JDBC. Voir les [règles et la mémoire utilisée](legio-sql/README.md#jointures).
- **Copier une petite table.** Une table Parquet estimée à 16 Mio au plus est copiée sur chaque membre, et l’autre n’est
  plus redistribuée. `explain()` montre le choix, `withBroadcastLimit(0)` le désactive.
- **Regrouper et agréger.** `GROUP BY`, `HAVING`, `COUNT`, `SUM`, `AVG`, `MIN` et `MAX`. La moyenne d’entiers est un
  décimal, et une somme qui déborde fait échouer le job. Voir les [types des résultats](legio-sql/README.md#agrégats).
  `GROUP BY` accepte aussi une position (`GROUP BY 1`) et un alias du `SELECT`.
- **Lire moins de Parquet.** Une requête ne lit que les colonnes qu’elle utilise. `IS NULL`, `BETWEEN` et les autres
  comparaisons de texte, les zéros en `DOUBLE`, `NOT` et le `WHERE` d’une jointure externe font aussi sauter des groupes de
  lignes. Voir les [conditions transmises](legio-sql/README.md#filtres-appliqués-par-la-source).
- **Lire moins d’une base JDBC.** La base n’envoie que les colonnes utiles à la requête, et reçoit aussi les conditions sur
  les dates.
- **Diviser.** `7 / 2` donne 3 entre entiers, comme dans PostgreSQL. Avec un décimal, le quotient est arrondi à
  [16 décimales ou plus](legio-sql/README.md#division-des-décimaux). Une division par zéro fait échouer le job.

### Commande `legio`

- **L’aide d’une commande détaille ses options.** `legio help put` ou `legio put --help` les liste une par une. La liste
  générale ne les répète plus.
- **Erreurs plus précises.** `legio get m k --ttl 3` répond `--ttl does not apply to get`, et une erreur dans
  `queue poll` ne rappelle que l’usage de `queue poll`. Une option suivie d’une autre option n’est plus prise pour
  sa valeur : `ls --tree --json` est refusé.

### Calculs détachés

- **Suivi dans la console.** L’onglet **Calculs → Détachés** de `legio-console --ui` liste les calculs détachés, les
  planifiés et les services, avec leur état et leurs étapes. Il permet de les annuler ou de les supprimer, et indique les
  membres manquants pendant une coupure réseau.
- **Redémarrage rapide du coordinateur.** Si le membre qui exécutait un job nommé redémarrait sous la même
  identité avant d’être déclaré mort, et que l’inscription du job était passée sur un autre membre, le job
  restait `RUNNING` sans fin. Il est maintenant repris, comme après une panne.
- **Job bloqué après une coupure.** Une ancienne copie de l’inscription pouvait réapparaître au retour et désigner un
  membre qui n’exécutait plus rien. Un job détaché ou non, un cron ou un service restait alors `RUNNING` sans fin.
  Le job et le service repartent maintenant ; le cron reprend à son prochain déclenchement, sans rattraper les autres.
- **Coupure réseau : un seul côté continue.** Le côté qui voit plus de la moitié des membres de données poursuit
  les calculs détachés. L’autre les suspend, avec le nouvel état `SUSPENDED`, puis les reprend au retour du réseau.
  Au retour, un échec ou une ancienne tentative ne remplace plus un succès. [Règle et limites](docs/guides/calcul.md#pendant-une-coupure-réseau).
- **Deux membres de données : une panne suspend.** Le survivant ne distingue pas une panne d’une coupure. Ses calculs
  détachés attendent le retour ou le remplacement de l’autre. Un arrêt propre ne suspend rien. Prévoyez trois membres.

### Maintenance des serveurs sous Windows

- **Maintenance locale rétablie.** Elle était désactivée quand le profil de l’utilisateur appartient au groupe
  Administrateurs. Un dossier `~/.legio-maintenance` créé avec de mauvais droits est réparé au démarrage du serveur.

### Jointures de datasets

- **`broadcastJoin` et `broadcastLeftJoin`.** `grande.broadcastJoin(petite)` copie `petite` sur chaque membre au lieu de
  redistribuer `grande`. Au-delà d’une [limite réglable](README.md#datasets), 16 Mio par
  défaut, l’action échoue ou revient à la jointure ordinaire, au choix. Le plan d’un job qui les utilise n’est pas compris
  par un membre d’une version antérieure.

### Filtres de datasets

- **`Filter.isNull` et `Filter.isNotNull`.** Parquet, CSV et JDBC les appliquent eux-mêmes. **À adapter** : une source
  maison dont le code énumère les formes de `Filter` doit traiter `Filter.IsNull`. Un membre d’une version antérieure ne
  comprend pas ce filtre.
- **Statistiques de texte tronquées.** Une borne Parquet coupée au milieu d’un caractère pouvait faire sauter à tort un
  groupe de lignes lors d’un filtre sur un texte non ASCII. Elle est désormais ignorée.
- **`NaN` et décimaux.** Comparer un `NaN` ou un infini à un `BigDecimal` dans un filtre faisait échouer le job.

### Datasets JDBC

- **`JdbcSource.columns(...)`.** La base n’envoie que les colonnes demandées.
- **Un filtre garde les mêmes lignes partout.** Le résultat ne dépend plus de la collation de la base, de `NaN`, des zéros
  signés ni des espaces ajoutés à un `CHAR` : la base reçoit une condition au moins aussi large, que le membre reteste.
  **À adapter** : sur une colonne insensible à la casse, `Filter.eq("city", "Lyon")` ne garde plus `LYON`. Sur un `CHAR(6)`,
  il faut comparer avec la valeur complétée par des espaces, comme le pilote la rend. L’ordre des textes n’est plus demandé à la base :
  `Filter.lt("city", "M")` lit toutes les lignes. Pour utiliser les règles de la base, écrivez la condition dans
  `JdbcSource.query(...)`. Voir les [conditions transmises](legio-dataset-jdbc/README.md).
- **Noms de colonnes.** Un nom réservé, accentué ou avec des espaces convient à `columns(...)`. Dans un filtre, il faut
  encore un nom simple pour que la base l’applique.

### Dates et décimaux Parquet

- **Le lecteur rend les valeurs, plus leur forme brute.** Une colonne `DATE` donne des `LocalDate`, une colonne
  `DECIMAL` des `BigDecimal` à l’échelle de la colonne. Auparavant, `ParquetSource` et `ParquetFile` donnaient le nombre
  de jours ou l’entier sans virgule. **À adapter** : les conversions écrites à la main et les filtres sur ces
  colonnes, par exemple `Filter.ge("sold", LocalDate.of(2026, 1, 1))`. Un filtre resté en nombre de jours fait échouer
  le job ; un filtre resté en entier sans virgule sur un décimal compare désormais avec la vraie valeur.
- **Colonnes `FIXED_LEN_BYTE_ARRAY`.** Les décimaux de plus de 18 chiffres se lisent. Leurs fichiers étaient refusés.
- **Écrire dates et décimaux.** `ParquetSink` écrit les `LocalDate` en `DATE` et les `BigDecimal` en `DECIMAL`, déclaré
  par `ParquetSchema.optionalDecimal("amount", 18, 2)`. Une valeur qui ne tient pas dans la colonne, ou qu’il faudrait
  arrondir, fait échouer l’écriture. Copier un fichier avec son propre schéma garde désormais ces types. Voir les
  [règles](legio-dataset-parquet/README.md).
- **Garder un résultat SQL.** `sql.query(…).rows().write(ParquetSink.to(…))` l’enregistre en Parquet.

### Connecteur CSV

- **Lecture et écriture par FastCSV.** Les fichiers écrits ne changent pas, sauf une ligne qui commence par `#` :
  son premier champ est mis entre guillemets. L’analyse est environ quatre fois plus rapide sur un fichier de 59 Mo.
  FastCSV (100 Ko) n’a pas de dépendance.
- **Texte après un guillemet fermant refusé.** `"a"b` fait échouer la tâche avec le numéro de ligne. Auparavant, la valeur
  `ab` était lue en silence. **À adapter** : les fichiers mal formés de ce type, par exemple avec une espace entre le
  guillemet et le séparateur.

### Certificats TLS sans redémarrage

- **Remplacer le fichier suffit.** Chaque membre relit ses magasins TLS toutes les minutes et les utilise pour ses
  nouvelles connexions, puis renouvelle les liaisons ouvertes sans perdre de requête. L’API HTTPS de
  `legio-server` suit aussi. `LEGIO_TLS_RELOAD_INTERVAL_MS` règle la période, `POST /cluster/tls` et
  `reloadTls()` rechargent tout de suite. Voir [la marche à suivre](README.md#renouveler-les-certificats), y compris
  pour changer d’autorité ou après le vol d’une clé.
- **Fichiers PEM.** Un membre et son API HTTPS lisent directement `tls.crt`, `tls.key` et `ca.crt` de cert-manager, à la
  place des magasins PKCS12 : `LEGIO_TLS_CERTIFICATE`, `LEGIO_TLS_PRIVATE_KEY`, `LEGIO_TLS_CA`, `TlsConfig.builder().pem(…)` ou
  `security.tls.format=pem` dans le chart. PKCS12 reste le format par défaut.
- **Un mauvais fichier ne casse rien.** Le membre garde le certificat en service, le signale une fois dans le
  journal et dans `legio_tls_reload_failing`.
- **Démarrage refusé si la clé ne correspond pas au certificat**, en PKCS12 comme en PEM. Auparavant, le membre démarrait et
  toutes ses liaisons échouaient.
- **Échéance visible.** `legio_tls_certificate_expiry_timestamp_seconds` et des avertissements avant l’expiration.
- **Liaisons TLS renouvelées chaque heure**, même sans changement de certificat. `legio_tcp_reconnects_total` ne les
  compte pas.

### Arrêt propre sous charge

- **Une écriture en cours reçoit sa réponse.** Quand un membre s’arrêtait par `shutdown()` pendant que d’autres
  écrivaient, une écriture pouvait se terminer par `UnknownOutcomeException`. Le membre répond maintenant à ce qu’il a
  reçu, et le reste repart vers le propriétaire suivant. L’exception reste levée après un vrai crash. Voir
  [les limites](README.md#arret-propre), dont la mise à jour depuis la version 1.2.
- **Lots.** `executeOnKeys`, `executeOnEntries` et les lots à niveau explicite sont renvoyés quand le membre visé n’a rien
  exécuté : connexion impossible, ou membre qui s’arrête. Ils levaient `UnknownOutcomeException`.
- **Durée de l’arrêt.** Il attend au plus un `callTimeout` de plus si un pair ne répond pas, et une demi-seconde s’il
  reste un membre d’une version antérieure.
- **Partir en pleine arrivée.** Un membre arrêté pendant qu’il recevait encore ses partitions pouvait rester bloqué dans
  `shutdown()` tant que 32 de ces copies ou plus n’obtenaient pas de réponse. Il les abandonne et remet ses données.

## 1.2.1

### Datasets lancés depuis une tâche

- **Plus de blocage.** Une tâche ou un calcul détaché qui attendait une action Dataset (`count`, `collect`…)
  gardait sa place d’exécution. Avec autant de calculs que de places, aucun ne se terminait. La place est
  désormais rendue pendant l’attente, et une annulation arrête aussi l’action en cours.
- **Applications déployées.** Les lambdas, les comparateurs et les types de valeur d’une application déployée
  fonctionnent dans ses actions Dataset. Auparavant, elles échouaient avec `ClassNotFoundException`
  lorsque les classes manquaient au classpath des membres, notamment depuis HTTP, Python ou la CLI.

## 1.2.0

### Passer de la 1.1 à la 1.2

- **La console démarre en membre lite par défaut.** Pour héberger des partitions,
  ajoutez `--data` avant la commande de `legio-console`. Pensez notamment aux scripts
  sans serveur et aux consoles qui doivent rouvrir des données persistantes.
  Les réglages explicites `--lite-member` et `LEGIO_LITE_MEMBER` restent disponibles.
- **L’API Java change.** Le [contrat commun](legio-api/README.md) `io.fginc.legio.api.Legio`
  et le [client HTTP Nuntius](legio-nuntius/README.md) fonctionnent dès Java 21.
  Un membre embarqué nécessite Java 25 ou plus. Mettez à jour le serveur en premier,
  alignez les versions des bibliothèques et recompilez vos applications.
  Ce changement d’API ne nécessite aucune migration des données.

| Usage en 1.1 | Passage à la 1.2 |
| --- | --- |
| Démarrer un membre avec `io.fginc.legio.Legio.start()` | Utilisez `io.fginc.legio.LegioNode.start()`. |
| Accéder aux maps natives du membre | Utilisez `node.memberMap(nom)` ou `node.memberReplicatedMap(nom)`. Les méthodes `map` et `replicatedMap` renvoient les interfaces communes. |
| Importer `Consistency`, `MapPage`, `LegioException` ou `UnknownOutcomeException` | Importez ces types depuis `io.fginc.legio.api`. |
| Lire un rapport Nuntius avec `info()` ou `infoText()` | Utilisez `reports().info(Format.JSON)` ou `reports().info(Format.TEXT)`. Pour les données typées, utilisez `observe().info()`. |
| Parcourir les entrées en Python avec `page_entries()` | Utilisez `map(nom).page()` avec un curseur. Pour un décalage explicite, utilisez `observe().page(nom, offset=…, limit=…)`. |

### Clients Java et Python

- `Nuntius.connect(uri, token)` permet d’utiliser l’API Java à distance sans rejoindre
  le cluster ni ouvrir de port d’écoute. La dépendance `io.fginc.legio:legio-nuntius` inclut
  le contrat `legio-api`. Le [client Python](clients/python/README.md) requiert Python 3.10 ou plus.
- **Spring Boot 4, Quarkus 4 (ArC) et Micronaut 4.** Dès Java 21, les
  [modules d’intégration](legio-nuntius/README.md#injection-dans-une-application-java-21)
  permettent d’injecter le client distant par constructeur sous le type `Legio` ou `Nuntius`
  sans démarrer de membre. Configurez `legio.client.servers` et, si nécessaire, fournissez
  le jeton via `LEGIO_CLIENT_TOKEN` (`legio.client.token`). Le conteneur ferme le client
  à l’arrêt. Avec Spring Boot, utilisez `legio-nuntius-spring-boot-starter` seul pour
  un accès distant. Le starter `legio-spring-boot-starter` démarre un membre embarqué.
- **Bascule entre serveurs.** Donnez à Nuntius [en Java](legio-nuntius/README.md#bascule-entre-serveurs)
  ou [en Python](clients/python/README.md#bascule-entre-serveurs) une liste de serveurs de confiance
  du même cluster. Avant chaque nouvel appel, le client vérifie la disponibilité et le protocole
  `nuntius/1` via `GET /health/ready` sans jeton. Il essaie en priorité le dernier serveur retenu.
  Si celui-ci est indisponible ou incompatible, il essaie les autres serveurs de la liste.
  Une réponse 401 ou 403 interrompt la sélection.
- La bascule se fait avant l’envoi. Si une écriture est interrompue, elle peut avoir abouti
  et le client ne la rejoue pas. Les sessions CP et les reconnexions aux flux SSE restent liées
  au serveur initial. Pour la maintenance d’un nœud précis, passez directement son adresse
  sans liste. Cet accès direct conserve son fonctionnement sans sonde préalable.
- Les clients proposent des maps typées, des opérations par lots et des écritures
  conditionnelles atomiques par clé. Les sessions permettent de gérer des verrous,
  des permis et des transactions. Les requêtes et les tâches passent par `compute()`.
- Pour [inspecter une map](legio-api/README.md#inspection-des-maps), `observe().maps()`
  liste les maps autorisées et leurs statistiques. `observe().page(...)` filtre les clés
  avant de sauter les premières lignes. Le mode `KEYS` omet les valeurs.
  Pour lire les entrées décodées par l’application, utilisez `map(nom).page(...)`.
- `admin()` regroupe les interventions sur le cluster. Le déploiement d’un JAR applique
  les mêmes vérifications en local et à distance. Le résultat d’une sauvegarde indique
  aussi le répertoire utilisé dans le champ `directory`.

### Calcul distribué

- [`node.executorService()`](README.md#exécuter-des-tâches-java-avec-executorservice)
  distribue les tâches Java sérialisables aux membres de données. Le client suit les tâches
  avec des `Future` et doit rester actif. Fermer cet exécuteur laisse le nœud en marche.
- [`Dataset.stream()`](README.md#streams-distribués-sur-dataset) crée un `DistributedStream`
  sur un jeu de données fini. Chaînez `filter`, `map` et `mapToLong` sans lancer de calcul.
  Une opération terminale comme `count`, `sum` ou `average` déclenche le calcul et attend le résultat.
- Avec [`node.jobs().submitDetached(id, definition)`](docs/guides/calcul.md), la JVM cliente
  peut s’arrêter dès que le cluster confirme la prise en charge. Si cette confirmation se perd,
  renvoyez la même demande avec le même identifiant pour retrouver le calcul. Une définition différente provoque
  un conflit. Une étape peut être rejouée après une panne et doit être idempotente.
- Les membres autorisés suivent la progression avec `completedSteps()` et `steps()`.
  `cancel(id)` conserve l’état `CANCELLED`. À distance, les clients peuvent soumettre
  des tâches déjà déployées. Dans Nuntius Java, `compute().result(id)` renvoie un
  `JobResult` contenant une valeur ou une référence à une map de sortie.
- `JobDefinition.retainResultFor(...)` règle la durée de conservation après succès
  (24 h par défaut). Après expiration, `status` indique `EXPIRED` et la lecture du résultat
  lève `JobResultExpiredException` sur le membre ou `HttpStatusException` (410) dans
  Nuntius Java. Au-delà de 256 Kio sérialisés, publiez
  [le résultat dans une map](docs/guides/calcul.md#publier-une-sortie-volumineuse).
- Avec `Mandatum.aggregate(...)`, le cluster combine les sous-totaux des partitions
  même après le départ du client. La [démo de VaR détachée](legio-examples/README.md#var-détachée)
  soumet le calcul depuis une JVM et vérifie les résultats de 25 portefeuilles depuis une autre.

### Maintenance des serveurs

- Sur une même machine, la console retrouve les serveurs lancés avec les réglages locaux
  par défaut sous le même compte, sans renseigner `LEGIO_MAINTENANCE_SERVERS`. Pour un cluster
  sécurisé, utilisez les [Trusted Nodes](docs/guides/trusted-nodes.md).
- [Simulez le retrait](docs/guides/simulation-maintenance.md) avant de demander la
  [maintenance](docs/guides/maintenance.md) depuis la console ou avec `legio maintenance start`.
  Dès réception d’une demande valide, le serveur refuse les nouvelles écritures.
  Il reste allumé pendant et après la redistribution. Une fois les copies vérifiées
  (`READY`), la console propose **Arrêter** et, sous supervision, **Redémarrer**.
- `legio-server --supervise` relance aussi la JVM après une sortie inattendue.
  La console peut [redémarrer les serveurs un par un](docs/guides/rolling-restart.md).
  Un clic sur **Préparer le plan** pendant une actualisation est désormais pris en compte.
  Le [journal d’audit](docs/guides/audit.md) consigne les interventions et les refus.

### Observatory

- L’accueil compare [débits, erreurs et latences](docs/guides/observatory-http.md)
  par membre et par origine (Java ou HTTP). La fiche d’un membre distingue son type
  (`Server`, `Console`, `Embedded`) de son rôle (données ou lite) et donne accès aux
  [mesures JVM et GC](docs/guides/observatory-jvm.md) et au [diagnostic](docs/guides/doctor.md).
- Suivez le volume et la latence des [liaisons TCP](docs/guides/observatory-reseau.md),
  puis comparez l’activité des [partitions](docs/guides/observatory-partitions.md) et leurs
  copies. Le dessin des liens de réplication reste stable à chaque actualisation.
- L’[explorateur de maps](docs/guides/explorateur-maps.md) permet de comparer les statistiques
  sans lire les entrées, puis de filtrer et trier le JSON de la page affichée. Consultez
  aussi les [tentatives de calcul](docs/guides/historique-calculs.md), les [groupes Raft](docs/guides/observatory-cp.md),
  leurs leaders, les verrous et les [échéances des certificats](docs/guides/trusted-nodes.md#consulter-les-échéances-dans-observatory).
- Le [journal des événements](docs/guides/incidents.md) conserve 500 événements au lieu de 120.
  Un histogramme et des filtres par niveau, source et période facilitent la recherche.
  Les alertes locales fonctionnent tant que l’onglet reste actif. Un export ZIP
  pseudonymisé permet de partager un diagnostic.
- La mise en page change. Un menu à gauche de six entrées, identique sur le serveur et la console :
  **Accueil**, **Membres**, **Partitions**, **Données**, **Calculs** et **Journal**. Les autres vues sont des
  onglets de ces pages. Le texte est plus petit, les détails s’ouvrent dans un volet à droite
  et le terminal de la console dans un tiroir en bas de n’importe quelle page.
- Le thème `neutre`, seul thème livré, se choisit avec `--ui-theme` ou `LEGIO_UI_THEME`.
  Il utilise un seul bleu en mode clair et sombre et réserve le rouge aux problèmes.
  Les polices sont intégrées au JAR pour une utilisation hors ligne.

### Correctifs et tests

- Après une coupure réseau, un membre isolé pouvait conserver une époque supérieure à
  celle du primaire et ne plus mettre en cache les lectures de certaines partitions.
  Les lectures restaient correctes mais distantes. Le membre transmet désormais l’époque
  dans un `HandOff` vide et le primaire la dépasse si nécessaire, sans changer le format
  réseau.
- Fermer une connexion TCP pendant le démarrage du thread d’écriture ne provoque plus
  d’`IllegalThreadStateException`.
- Le test de lecture d’une source externe pendant une panne vérifie que chaque fragment
  est d’abord lu sur son membre préféré. Il accepte ensuite les copies de tâches en retard
  sur un autre membre. Le comportement du moteur reste inchangé.
- Douze ajouts d’un quatrième membre avec 5 Go de données ont confirmé le placement et le contenu
  des copies à chaque passage. Pendant le transfert, le p99 des lectures Java sur les partitions qui
  changent de primaire a atteint 4,57 s sur disque.

## 1.1.0

Cette version simplifie les calculs distribués avec l’API Java Dataset et leur suivi
depuis un autre membre. Legio conserve Java 25 et les appels de la version 1.0.

### Streams

- Un lot, un crédit ou un compte rendu perdu entre deux membres vivants figeait le job en
  `RUNNING`, sans erreur. Ces messages sont désormais renvoyés jusqu’à réponse ; un crédit porte le
  nombre de lots traités depuis le début. Un élément plus grand que `maxMessageBytes` fait échouer
  le job avec ce motif au lieu de le bloquer.
- Les checkpoints sont un réglage du job, celui du membre qui le soumet, gardé dans son état :
  un membre réglé autrement ne bloque plus les commits. Tous les membres prennent part aux
  checkpoints des jobs qui en prennent. Le format de l’état d’un job et des messages `Deploy`,
  `Stop` et `Credit` change.
- `FileStreamSink` : un fichier publié puis retiré par son lecteur ne rend plus le job
  irrécupérable à la reprise.
- Annuler un job committe d’abord ce que son dernier checkpoint complet avait préparé, puis
  abandonne le reste ; toutes les sous-tâches d’un déploiement repartent du même checkpoint, nommé
  par le coordinateur ; un déclencheur de checkpoints arrêté à tort est relancé.
- `TopicStreamSource` relit un topic recréé depuis son plus ancien message ; Kafka signale un
  offset qui n’est plus retenu et n’arrête plus le job quand l’engagement d’un offset échoue.
- Les traces des jobs finis (générations arrêtées, derniers checkpoints, positions injectées)
  ne s’accumulent plus sur les membres.

### Calcul distribué

- `repartition` et `union` ne perdent plus ni ne doublent de lignes quand un membre tombe pendant
  le job : une tâche relancée sur une copie d'une map lit ses entrées dans le même ordre (par clé)
  et envoie chaque ligne dans le même seau.
- CSV et Parquet : chaque écriture range ses fichiers sous des noms cachés propres à son
  identifiant, et ne les montre qu'à la validation. Une tâche attardée d'une écriture annulée ne
  glisse plus son fichier dans l'écriture suivante. Une écriture dont l'appelant est tombé ne
  laisse plus de fichier visible.
- Parquet : `ParquetLimits.maxValues` (ex-`maxPageValues`) borne les valeurs décodées tenues à la
  fois par toutes les colonnes lues, pages et dictionnaires. Un fichier de 9 Ko à 200 colonnes ne
  fait plus tomber le membre en manque de mémoire ; deux colonnes qui partagent les mêmes octets
  sont refusées à l'ouverture. `maxPageValues()` reste, dépréciée, pour la compatibilité
  binaire avec la 1.0.
- JDBC : une lecture s'exécute dans une transaction, annulée à la fin, pour que PostgreSQL respecte
  `fetchSize` au lieu d'envoyer toute la plage d'un coup.
- `ClusterJobs` ne relit plus toutes les inscriptions, terminées comprises, cinq fois par seconde :
  un membre ne relit que celles qui ont changé ou qui arrivent à échéance, et tout une fois par
  30 secondes.
- `reduceByKey` refuse une valeur nulle ou une fonction qui rend `null` avec un message clair, au
  lieu d'une `NullPointerException` anonyme ou d'une clé retirée en silence.
- `unpersist()` pendant qu'un job stocke le dataset ne laisse plus de blocs orphelins dans le
  cluster.
- Une tâche de `fromCollection` ne transporte plus que la tranche de sa partition.
- Un membre redémarré sous la même identité ne reçoit plus le résultat d'une tâche de son ancien
  processus, et ses nouvelles tâches ne sont plus annulées sans retour : les messages de calcul
  portent la génération du processus appelant.
- Le résultat d'une tâche n'est plus abandonné après trois essais : l'exécutant le renvoie tant
  que l'appelant est là, et l'appelant demande où en sont ses tâches. Une tâche dont l'appelant perd
  la trace (exécutant qui ne la connaît plus, ou injoignable depuis `operationTimeout` tout en
  restant dans le cluster) est replacée, ou échoue avec `UnknownOutcomeException` si elle visait ce
  membre : `join()` ne bloque plus sans fin. Le format des messages de calcul change.
- Lors d’une reprise de flux, si le nettoyage supprime un morceau de l’ancien checkpoint
  pendant sa lecture, Legio relit le nouveau checkpoint en entier. Si l’état du dernier
  checkpoint complet manque, la reprise signale une erreur.
- Comptez les commandes par ville avec `countBy` ou `countByKey`. Pour obtenir les dix
  premières, appliquez `takeOrdered(10, comparateur)` aux entrées. Chaque tâche garde au
  plus dix candidats. `explainTakeOrdered` décrit le plan avant de le lancer.
- Calculez la somme, les extrema et la moyenne d’entiers en un passage avec `statistics`
  ou `statisticsByKey`. Un dépassement de capacité d’une somme intermédiaire fait échouer
  le calcul. `aggregateByKey` accepte des états personnalisés avec une fusion associative.
- Conservez les lignes sans correspondance avec `leftJoin` ou `fullJoin`. `union` garde
  les doublons et `intersection` renvoie une fois chaque valeur commune, selon sa forme
  sérialisée.

### Suivi et exploitation

- Restaurer une sauvegarde ne renvoie plus à la base externe d'anciennes écritures différées :
  les files `MapStore` en write-behind ne sont plus sauvegardées ni restaurées.
- Si le membre qui sauvegarde meurt, quitte le cluster ou redémarre, les autres membres sortent
  le cluster de l'état `PASSIVE`. Une seconde sauvegarde lancée pendant la première est refusée,
  et la sauvegarde ne garde plus en mémoire que les maps persistantes.
- Un instantané impossible à écrire (disque plein) n'est plus retenté à chaque écriture : la
  partition attend 1 s, puis le double après chaque échec, jusqu'à 1 min. Avant, chaque écriture
  ouvrait un journal et recopiait la partition.
- `clear` d'une partition dont le dossier ne peut pas être renommé ne change plus rien ; les
  fichiers `alive` et `node.id` sont synchronisés sur le disque avant leur renommage ; les reçus
  d'écriture sont exportés avant les versions d'une copie ; un `MapStore` qui reste en panne est
  signalé chaque minute avec le nombre d'écritures en attente.

- `legio-server` et `legio-console` acceptent tous leurs réglages en options, du même nom que les
  variables : `--seeds`, `--public-address`, `--cluster-secret-file`… L’option l’emporte sur la
  variable. `--help` et `--help-all` les présentent sans démarrer de membre. `legio-server` refuse
  désormais les arguments inconnus, qu’il ignorait. `legio-console` lit aussi les variables
  `LEGIO_<NOM>_FILE`, et `legio` accepte `--token-file`.
- `legio-server` et `legio-console` existent en archives avec Java inclus pour Windows x64,
  macOS arm64, Linux x64 et arm64 : décompressez l’archive et lancez le programme.
- `legio-console --ui` respecte désormais `LEGIO_LITE_MEMBER=false` au lieu de l’ignorer.
- Après un échec de synchronisation du journal persistant, les copies du membre
  concerné cessent de compter dans la redondance jusqu’à son redémarrage. Les refus
  répétés conservent leur réponse sans répéter la trace d’erreur à chaque requête.
- Si les deux derniers membres s’arrêtaient coup sur coup, des écritures différées
  pouvaient ne jamais atteindre le `MapStore`. Lors d’un arrêt propre, Legio attend
  désormais la fin de l’écriture en cours et la synchronisation des partitions en attente.
  Ces deux attentes partagent le même délai `operationTimeout`. Si le délai expire,
  le journal indique le nombre d’écritures encore en attente de synchronisation.
- Les actions suivies fournissent un identifiant et un futur. Par défaut, le résultat
  reste local. Activez `publishing` pour autoriser d’autres membres de confiance à le lire
  ou à demander une annulation. Le soumetteur doit rester présent jusqu’à la publication.
  Les écritures déjà effectuées peuvent subsister après une annulation.
- Un résultat publié peut atteindre 256 Kio et rester accessible jusqu’à une heure.
  Pour une sortie plus grande, utilisez `saveToMapTracked`. La commande
  `dataset outcome <id>` indique l’état de l’action complète.
- La commande `network` teste les liaisons directes avec les membres connus et affiche
  les copies locales en attente. Un membre commun ne relaie pas le trafic entre réseaux.
- Dans les deux [consoles web](README.md#console-web), **Cluster → Topologie réseau**
  montre les pairs et les copies de secours du nœud local. **Tester les liaisons** mesure
  l’aller-retour vers les pairs affichés et signale les échecs de ping direct.
- Les API HTTP des maps rejettent toujours les valeurs de plus de 1 Mio. Pour les envois
  de taille connue allant jusqu’à 8 Mio, le serveur finit de lire le corps afin de
  transmettre la réponse 413 avant la fermeture de la connexion. Il en fait autant
  pour les fichiers de taille connue allant jusqu’à 16 Mio en cas de stockage plein
  (réponse 507).

### API HTTP et consoles

- Un jeton HTTP vide (`LEGIO_HTTP_TOKEN=""`, `LEGIO_HTTP_CLIENTS`, ou leur fichier `_FILE` vide)
  arrête `legio-server` au lieu de servir l'API sans authentification. Un Secret Kubernetes pas
  encore rempli ne laisse donc plus l'API ouverte.
- `/health/safe/` ne refuse plus la sonde readiness : une attente de 5 s au plus n'est jamais
  comptée, une plus longue est limitée à 2 à la fois par adresse. Sous un flot de 64 boucles non
  authentifiées, les sondes passent de 38 réponses 429 sur 50 à 0.
- Les serveurs HTTP de `legio-server` et de `legio-console --ui` ferment une requête qui n'arrive
  pas en entier dans `LEGIO_HTTP_REQUEST_TIMEOUT` secondes (60 par défaut, téléversement compris)
  et gardent au plus `LEGIO_HTTP_MAX_CONNECTIONS` connexions (512). Une identité garde au plus 8 flux
  d'événements ouverts. Des connexions laissées à moitié n'épuisent plus les descripteurs du
  processus, partagés avec le port de cluster.
- `GET /map-ops/<map>/query` sans agrégat répond par pages : 1 000 lignes par défaut (`limit`,
  10 000 au plus), 16 millions de caractères au plus, la suivante nommée par `Legio-Next-Cursor`
  (`cursor`). Un jeton `read` ne fait plus tomber un nœud par manque de mémoire avec `where=*`.
  Le filtre s'applique alors sans index. Nouvelle méthode `LegioMap.page(curseur, limite, filtre)`.
  La CLI et la console suivent les pages ; les lignes sont triées dans chaque page.
- `legio-console --ui` : le lien ne sert qu'une fois, et le navigateur est ouvert sur un fichier
  privé qui mène à l'URL, jamais sur l'URL : le jeton n'apparaît plus dans les arguments d'un
  processus.
- `legio` affiche les caractères de contrôle des valeurs sous forme visible sur un terminal pour
  toutes les commandes (`list`, `queue poll`, `set list`, `cat`, `watch`…), plus seulement `get`.
- Sans jeton, une écriture d'administration relayée par un proxy inverse (`Forwarded`,
  `X-Forwarded-For`, `X-Real-IP`) reçoit 403 ; `kubectl port-forward` reste vu comme local
  (documenté).
- Console `--ui` : une page qui lit lentement ne fige plus la vue des autres pages ; au plus
  32 pages la suivent.
- Un flux SSE de topic au repos interroge le primaire toutes les 2 s au plus, au lieu de toutes les
  200 ms ; il relit aussitôt après un message.

### Mode CP

- Une commande `CANCEL` mal formée (sémaphore inconnu, permis nuls ou négatifs) ne fait plus
  échouer le groupe `cp-structures` : elle ne rend rien. Plus généralement, une exception dans
  `apply` d'une machine à états n'arrête plus le groupe : chaque copie la rencontre à la même
  entrée, le soumetteur reçoit le refus et le groupe continue, y compris après un redémarrage.
  Les clients CP ne renvoient plus une commande refusée.
- Le temps du journal Raft avance avec l'horloge monotone du leader, et non plus avec son
  horloge murale : une horloge réglée en avance ne gèle plus l'expiration des sessions CP (le
  verrou d'un détenteur mort était gardé), ni ne purge les réponses gardées des maps CP.
- Un suiveur sain rattrape par entrées : le leader garde `cpSnapshotEntries` entrées avant son
  dernier snapshot. Un transfert de snapshot commencé va à son terme même si le leader en prend
  un nouveau ; un état de plusieurs morceaux n'empêche plus un suiveur de rattraper.
- Les réponses gardées des maps CP pour les renvois sont bornées à 10 000 et 4 Mio. Un renvoi
  dont la réponse a été oubliée n'applique rien et lève l'exception « appliquée ou non ». Le
  format des commandes et des snapshots du groupe `legio.cp.maps` change.
- Un suiveur refuse en entier des entrées dont une configuration est illisible : son journal en
  mémoire et celui du disque ne divergent plus.

### Cache JCache

- Utilisez Legio derrière l'API standard `javax.cache` (JSR-107) avec le module
  `legio-jcache` : `Caching.getCachingProvider()` le trouve, un cache est partagé par
  tous les membres qui le créent sous le même nom. Expiration, chargeur et écrivain,
  écouteurs et statistiques JMX suivent la spécification ; le module passe son TCK.
- `invoke` exécute l'`EntryProcessor` sur le primaire de la clé, en une étape atomique,
  quand le cache n'a pas d'écrivain et une politique d'expiration standard.
- Un traitement de map choisit la durée de vie de ce qu'il écrit
  (`EntryProcessor.Entry.setValue(valeur, ttl)`), et `LegioMap.replace(clé, ancienne,
  nouvelle, ttl)` aussi.
- `getAll` et `removeAll` envoient une requête par membre au lieu d'une par clé, grâce
  aux nouvelles `LegioMap.getAll(clés)` et `LegioMap.removeAll(clés)`. Une valeur lue par le
  chargeur n'écrase plus une écriture faite pendant le chargement : `get` rend alors la
  plus récente. `putIfAbsent` n'appelle l'écrivain que s'il gagne la clé ; si l'écrivain
  échoue, le cache revient à son état d'avant.

### Maps, files et topics

- La file d'événements d'un abonné lent est bornée aussi en octets : au plus 64 Mio de
  clés et valeurs par abonné sur le primaire, et autant d'appels en attente côté
  écouteur. Au-delà, les plus anciens sont retirés et l'écouteur reçoit `onLost`, comme
  au-delà de 10 000 événements.
- `ReliableTopic.Subscription.poll()` ne lit plus ni ne réécrit tout le topic : il lit
  le message à sa position sur le primaire et avance un curseur de 8 octets, rangé dans
  sa propre entrée. `LegioQueue.poll()` retire la tête sur le primaire, sans faire
  transiter la file ; `size()` et `peek()` ne lisent plus toute la file. Le format des
  entrées de topic change.
- Hors tas, les blocs libérés sont recyclés dans une liste libre par magasin (au plus
  un huitième de la limite et 64 Mio) : libérer un bloc ou la dernière entrée d'une map
  dans une partition n'arrête plus tous les fils Java. `reservedBytes` ne compte pas
  cette liste, rendue au système avant qu'une écriture soit refusée.
- `MapStats.pendingStoreWrites` compte les écritures différées (`MapStore` en écriture
  différée) pas encore stockées : un magasin en panne se voit à ce nombre qui monte. Les
  rapports de map l'affichent aussi.
- Une sauvegarde qui apprend l'expiration d'une entrée plus vieille que `tombstoneTtl`
  la retire sans marqueur, comme son primaire : les deux copies ne divergent plus
  jusqu'à la purge suivante.

### Spring

- Activez `@EnableCaching` avec `legio-spring-boot-starter` : `@Cacheable`, `@CachePut`,
  `@CacheEvict` et `@Caching` utilisent des maps Legio partagées par toutes les instances de
  l’application. Réglez par cache la durée de vie, la taille maximale par membre et un cache
  proche (`legio.cache.*`). `@Cacheable(sync = true)` calcule une valeur absente une seule fois
  pour tout le cluster. Si le membre qui calcule tombe, un autre reprend le calcul dès que son
  départ est connu. Avec Micrometer, chaque cache publie ses succès, échecs, écritures et
  évictions. Démo : `./gradlew demo -Pdemo=spring-cache`.
- `legio.java-serialization-allow` autorise des classes `Serializable` de l’application, par
  exemple des valeurs mises en cache.

### Membres et découverte

- Une tâche périodique bloquée ne fige plus les autres. Avant, les deux fils de minuterie
  exécutaient eux-mêmes les tâches : un `MapStore` lent ou un long traitement d'entrée, qui garde
  sa partition, bloquait les deux, et le membre cessait de sonder ses voisins. Désormais le fil de
  minuterie ne fait que lancer chaque tâche sur son propre fil virtuel ; une tâche bloquée ne
  retarde qu'elle-même. Une tâche périodique qui lève une exception est journalisée.
- Sans secret de cluster (y compris en TLS seul), un hôte du réseau local ne peut plus remplir la
  table de la découverte multicast avec de fausses annonces : elle garde au plus 16 adresses par
  hôte, et la plus ancienne fait place à la nouvelle quand elle est pleine, au lieu de refuser
  toute nouvelle adresse. Le nœud avertit au démarrage que ses annonces ne sont pas signées.
- SWIM ignore un enregistrement de membre dont la génération ou l'incarnation vaut la plus grande
  valeur possible : aucun processus ne l'atteint, et le réfuter faisait déborder le compteur, qui
  repartait au plus petit.
- Le format natif refuse les valeurs imbriquées à plus de 256 niveaux, à l'écriture comme à la
  lecture, avec une erreur. Avant, 200 Ko d'`Optional` imbriqués épuisaient la pile du fil qui
  les lisait (`StackOverflowError`). Le rendu texte suit la même limite (64 avant).
- La désérialisation Java refuse un tableau qui annonce plus d'éléments que le flux n'a d'octets,
  plus de références que d'octets, et plus de 256 niveaux d'objets imbriqués. Avant, 37 octets
  demandaient l'allocation de 16 Gio.

### Structures répliquées

- Un membre redémarré sous le même identifiant (`node.id`) gardait le total de son compteur
  CRDT tant qu’il n’incrémentait pas avant la première synchronisation ; sinon les autres
  membres remplaçaient tout son total passé par le nouveau (1000 devenait 1). Chaque processus
  écrit désormais son propre total, et ses ajouts à un ensemble, sous une incarnation tirée au
  démarrage : le total de chaque processus reste compté.
- `ReplicatedMap`, `CrdtCounter` et les ensembles CRDT ont un verrou et un index par structure :
  un incrément ne parcourt plus toutes les clés de toutes les maps répliquées. Toutes les 5 s, les
  membres n’échangent plus leur état complet mais une empreinte par part de chaque structure, et
  seules les parts qui diffèrent sont renvoyées. Nouveau message 179 entre membres.
- Une modification perdue ne revenait que lorsque le membre qui la détenait envoyait lui-même ses
  empreintes : sous 20 % de pertes, quelques membres restaient différents plus de 30 s. Le membre
  qui reçoit des empreintes renvoie désormais aussi ses propres parts qui diffèrent, y compris
  celles que l’émetteur n’a pas du tout. Le format du message 179 change.

### Développement

- Explorez les démos avec `./gradlew demoWeb` ou `legio-demo --web`. La [galerie locale](legio-examples/README.md#galerie-web-locale)
  affiche le code Java, les étapes et les résultats. Pour `redundancy`, revoyez le cluster
  avant la panne, pendant la perte de copies et après leur reconstruction.
- Dans votre IDE, téléchargez les sources ou la Javadoc des modules Maven pour consulter
  l’aide en anglais sur les paramètres, les résultats et les exceptions de l’API Java.
  Les sources utilisent les commentaires Markdown de Java 25 et incluent des exemples.
- Banc en charge (`legio-stress`) : trois machines virtuelles Vagrant (Hyper-V, VirtualBox ou
  Parallels), charge croissante, cinq pannes, vérification des écritures confirmées et rapport comparé à la
  version précédente. `scripts/stress/local.sh` le lance sur un Mac ou sous Linux.
  `scripts/stress/docker.sh` en donne une version légère, dans des conteneurs.
- Simulations : `-Dlegio.sim.firstSeed=F` choisit la première graine d'une série. `legio-offheap` a sa
  propre tâche `simTest`.

## 1.0.0

Legio fonctionne avec Java 25. Une application peut démarrer un membre, accéder
aux données répliquées et exécuter des calculs distribués sans pilote dédié.
Le serveur, la console et les connecteurs sont facultatifs.

### Garanties et limites

- En cas de coupure réseau, le mode par défaut peut renvoyer une ancienne
  valeur. Avec `QUORUM`, une opération peut être refusée faute de copies
  accessibles. Prévoir le traitement de ces refus dans l’application.
- Après une réponse perdue, une opération peut déjà avoir été appliquée.
  En cas de `UnknownOutcomeException`, vérifier son effet avant de la relancer.
- Activer la persistance pour les maps à conserver après un arrêt complet.
  Une restauration vérifie les partitions et le manifeste avant écriture.
  L’import vers une map volatile exige une autorisation explicite.
- En JDBC, les grandes plages `BIGINT` sont découpées sans chevauchement.
  La reprise d’une écriture vérifie son identifiant et sa partition.
  Avec Kafka, le rejeu après une coupure peut produire des doublons.
  Pour un export vers un tableur, `CsvSink.forSpreadsheet()` préfixe
  les textes à risque d’une apostrophe, conservée à la relecture.

### Correctifs à vérifier lors de la mise à niveau

- Une sauvegarde refuse une partition en cours de synchronisation.
  Attendre la fin de la migration avant de relancer la sauvegarde.
  En mode INTERVAL, le journal conserve les écritures à synchroniser
  lorsqu’un ajout échoue.
- Après une lecture avec résolveur de conflits, les copies divergentes
  sont réparées si leur version observée est encore courante.
- Le filtrage Parquet ignore les bornes inversées des entiers non signés.
  Les valeurs restent représentées par des entiers signés dans Legio.
  La source de fichiers garde sa position si le dossier disparaît
  temporairement. Dans un Dataset, chaque partition d’entrée distribue
  ses éléments à tour de rôle en commençant à un indice décalé.

### Passage depuis les versions de développement

- Utiliser la même version sur tous les membres. Les formats de fichiers,
  de messages et de checkpoints ont changé pendant le développement.
  Arrêter les écritures, conserver une sauvegarde et les anciens volumes,
  tester la reprise sur une installation séparée et vérifier les valeurs
  avant de basculer. En cas de retour arrière, restaurer les anciens volumes
  avec leur version d’origine et réconcilier les nouvelles écritures.
- Vérifier les identifiants personnalisés et les noms d’hôtes avant
  démarrage. Hors boucle locale, le multicast sans secret demande
  l’adresse IPv4 source. Utiliser des adresses de découverte explicites
  pour un nom DNS ou une autre adresse.

## 0.1.0-SNAPSHOT

Version de développement. Première préparation des archives Maven, de l’image du serveur
et du chart Helm. Aucune version publiée.

- Correction, restauration : toutes les partitions d'une sauvegarde sont lues et rapprochées
  du manifeste (maps, nombre d'entrées, taille) avant la première écriture ; une partition absente ou
  abîmée fait échouer la restauration au lieu d'importer une partie des entrées.
- API HTTP et console : avec un filtre, le total annoncé compte les résultats réellement
  parcourus ; un décalage au-delà des correspondances ne gonfle plus le total.
- Correction, restauration : restaurer vers une map qui ne serait pas persistante est refusé
  avant tout envoi ; `RestoreMode.ALLOW_VOLATILE_MAPS` l'autorise en Java. Un manifeste dont un nom
  de map est vide ou contient une virgule passe au format 2.
- Correction, maps : une relance de `set` ou `putAll` après une réponse perdue n'écrase plus une
  écriture plus récente : le primaire retient un reçu par écriture. Les reçus sont gardés
  par chaque copie, voir plus bas : seul un résultat qu'aucune copie ne peut plus établir lève
  `UnknownOutcomeException`.
- Correction, maps : un curseur de page porte le nom de sa map et sa version ; le curseur
  d'une autre map est refusé avant la lecture au lieu de sauter des entrées.
- Correction, datasets : `collect` range une grande ligne à part quel que soit son ordre ;
  un bloc de résultats ne dépasse plus la taille d'une entrée de map.
- Correction, Parquet : un groupe de lignes FLOAT ou DOUBLE n'est plus écarté par ses bornes
  quand NaN satisfait le filtre ; les lignes NaN ne sont plus perdues.
- Correction, streaming : les fichiers temporaires de `FileStreamSink` sont propres à un préfixe
  et à une sous-tâche, et un commit dont le fichier préparé a disparu n'est accepté que si le fichier
  publié existe.
- Correction, `MapStore` : une entrée trop grande est refusée avant l'écriture dans le stockage
  externe, et un chargement trop grand est refusé avant d'entrer en mémoire.
- Fichiers : les blocs gardés en mémoire sont limités par défaut à la moitié du tas de chaque nœud
  (`LEGIO_FILES_MAX_BYTES`) ; au-delà, l'envoi est refusé (HTTP 507) au lieu d'épuiser la mémoire.
  Le serveur lancé hors Docker s'arrête sur `OutOfMemoryError`.
- Correction, maps : une relance de `set` ou `putAll` après une réponse perdue est de nouveau
  sûre pour tous, y compris le cœur (fichiers, résultats de datasets, cache, points de reprise),
  même quand une sauvegarde devient primaire entre-temps. Chaque copie de la partition garde le
  reçu de l'écriture (envoyé avec la copie et avec la partition quand elle change de membre) :
  la relance répond comme la première tentative sans rien réécrire. `UnknownOutcomeException` ne
  reste que si aucune copie ne peut plus le dire (reçu oublié après 1 024 écritures dans la
  partition ou 45 s, copie relue du disque seule). Un membre redémarré sous le même identifiant
  accepte de nouveau un premier envoi.
- Maps — Une durée de vie trop grande expire à la dernière milliseconde
  représentable. Le calcul de l’échéance ne déborde plus.
- Index HASH — Les clés numériques suivent les mêmes règles de comparaison que
  les prédicats utilisés lors d’un parcours sans index.
- Maps et calcul — Le motif d’un refus reste transmissible même si l’exception
  d’origine ne contient aucun texte ou fournit un message très long.
- Cache local — Une lecture respecte la durée de vie restante sur le primaire,
  même si les notifications sont désactivées. Sans cette information, la valeur reste hors du cache.
- Éviction — Après une migration, la purge réapplique progressivement la part de
  `maxSize` de chaque partition primaire, même en l’absence de nouvelles écritures.
- Banc Docker — Les serveurs de test tournent sous le compte 1000. Seules les commandes
  de partition réseau utilisent le compte root dans les conteneurs en cours d’exécution.
- Sécurité, stockage : les fichiers de shuffle qui débordent sur disque, leur dossier, le dossier
  de l'identité du nœud (`node.id`, son verrou) et le fichier de vie du stockage de blocs sont créés
  à leur tour en `0700`/`0600` sur POSIX. Les fichiers écrits à la demande de l'utilisateur
  (`FileStreamSink`, sinks CSV et Parquet, téléchargements) gardent l'umask. La CLI et la console
  préviennent une fois sur la sortie d'erreur quand `~/.legio_history` n'est pas enregistré (lien
  symbolique, fichier non régulier ou lisible par d'autres).
- CLI et console : `get` affiche sous forme visible les caractères de contrôle écrits vers un
  terminal (les données passées par un tuyau ou un fichier restent intactes) ; un historique existant
  partagé, lien symbolique ou non régulier n'est ni lu ni réécrit, la session le garde en mémoire.
- Correction, migration : un nouveau primaire attend la dernière écriture de l'ancien avant de
  servir ; une écriture validée par l'ancien primaire pendant le changement de vue n'est plus perdue.
- Correction, partitions : une sauvegarde qui refuse une écriture d'époque périmée se
  resynchronise auprès du primaire avant de compter pour `SAFE` ; l'écriture n'est plus perdue au
  redémarrage du primaire.
- Sécurité, stockage : les nouveaux répertoires et fichiers des maps persistantes, de Raft,
  des blocs et des sauvegardes sont créés en `0700`/`0600` sur POSIX ; les chemins existants gardent
  leurs droits.
- Sécurité, connecteurs : les descriptions JDBC n'affichent plus l'URL complète et celles de
  Kafka n'affichent plus que les topics, sans les paramètres (mots de passe compris).
- Correction, Parquet : une borne NaN dans les statistiques d'un groupe de lignes est traitée
  comme absente ; le filtre ne fait plus perdre de lignes valides.
- Performance, expiration : la purge de fond ne lit plus une partition entière sous son verrou.
  Elle saute les maps sans entrée à durée de vie ni marque de suppression (compteurs du store), et
  reprend où elle s'était arrêtée, 1 000 entrées au plus par prise de verrou et 10 000 par seconde.
  Un membre de 1 M d'entrées sans durée de vie : 10 500 entrées lues par seconde → 0 ; 1 M
  d'entrées à durée de vie sur 16 partitions : 64 000 entrées et jusqu'à 25 ms de lecture par prise de verrou
  → 1 000 et 2,5 ms au plus. SPI `PartitionStore` : `removedCount` et `forEachVersion` par morceaux
  (curseur).
- Transport TCP : une connexion ne peut plus rester gelée. Une écriture qui n'avance plus pendant
  `callTimeout` ferme la connexion, et l'appel suivant en ouvre une autre ; avant, elle bloquait pour
  de bon tout ce qui passait par cette connexion, battements de cœur compris. Les lectures et les
  écritures des sockets se font sur des threads de plateforme, deux par connexion : sous Windows, le
  JDK peut geler une socket lue et écrite par des threads virtuels. `TransportFactory.Settings`
  reçoit `writeTimeout`.
- Correction : une commande CP malformée (type inconnu, coupée, octets en trop, longueur au-delà de
  la fin) envoyée au leader d'un groupe Raft le cassait pour de bon : chaque copie cessait
  d'appliquer le groupe. Le leader la refuse désormais avant le journal (`LegioException`
  « refused the command »), une requête malformée est refusée de même, et une entrée indécodable
  déjà au journal est sautée de la même façon par chaque copie, y compris après un redémarrage.
- Fichiers : un envoi n'est confirmé qu'une fois écrit sur toutes les copies possibles, métadonnées
  comprises ; `LEGIO_FILES_MIN_COPIES` fixe un autre nombre. Nouveau niveau de cohérence `AVAILABLE`.
  La réplication protège contre la perte d’un membre tant qu’une copie de chaque bloc et de ses
  métadonnées reste disponible. Après un arrêt complet, les fichiers deviennent inaccessibles,
  même avec `LEGIO_FILES_STORE=disk` et `LEGIO_PERSISTENT_MAPS=*`. Conservez une copie externe.
- Performance, maps : les parcours ne chargent plus la map entière. `entrySet()`, `keySet()`,
  `values()` lisent par pages au fil de l'itération ; `LegioMap.page(curseur, limite)` et
  `describePage` donnent une page et le curseur de la suivante ; la console web, la CLI et
  `GET /maps/<map>` (`?limit=`, `?cursor=`, en-tête `Legio-Next-Cursor`) lisent par pages, dans
  l'ordre de lecture de la map (triées par clé dans la page seulement). `putAll` envoie une requête par membre et
  par envoi d'environ 1 Mio, chaque clé écrite comme `set` (renvoyé sans risque après une réponse
  perdue) : 135–160 → 6–11 µs par clé sur 3 membres ; lire les 50 premières entrées d'une map de
  200 000 : 70 Mo alloués et 100 à 180 ms → rien d'alloué et moins de 8 ms.
- `clusterInfo()` compte les blocs de fichiers auxquels il manque une copie (`blocksAtRisk`) et passe
  alors à `AT_RISK` ; même valeur dans `/info`, les consoles et la métrique `legio_file_blocks_at_risk`.
- Performance, mode CP : le journal Raft sur disque s'écrit par lots (group commit). Les commandes
  qui arrivent pendant un sync partagent le suivant, écrit hors du verrou du groupe, et le leader
  envoie aux suiveurs sans attendre son propre disque : le débit sur disque monte avec le nombre de
  threads au lieu de plafonner (`CpMap.put`, 3 membres CP : 210 → 5 200 écritures/s à 128
  threads, 175 → 780 à 16).
- Documentation : avant la première version livrée, les formats (messages, fichiers sur disque,
  placement) peuvent changer librement ; un cluster tourne avec une seule version.
- Correction, streaming : un membre revenu d'une pause ou d'une coupure, primaire de l'état d'un
  job, pouvait le reprendre sur sa copie en retard alors que le coordinateur renouvelait son bail
  ailleurs (même génération déployée deux fois), et le déclencheur des checkpoints cédait pour de bon
  en relisant une ancienne version de son propre record : le job ne faisait plus aucun checkpoint.
  Un bail n'expire plus qu'après un bail entier d'observation locale sans changement, et le
  déclencheur réessaie sur une copie en retard.
- Requêtes : un littéral décimal de la console garde sa valeur exacte (`this=1.10` trouve un
  `BigDecimal("1.10")`, `this=9007199254740993.0` le seul `long` voisin) ; face à un `double`, une
  constante décimale est arrondie au `double` le plus proche, comme en Java (`this=0.1` trouve le
  `double` 0.1). Mêmes réponses avec ou sans index.
- Performance : le near cache range ses entrées par partition, chacune sous son propre verrou ; les
  lectures en cache de partitions différentes ne s'attendent plus et oublier une partition ne parcourt
  plus tout le cache (271 remises à zéro sur un million d'entrées : 8 à 21 s → 12 à 26 ms). L'éviction
  choisit dans la partition de l'entrée ajoutée. Une map indexée lit les attributs d'une valeur écrite
  avant de prendre le verrou de partition (écritures concurrentes sur les mêmes partitions, valeur
  coûteuse à lire : environ +60 %).
- API HTTP et consoles, durcissement : une lecture (`GET`) ne crée plus une file ni un topic (sa
  capacité est fixée par sa première écriture, aussi en Java) ; `PUT /maps/<map>/<clé>` est limité
  à 1 Mio (413) et `POST` n'y écrit plus ; sans jeton, `legio-server` refuse un `Host` qui ne le
  nomme pas (`LEGIO_HTTP_ALLOWED_HOSTS`), une écriture venue d'un autre site (`Origin`) et les
  écritures d'administration venues d'une autre machine ; les jetons HTTP comptent au moins 16
  caractères ; au plus 8 attentes sur `/health/safe` ; les 500 ne donnent plus le message de
  l'exception ; la console du serveur envoie une politique de contenu. Le protocole v1 répond 409
  (et non 503) sur une valeur d'une classe inconnue du serveur et supprime une telle valeur.
  `LegioMap.getChecked` et `LegioMap.delete`. `legio-console --ui` échange le jeton de l'URL contre
  un cookie de session ; la CLI lit `LEGIO_TOKEN_FILE` et avertit d'un jeton envoyé en clair.
- Correction : sur un primaire dont le store était plein, `size()`, `isEmpty()` et `entrySet`,
  `keySet`, `values` de la map entière comptaient sans les clés qu'il n'avait pas pu garder (marquées
  manquantes). Ils attendent maintenant, comme une lecture de ces clés, jusqu'à ce que la copie soit
  complète ou jusqu'à `operationTimeout`.
- Correction : une écriture hors tas refusée faute de place sur une map persistante était quand
  même journalisée, puis empêchait le redémarrage ou revenait comme acceptée si la limite était
  relevée. Le store réserve désormais la place avant de journaliser. Un ancien journal peut encore
  contenir de telles valeurs : voir « Reprise d’un ancien journal » dans le README avant de relever
  la limite. Un store personnalisé qui peut lever `StoreFullException` doit implémenter
  `PartitionStore.putAfter`.
- Chaîne de build : actions GitHub épinglées par SHA, Dependabot (actions, Gradle, wrapper),
  `distributionSha256Sum` du wrapper Gradle et image de base de `legio-server` par empreinte.
  GraalPy passe à 25.0.5.1 (ligne de GraalVM 25), dans le catalogue de versions ; OpenTelemetry
  à 1.69.1 (GHSA-ccrj-gw8r-854m et GHSA-rcgg-9c38-7xpx, déni de service par `tracestate`/`baggage`).
- Correction (maps persistantes) : un membre absent plus longtemps que `tombstoneTtl` ne fait plus
  revenir les entrées supprimées : tant qu'il n'a pas décidé de garder ou jeter ses copies, il
  refuse de donner ou de recevoir une copie, et au redémarrage complet son retard est mesuré aussi
  contre les membres déjà prêts. `clear()` d'une map persistante laisse une marque de suppression
  par entrée : un membre arrêté pendant le `clear()` ne fait plus revenir la map. Un `fsync` raté
  rend le journal du membre inutilisable (écritures persistantes refusées jusqu'au redémarrage) et
  l'écriture refusée ne revient plus au redémarrage. En `none`, un instantané est synchronisé avant
  de supprimer ses journaux ; deux instantanés au plus s'écrivent à la fois. `restoreMaps` : une
  suppression faite depuis la sauvegarde ne tient que `tombstoneTtl` (documenté).
- Performance (maps persistantes) : en `persistenceSync=interval` (défaut), une écriture n'attend
  plus le `fsync` périodique de son journal ; elle attend en mémoire et part dès sa fin. Au niveau
  du journal, 4 à 6 fois plus d'écritures par seconde, autant qu'en `none`. Un `kill -9` peut
  perdre les écritures faites pendant ce `fsync` (quelques millisecondes).
- Fichiers : `LegioFiles.newReadChannel(chemin)` ouvre un canal en lecture dont la taille et les
  octets viennent de la même version, même si le fichier est remplacé entre-temps.
- Sécurité : sans secret de cluster ni TLS, un nœud n'écoute plus que sur `127.0.0.1` et refuse de
  démarrer s'il devrait écouter, s'annoncer ou chercher un seed hors de la boucle locale : tout hôte
  du réseau aurait pu y exécuter du code. Pour plusieurs machines, Docker ou Kubernetes, donnez un
  `LEGIO_CLUSTER_SECRET` (chart : `security.clusterSecret`) ; `LEGIO_INSECURE=true` (chart :
  `security.insecure`) lève le refus sur un réseau de confiance, avec un avertissement. La
  désérialisation Java (valeurs, tâches, traitements, erreurs) n'accepte plus que le JDK, Legio, les
  applications déployées, les types enregistrés et `LEGIO_JAVA_SERIALIZATION_ALLOW` : une application
  dont les tâches ou valeurs sérialisables sont dans ses propres paquets les y ajoute. Une tâche dont
  l'appelant n'est pas dans la vue des membres est refusée.
- Correction : streaming exactement une fois, une sous-tâche arrivée au bout de ses splits
  committait ses derniers éléments hors checkpoint ; une panne avant le checkpoint suivant les faisait
  committer une seconde fois. Ils sont désormais préparés au checkpoint suivant et committés à sa
  complétion, et un job borné ne passe `FINISHED` qu'après ce checkpoint final : il finit jusqu'à un
  intervalle de checkpoint plus tard qu'avant.
- Correction, streaming : `TopicStreamSource.fromNewest()` part du prochain message publié après le
  démarrage du job, même après une reprise avant le premier checkpoint ; avant, la reprise repartait
  du sommet du topic à ce moment-là et sautait tout ce qui avait été publié entre-temps. Chaque split
  garde les octets de sa première liste (`splits/<id>` dans `__legio.stream.jobs`).
- Correction, membres : la tombe d'un membre parti ou mort pouvait ne jamais être oubliée. Chaque
  membre l'oubliait au bout de 10 délais de suspicion puis la réapprenait aussitôt d'un autre, qui la
  gardait encore, comme une tombe neuve : `clusterInfo().members()` gardait l'ancien membre. Une tombe
  oubliée est désormais retenue, hors de la liste, un délai de rétention de plus.
- Correction : un téléchargement interrompu (bloc perdu côté serveur, connexion coupée) ne remplace
  plus la copie locale. Le serveur et la console web annoncent `Content-Length`. La CLI, la console
  et `Nuntius.download` écrivent dans un temporaire voisin et ne remplacent la destination, par
  déplacement atomique, qu’une fois la taille complète reçue. Un client qui annule un
  téléchargement est journalisé en `debug`, sans trace.
- Déploiement durci : l'image tourne en uid/gid 1000 ; compose en lecture seule, sans capability,
  API publiée sur `127.0.0.1` seulement, sonde de santé sans `curl` (absent de l'image) ; le chart
  tire un secret de cluster (Secret gardé ; sans lui ni TLS, il refuse sauf `security.insecure`),
  monte chaque secret en fichier (`LEGIO_*_FILE`, lu par `legio-server`) au lieu de variables,
  refuse des jetons HTTP sans HTTPS et un `NodePort`/`LoadBalancer` sans jeton, ne publie plus le
  port HTTP sur le Service headless et propose une NetworkPolicy (`networkPolicy.enabled`) ;
  `LEGIO_JMX` et `legio.jmx` valent `false` par défaut. `ArrowPython` lance Python isolé (`-I`),
  dans un répertoire privé et sans les variables du nœud.
- Compatibilité : la CLI et `Nuntius.download` refusent désormais un téléchargement dont la réponse
  n’a pas de `Content-Length`. C’est le cas d’un serveur antérieur à ce changement, ou d’un proxy
  qui retire la longueur. Mettre à jour les serveurs avant les clients ; le message d’erreur
  l’indique.
- Performance (maps) : `size()` et `isEmpty()` d'une map dont aucune entrée n'a de durée de vie,
  `info()`, `/metrics` et la console lisent des compteurs tenus par le stockage (entrées, octets,
  entrées à durée de vie) au lieu de parcourir les entrées : moins de 5 ms au lieu de 30 à 570 ms
  pour un million d'entrées. L'anti-entropie garde ses empreintes par plage et ne relit que les
  plages modifiées (une partition sur dix est vérifiée en entier à chaque tour) et tourne sur son
  propre fil ; le store des blocs ne copie plus les valeurs pour lister les versions.
- Sécurité : un pair ne peut plus faire allouer au nœud plus que ce qu'il envoie. Chaque longueur
  lue dans un message (tableau d'octets, liste, compteur) est bornée par les octets restants ; le
  corps d'une trame est alloué au fil de la lecture ; un message trop grand est refusé à l'envoi ;
  une `OutOfMemoryError` en décodant un message le fait échouer sans arrêter le nœud. Les index des
  stores sur le tas et hors tas utilisent un hachage à graine (SipHash-2-4, `spi.KeyHash`) : 50 000
  clés choisies pour partager un `Arrays.hashCode` s'insèrent aussi vite que des clés ordinaires.
  Compatibilité : une longueur négative autre que −1 (absent) est désormais refusée.
- Windows : scripts `scripts\windows\` pour lancer un serveur, un cluster local et la console ;
  ils évitent le port multicast quand Windows le réserve.
- Performance : le transport TCP partage le flush entre les écritures concurrentes d'une
  connexion (un appel système pour une rafale au lieu d'un par message) et ne crée qu'un minuteur
  par requête vers un pair déjà connecté. Les get distants à 64 threads et plus vont environ deux
  fois plus vite ; une requête isolée garde la même latence.
- Transport : un message entre membres est limité à `maxMessageBytes` (64 Mio par défaut, de 16 Mio
  à 1 Gio, `LEGIO_MAX_MESSAGE_BYTES`) au lieu de 512 Mio ; une trame annoncée plus grande ferme la
  connexion sans être lue. Ce qui grandit avec les données voyage par morceaux : réponses de lots
  (`putAll`, `executeOnEntries`), listes d'entrées, événements, état des maps répliquées, plages
  réparées par l'anti-entropie, plages de blocs de shuffle (8 Mio au plus par réponse). Une entrée de map, une tâche, son résultat ou une
  commande CP trop gros est refusé tout de suite avec un message qui nomme le réglage, au lieu de
  rester sans réponse.
- Maps : `LegioMap.putChecked`, `replaceChecked` et `removeChecked`, `ReplicatedMap.putChecked`
  et `removeChecked` n'écrivent que si la valeur en place est du type donné, en une étape atomique.
  Les routes texte du serveur et les consoles s'en servent : une valeur d'un autre type, ou d'une
  classe inconnue du serveur, donne HTTP 409 (erreur 3 en console) et reste intacte, au lieu d'un
  500 ou d'un 503 après l'avoir modifiée.
- Correction (write-behind) : un arrêt propre pendant un passage périodique ne stockait pas la
  file restante ; il attend désormais la fin du passage puis stocke tout. Un lot qui aboutit sur un
  ancien primaire après un rééquilibrage ne laisse plus une valeur ancienne dans la base : le
  primaire du moment remet en file la valeur courante. Un passage ne lit plus que les clés dues
  (ordre des échéances tenu en mémoire), plus les files entières et leurs marqueurs dix fois par
  seconde.
- Correction : `replace(k, ancienne, nouvelle)` et `remove(k, v)` d'une map chiffrée avec near cache
  comparaient la valeur gardée dans le cache, éventuellement périmée ; ils lisent le primaire.
- Correction (migrations) : une copie de partition ne devient plus `ACTIVE` avant d'avoir reçu
  toutes ses données. Avant, une grosse partition qui ne traversait pas le réseau en
  `callTimeout / 2` laissait une copie déclarée saine mais incomplète. Les copies voyagent
  désormais par morceaux d'au plus 1 Mio, chacun redemandé s'il tarde, 32 transferts au plus à
  la fois par membre, fusionnés hors du fil de lecture du réseau ; seules les plages Merkle qui
  diffèrent voyagent. La source ne lit les valeurs (blocs de fichiers compris) qu'au moment
  d'envoyer chaque morceau : une partition plus grosse que le tas se transfère sans
  `OutOfMemoryError`. Une copie que le store du receveur ne peut pas tenir entière (store plein)
  sert ce qu'elle tient mais ne compte pas comme copie, ne sert pas les clés qui lui manquent
  (seuls `set` et `delete` passent : supprimer des fichiers libère la place) et les retire jusqu'à
  ce qu'il y ait de la place ; un départ ne lâche plus une copie que le receveur n'a gardée qu'en
  partie. Un primaire qui garde sa place quand un membre arrive ne repasse plus
  `SYNCING` (ses écritures continuent). Un arrêt propre n'envoie à chaque propriétaire que ce qui
  lui manque. Les indices de reprise sont bornés à 65 536 par membre (au-delà, l'anti-entropie
  répare) et rejoués par lots de 4 096 par seconde au lieu de 128. Les messages `Pull`, `Copy` et
  `HandOff` changent de format, et un message `Digest` apparaît.
- Configuration : une variable booléenne (`LEGIO_FILES_SYNC`, `LEGIO_MULTICAST`, `LEGIO_UI`…) vaut
  `true` ou `false`, casse ignorée ; toute autre valeur (`1`, `yes`, `on`…) fait refuser le démarrage
  avec le nom de la variable, au lieu d'être lue comme `false` (`LEGIO_FILES_SYNC=1` coupait le
  `fsync`). `build()` refuse aussi les délais nuls ou négatifs (`callTimeout`, `operationTimeout`,
  `tombstoneTtl`, `joinWait` négatif), un port multicast hors de 1–65535 et un groupe qui n'est pas
  une adresse multicast ; une valeur illisible d'une variable (`LEGIO_PORT=abc`) nomme la variable.
- Streaming : une fenêtre restaurée reprend au watermark de son checkpoint (une fenêtre tirée avant
  une panne ne l'est plus une seconde fois, un élément en retard le reste) ; un élément en désordre
  qui tombe dans une session encore ouverte la rejoint au lieu d'être compté en retard. Les sinks
  effacent au redémarrage ce que leurs écrivains morts avaient préparé sans commit (nouveau
  `StreamSink.Writer.recover`, fichiers `.pending` de `FileStreamSink`) et abandonnent (`abort`) ces
  préparations quand le job est annulé ou échoue. Les snapshots de streams changent de format.
- Performance : le résultat d'un `collect` ne passe plus par l'état du job (map réservée
  `__legio.dataset.results`, par morceaux de 256 Kio, relus à la fin par le soumetteur) et le plan n'y
  est plus renvoyé à chaque vague ni à chaque renouvellement du bail (`__legio.dataset.plans`, écrit
  une fois). Un `collect` de 4 Mio sur un plan de 1 Mio écrivait 4 états de 5,2 Mio au plus (12,6 Mio
  en tout) ; il en écrit 4 de 816 octets au plus. Format de `JobState` et de la réponse d'une tâche
  changé.
- Performance : un stream qui lit un topic ne rapporte plus que les messages qui lui manquent (lecture
  sur le primaire, `MapOperation.BufferRead`), et `TopicStreamSink` publie par lots de 256 en une
  opération (`ReliableTopic.publishAll`) : 1 000 éléments de 1 Kio passaient 3 à 13 s, contre
  quelques dizaines de ms. Les morceaux d'un snapshot de checkpoint sont écrits huit à la fois.
- Correction : sous Windows, un gros transfert entre deux nœuds (fichier de 10 Mio, réplication)
  pouvait bloquer une connexion pour de bon, et l'arrêt du nœud avec elle. La boucle de lecture de
  chaque connexion tourne désormais sur un thread plateforme.
- Correction : un fichier Parquet malformé (pied qui annonce 2^31−1 lignes, page Snappy ou gzip
  qui annonce des gigaoctets, pied Thrift imbriqué sans fin, champ d'un autre type) arrêtait la
  JVM du membre qui le lisait (`OutOfMemoryError` sous `-XX:+ExitOnOutOfMemoryError`,
  `StackOverflowError`). Chaque taille lue est vérifiée avant l'allocation, contre la taille du
  fichier, ce que les octets compressés peuvent donner et `ParquetLimits` (valeurs par row group,
  octets par page ; par défaut selon le tas du membre). Le fichier échoue avec une
  `ParquetFormatException` : la tâche et le job échouent, le membre continue.
  `ParquetSource.limits(...)` et `ParquetFile.open(chemin, limites)` changent les plafonds.
- Parquet, mémoire : le lecteur décodait chaque row group en entier, toutes colonnes comprises. Il
  décode désormais page par page, à mesure que les lignes sont lues, et `ParquetSource.columns(...)`
  (ou `ParquetFile.rows(colonnes, filtre)`) ne lit que les colonnes demandées, plus celles du filtre.
  Sur un fichier de 507 Mo (6 millions de lignes, 7 colonnes, row groups d'un million de lignes),
  lire une colonne passe d'un tas minimal de 1 Gio (`OutOfMemoryError` à 512 Mio) à 32 Mio, et
  de 20 à 3,5 s environ. `ParquetLimits` borne désormais les valeurs d'une page
  (`maxPageValues`) au lieu de celles d'un row group. `ParquetFile.read(rowGroup, filtre)` devient
  `rows(rowGroup, colonnes, filtre)`, un itérateur.
- Correction : les formulaires de la console web (`legio-console --ui`) traitent chaque saisie
  comme une donnée. Une clé ou une valeur `--help`, `-x` ou `-42`, un nom de map, de structure ou
  de fichier commençant par `-` ne sont plus pris pour des options : la page place `--` avant ce qui
  a été tapé. La capacité saisie pour une file ou un topic est aussi prise en compte dès le clic.
- Correction (fichiers et datasets) : `Files.move` d'un répertoire non vide vers une autre
  arborescence Legio lève `DirectoryNotEmptyException` avant d'écrire, au lieu de remplacer la
  cible par un répertoire vide puis d'échouer. `reduceByKey` plie les valeurs d'une clé dans
  l'ordre du dataset (blocs de shuffle lus dans l'ordre des partitions de map) : une fonction
  associative non commutative donne le même résultat quel que soit le placement. CSV : un type
  s'applique aux colonnes générées `c0`, `c1`… (largeur fixée par le premier enregistrement), une
  ligne `null` d'une colonne unique écrite par `CsvSink` revient, un enregistrement de plus de
  `maxRecordChars` caractères fait échouer la tâche. `FileStreamSource` ne suit plus les liens
  symboliques, borne ses lignes (`maxLineBytes`, 1 Mio) et refuse un nom de fichier relu d'un
  checkpoint qui sortirait du répertoire, comme `FileStreamSink` ; `CsvSource` et `ParquetSource`
  ne lisent plus les liens d'un répertoire.
- Datasets, mémoire : une tâche de réduction chargeait sur le tas les blocs entiers de sa partition
  (lecture locale ou message `Blocks`), au-delà du budget `shuffleMemory`. Elle les lit maintenant par
  plages, à mesure de la fusion par curseurs, dans sa part du budget (`shuffleMemory /
  taskConcurrency`, de 4 Kio à 1 Mio par bloc) : une partition de 300 Mio passe dans un tas de
  128 Mio, qui s'arrêtait avant sur `OutOfMemoryError`. Un bloc perdu en cours de lecture fait
  recalculer sa sortie, comme un bloc absent. `FetchBlocks` et `Blocks` portent décalages et tailles.
- Correction : une sauvegarde figée faisait rejouer par l'appelant une opération déjà appliquée
  (`putIfAbsent` qui rendait sa propre valeur, `merge` ou `executeOnKey` comptés deux fois). Le
  primaire n'attend plus ses sauvegardes que `callTimeout / 2` sans niveau explicite, et une
  écriture dont la réponse se perd lève `UnknownOutcomeException` au lieu d'être renvoyée (sauf `set`).
- Correction (maps) : `executeOnEntries` et `executeOnKeys` échouaient puis rejouaient le
  traitement dès quelques milliers d'entrées. Chaque membre rend sa part après un quart de
  `callTimeout` et la suite repart de la clé où il s'est arrêté ; les sauvegardes du lot sont
  attendues ensemble. Un membre muet après avoir reçu sa part donne `UnknownOutcomeException`, jamais
  une seconde exécution.
- Correction (maps) : `replace(k, ancienne, nouvelle)` et `remove(k, v)` comparent par `equals` quand
  les octets diffèrent : `compute` et `merge` ne bouclent plus sur une valeur dont la sérialisation
  n'est pas unique (`HashSet` dans un objet `Serializable`).
- Correction (événements) : un événement retiré d'une file d'abonné pleine, ou la dernière écriture
  répliquée d'un primaire tombé avant de l'annoncer, est signalé par `onLost` même si la partition
  ne change plus. Un écouteur en retard de 10 000 appels ne fait plus grossir le tas : le primaire
  garde les événements, puis signale ce qu'il retire.
- Correction : une première tentative de `set` retenue sur le réseau n'écrase plus une écriture
  acquittée depuis, et un `set` renvoyé après une réponse perdue ne produit plus de second
  événement `UPDATED`.
- Correction, mode CP : un `lock()` ou un `acquire()` en échec (délai dépassé alors que la commande
  s'était appliquée, thread interrompu pendant l'attente) laissait le verrou ou les permis pris
  tant que le membre vivait, ou faisait fermer comme inactive la session qui tenait le verrou d'un
  autre thread. Le membre rend désormais en arrière-plan ce qui a pu lui être accordé
  (`CANCEL`), et compte ses prises dès leur accord. Une prise rejouée après l'expiration de sa
  session ne rend plus l'ancien jeton comme un succès. La session d'un membre mort expire même si
  les membres vivants ont un `cpSessionTtl` plus long. Chaque session porte un secret : un autre
  membre ne peut plus libérer ses verrous. Un terme Raft ou une époque de partition au-delà de
  2^62 venu d'un pair est refusé, un snapshot illisible ou démesuré aussi.
- Mode CP : un `lock()` ou un `acquire()` qui attend prend place dans une file du groupe au lieu de
  redemander en boucle : une seule commande Raft par attente, servie dans l'ordre d'arrivée dès la
  libération, et le leader prévient le membre sans entrée de journal (`RaftGroup.watch`). Sous
  contention le débit ne s'effondre plus (128 threads sur un verrou : 41 → 658 ops/s en mémoire,
  10 → 50 ops/s sur disque ; attente maximale 50 s → 0,6 s).
