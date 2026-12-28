# Catalogue des fonctionnalités de Legio

[À planifier](#fonctionnalités-retenues-à-planifier) · [À instruire](#idées-à-instruire) · [Déjà orienté vers une version](#sujets-déjà-orientés-vers-une-version) · [Feuille de route](../ROADMAP.md)

Ce catalogue sert à choisir le contenu des prochaines versions. Il réunit les sujets ouverts
des guides, comparatifs, notes de conception et du code au **24 décembre 2026**.
Les liens renvoient au raisonnement détaillé. Les comparaisons avec d’autres produits
fournissent des hypothèses à tester.

**Comment lire les tableaux.** Une fonctionnalité retenue a déjà un objectif explicite dans
la feuille de route ou un engagement dans la documentation. Son architecture peut encore
changer. En cas de doute, l’idée reste dans la deuxième partie. La difficulté estime
l’effort de bout en bout, tests de panne, intégration et documentation compris.

| Difficulté | Repère pour le découpage |
|---|---|
| S | Modification locale avec une preuve simple |
| M | Plusieurs composants ou un banc de mesure reproductible |
| L | Contrat public, comportement distribué ou reprise à tester |
| XL | Plusieurs jalons avec des garanties de cohérence ou de compatibilité à définir |

**Pour préparer une version**, choisir une ligne et vérifier son dernier état dans le code.
Pour une idée, noter la décision et sa preuve avant de la déplacer parmi les fonctionnalités
retenues. Une fois la version choisie, ouvrir une issue, transférer la ligne dans la
[roadmap](../ROADMAP.md) et conserver son identifiant dans l’issue. Ne jamais réutiliser un identifiant.

## Fonctionnalités retenues à planifier

Ces entrées proviennent d’engagements explicites des guides, de la feuille de route
ou des jalons du calcul autonome.

| ID | Fonctionnalité | Description et bénéfice | Difficulté | Dépendance ou première preuve | Source |
|---|---|---|---|---|---|
| F01 | Chiffrement au repos par le nœud | Protéger les données persistantes, y compris les journaux et instantanés. | XL | Définir les clés de reprise et restaurer une sauvegarde après rotation. | [Persistance][disk] |
| F02 | Rechiffrement en arrière-plan | Migrer les anciennes valeurs vers une nouvelle clé sans interrompre les lectures. | L | Reprendre après coupure et conserver une écriture concurrente plus récente. | [Chiffrement][crypto] |
| F03 | Rotation des clés HMAC | Changer la clé qui détermine les identifiants de recherche des entrées chiffrées. | XL | Garantir une seule valeur visible pendant la migration et tester le retour arrière. | [Chiffrement][crypto] |
| F04 | Requêtes continues | Maintenir le résultat d’un prédicat à partir des événements de map filtrés. | L | Construire la vue initiale et la resynchroniser après perte d’un événement. | [Maps][maps] |
| F05 | Capture des changements (CDC) | Alimenter un consommateur externe à partir de mutations validées. | XL | Fixer l’ordre, la rétention et la reprise par partition après déconnexion. | [1.9][v19] |
| F07 | Opérateur Kubernetes | Automatiser les changements de taille, les interventions et la reprise autour du chart Helm. | XL | Tester une interruption de la réconciliation pendant un retrait. | [Helm][helm] |
| F08 | MultiMap | Associer plusieurs valeurs à une clé et retirer une valeur isolée. | M | Choisir le traitement des doublons et vérifier la réplication des retraits. | [Extensions][ext] |
| F09 | HyperLogLog | Estimer une cardinalité distincte en mémoire bornée. | M | Mesurer l’erreur après fusion de partitions avec recouvrement. | [Extensions][ext] |
| F10 | Collections de vecteurs | Stocker et rechercher des éléments par proximité. | XL | Choisir une distance et établir une référence exacte avant de sélectionner un index. | [Extensions][ext] |
| F11 | Arborescences persistantes | Retrouver noms, répertoires, manifestes et blocs après arrêt de toutes les JVM. | XL | Valider renommage, reprise et restauration cohérente des métadonnées et des blocs. | [Guide][disk] |
| F13 | Simulateur pour les applications | Publier un testkit permettant de rejouer une panne par graine dans une application cliente. | L | Stabiliser l’interface de simulation et publier une démo indépendante des classes internes. | [Démo][demo] |
| F14 | Tâches en cours par membre | Montrer les tâches de l’exécuteur en attente ou actives en complément des jobs Dataset. | M | Exposer des compteurs bornés sans afficher les arguments métier. | [Jalon 7][prod] |
| F16 | Reprise des calculs après arrêt complet | Retrouver plan, code, sources versionnées, résultats et étapes validées sur disque. | XL | Dépend de F15. Tester un arrêt après acceptation, pendant une étape et après publication. | [Jalon 3][jobs] |
| F17 | Graphe de tâches métier | Exécuter deux branches indépendantes puis assembler leurs résultats, au-delà des plans séquentiels. | L | Dépend de F15. Refuser les cycles et préserver les contributions validées après panne. | [Jalon 4][jobs] |

## Idées à instruire

La colonne « Dépendance ou première preuve » indique ce qu’il faut vérifier avant de retenir la fonctionnalité.
L’estimation porte sur une intégration utilisable. On peut commencer par un essai plus petit.

### Exploitation et données

| ID | Fonctionnalité | Description et bénéfice | Difficulté | Dépendance ou première preuve | Source |
|---|---|---|---|---|---|
| I02 | Relecture d’incident | Rejouer les changements de topologie et de charge sur une chronologie navigable. | L | Partir du [journal des incidents][history] et vérifier la fidélité avec des relevés manquants. | [Observatory][obs] |
| I03 | Mise à jour progressive des binaires | Installer une version et revenir en arrière en utilisant la maintenance par nœud. | XL | Définir provenance, compatibilité entre versions et retour arrière avant d’automatiser. | [Redémarrage][rolling] |
| I04 | Maintenance des votants Raft | Intervenir sur un serveur CP sans rendre son groupe indisponible. | XL | Définir le changement de composition et tester la perte du leader en cours d’intervention. | [Maintenance][maintenance] |
| I05 | Superviseur natif | Réduire la mémoire du processus qui relance le serveur autonome. | M | Comparer JVM et binaire natif sur les trois systèmes et vérifier les codes de sortie. | [Maintenance][maintenance] |
| I06 | Politique hors tas commune | Détecter un écart de stockage entre un primaire et ses copies et décider s’il faut l’interdire. | L | Essayer une grappe hétérogène et mesurer la capacité après promotion d’un secours. | [Hors tas][offheap] |
| I07 | Near cache d’objets immuables | Éviter la désérialisation à chaque lecture locale. | M | Définir la garantie d’immuabilité et mesurer le gain et le coût mémoire. | [Near cache][near] |
| I08 | Atomicité par affinité | Grouper les modifications de plusieurs clés d’une même partition hors des maps CP. | XL | Identifier un cas mal couvert par les transactions CP et définir la reprise après panne. | [Affinité][affinity] |
| I09 | Registre JCache distribué | Coordonner la découverte et la destruction d’un cache entre gestionnaires. | L | Tester deux gestionnaires actifs puis une reconnexion tardive. | [JCache][jcache] |
| I10 | Événements d’éviction JCache | Signaler les évictions imposées par la taille maximale. | M | Vérifier les attentes des utilisateurs et le contrat des écouteurs après migration. | [JCache][jcache] |
| I11 | Clients binaires ou compatibilité Redis | Réduire le coût des appels clients ou réutiliser un client existant. | XL | Comparer aux clients HTTP disponibles et chiffrer le coût de compatibilité. | [Grilles JVM][grid] |
| I12 | Transactions étendues | Étudier des transactions au-delà des maps CP, sans présupposer XA. | XL | Obtenir un scénario concret et mesurer le compromis entre isolation et disponibilité. | [Grilles JVM][grid] |
| I13 | Actualité des valeurs chiffrées | Détecter la restitution d’une ancienne valeur scellée pourtant valide. | XL | Définir une référence de version durable et le comportement après restauration. | [Chiffrement][crypto] |
| I14 | Évolution du dialogue entre pairs | Réexaminer l’ordre des preuves d’identité lors d’une future révision du protocole. | L | Définir les contraintes de compatibilité et le déploiement progressif. | [Sécurité][secu] |

### Calcul distribué et API Java

| ID | Fonctionnalité | Description et bénéfice | Difficulté | Dépendance ou première preuve | Source |
|---|---|---|---|---|---|
| I17 | Lot de tâches indépendantes | Soumettre, suivre et annuler un lot avec un résultat ou une erreur par élément. | L | Comparer une façade Dataset à un moteur dédié pour 10 000 tâches. | [JPPF][JPPF] |
| I18 | Paquets adaptatifs | Envoyer davantage de travail aux membres qui terminent plus vite. | M | Introduire un membre lent et comparer latence p95 et débit aux paquets fixes. | [JPPF][JPPF] |
| I19 | Priorités et quotas de calcul | Limiter les membres mobilisés, fixer une échéance et partager le cluster entre applications. | L | Lancer un lot massif avec un calcul interactif et vérifier qu’aucun ne reste bloqué. | [JPPF][JPPF] |
| I20 | Paramètres et résultats des lots | Diffuser les paramètres communs et restituer les résultats au fil de l’eau ou dans une map. | M | Réutiliser broadcast et borner le tas du client en cas de déconnexion. | [JPPF][JPPF] |
| I21 | Démo de calcul de risque | Découper le traitement par portefeuille ou par scénario. | M | Comparer aux résultats séquentiels sur un jeu figé sans effet métier. | [JPPF][JPPF] |
| I22 | Placement selon les ressources | Choisir un membre selon sa charge, la mémoire, les CPU ou un éventuel GPU. | L | Comparer à la répartition actuelle et mesurer les octets déplacés. | [Calcul][Calcul] |
| I23 | Vol de travail | Permettre à un membre libre de reprendre une tâche mobile. | L | Respecter l’affinité des clés et les affectations explicites. | [Calcul][Calcul] |
| I24 | Coordination répartie | Limiter la concentration des coordinateurs sur une JVM. | L | Soumettre plusieurs jobs lourds et tester une perte de coordinateur. | [Calcul][Calcul] |
| I25 | Fork/join distribué | Décomposer un calcul récursif puis réunir les résultats. | L | Trouver un cas qui profite du découpage malgré le coût réseau. | [Calcul][Calcul] |
| I26 | Acteurs distribués | Conserver un état et traiter les messages dans l’ordre pour chaque entité. | XL | Définir la livraison, le transfert d’état et le comportement pendant une partition réseau. | [Calcul][Calcul] |
| I27 | Barrières de synchronisation | Synchroniser les étapes des calculs itératifs. | L | Mesurer l’effet d’un membre retardataire sur un cas métier. | [Calcul][Calcul] |
| I28 | Réservation simultanée d’exécutants | Démarrer ensemble les tâches qui ont besoin de plusieurs emplacements. | L | Justifier la réservation et traiter l’expiration sans bloquer les autres jobs. | [Calcul][Calcul] |
| I29 | Serveur de paramètres | Partager des paramètres évolutifs entre itérations. | XL | Obtenir un cas d’usage compatible avec le périmètre de Legio. | [Calcul][Calcul] |

### Dataset et options SQL

| ID | Fonctionnalité | Description et bénéfice | Difficulté | Dépendance ou première preuve | Source |
|---|---|---|---|---|---|
| I30 | Projection et filtres supplémentaires | Lire moins de colonnes et de lignes sur JDBC et Parquet. `legio-sql` le fait [pour les deux](../legio-sql/README.md#filtres-appliqués-par-la-source) ; restent les index de pages Parquet. | L | Mesurer les octets lus à résultat égal, y compris les valeurs nulles. | [Dataset][Dataset] |
| I31 | Jointure par diffusion | Diffuser une petite table pour éviter la redistribution des deux côtés. `broadcastJoin` et `legio-sql` le font ; reste le choix automatique pour une map. | M | Connaître la taille d’une map avant le job, à faible coût. | [Dataset][Dataset] |
| I32 | Schéma typé et plan logique | Faire apparaître les réécritures déclaratives dans explain(). | XL | Préserver l’ordre des fonctions Java opaques et comparer les plans. | [Dataset][Dataset] |
| I33 | Exécution vectorisée Arrow | Traiter les données structurées par lots de colonnes. | L | Mesurer conversions, CPU et mémoire native sur un portefeuille réaliste. | [Dataset][Dataset] |
| I34 | Calcite vers Dataset | Traduire un sous-ensemble SQL en opérateurs Legio. [Filtrage, projection, agrégation et jointures](../legio-sql/README.md) disponibles. | XL | Valider le choix de stratégie de jointure sur trois membres. | [Calcite][Calcite] |
| I35 | DuckDB embarqué | Exécuter certains fragments SQL locaux en mémoire native. | L | Comparer Parquet et jointures à Dataset, conversions comprises. | [DuckDB][DuckDB] |
| I36 | Quack | Évaluer un accès distant à une instance DuckDB. | M | Identifier un besoin non couvert par les clients Legio et mesurer le coût du transport. | [DuckDB][DuckDB] |
| I37 | Duckherder | Comparer un autre mécanisme de distribution SQL à la coordination par Legio. | L | Mesurer processus, réseau et mémoire puis perdre le coordinateur en cours de calcul. | [DuckDB][DuckDB] |
| I38 | Traitement d’une clé dominante | Réduire le temps d’attente lorsqu’une clé concentre presque toutes les lignes. | L | Comparer la répartition actuelle à une réduction partielle associative sur une clé très fréquente. | [Spark][Spark] |
| I39 | Découpage des grands CSV | Paralléliser la lecture d’un même fichier lorsque le format le permet. | M | Comparer plusieurs fichiers au même volume et préserver les champs multilignes. | Lecture du code |

### Optimisations conditionnées par une mesure

| ID | Fonctionnalité | Description et bénéfice | Difficulté | Dépendance ou première preuve | Source |
|---|---|---|---|---|---|
| I40 | Reprise parallèle du journal | Réduire le temps de redémarrage à froid par partition. | L | Mesurer d’abord la contention des entrées-sorties sur disque cible. | Lecture du code |
| I41 | Validation groupée du journal | Amortir les synchronisations disque en mode persistant. | L | Réserver avant journalisation et vérifier chaque acquittement après panne. | [Architecture][Architecture] |
| I42 | Relance après changement de primaire | Ajuster l’attente fixe pendant une migration. | M | Comparer p99 et nombre d’appels avant de modifier les délais. | Lecture du code |
| I43 | Décodage des réponses TCP | Éviter de bloquer le lecteur réseau avec de grosses réponses. | L | Mesurer le blocage et vérifier l’ordre des opérations CP. | Lecture du code |
| I44 | Copies des grands messages | Réduire les allocations des tampons réseau et du journal. | M | Profiler à 10 Ko et 1 Mo avant de changer la propriété des tampons. | Lecture du code |
| I45 | Renouvellement des abonnements | Réduire le trafic lorsque les abonnements sont stables. | M | Mesurer le débit par abonné et la reprise après migration. | Lecture du code |
| I46 | Arènes et compaction hors tas | Réduire les pauses sous pression mémoire native. | L | Mesurer le temps sous verrou et les octets déplacés à capacité presque atteinte. | Lecture du code |
| I47 | Fenêtres de session | Borner les minuteries quand le temps événementiel ne progresse plus. | M | Mesurer la file et vérifier les éléments arrivés en retard. | Lecture du code |
| I48 | Listage de fichiers | Éviter de décoder plusieurs fois le même répertoire lors d’un parcours. | M | Comparer N et 2N enfants pendant des renommages concurrents. | Lecture du code |
| I49 | Écritures et libération de blocs | Grouper les appels pour les manifestes, références et blocs. | L | Compter les appels, tester le dernier lecteur et la synchronisation disque. | Lecture du code |
| I50 | Banc de fichiers réaliste | Mesurer séparément le coût du stockage et le gain de déduplication. | S | Ajouter des octets déterministes non répétitifs et publier le taux de déduplication. | Lecture du code |
| I51 | Lecture JDBC en volume | Vérifier la mémoire utilisée par un curseur PostgreSQL réel. | M | Mesurer le pic selon la taille de lecture et vérifier la fermeture anticipée. | Lecture du code |

## Sujets déjà orientés vers une version

Une cible d’étude ne vaut pas adoption d’une bibliothèque. Ces renvois évitent de compter
deux fois les mêmes travaux.

| Cible | Où suivre le travail | Limite de la décision |
|---|---|---|
| 1.2 | [Observatory et maintenance][obs] | Les outils d’exploitation sont livrés. La relecture complète d’un incident reste à instruire. |
| 1.2 | [Calcul autonome et démo VaR][calcul12] | Points 1, 2, 5 et 6. Le client quitte après le reçu. L’application fournit les entrées stables. Le point 3 est reporté. |
| 1.2 | [F15 · Contrat commun des calculs détachés](../legio-api/README.md#calcul-détaché) | Reçu, déduplication, droits et expiration partagés entre Java, HTTP, Python et CLI. La reprise après arrêt complet relève de F16. |
| 1.2 | [Streams distribués I15](../README.md#streams-distribués-sur-dataset) et [adaptateur ExecutorService I16](../README.md#exécuter-des-tâches-java-avec-executorservice) | Points 7 et 8, difficulté L pour chacun. Les deux API peuvent être développées en parallèle du calcul autonome. |
| 1.3 | [SQL avec Calcite](../legio-sql/README.md) | I34 est retenu : Calcite planifie, Dataset exécute. I35 à I37 restent à l’étude. |
| 1.3 | [F12 · Renouvellement TLS à chaud](../README.md#renouveler-les-certificats) | Certificats et autorités des membres et de l’API HTTPS, relus sans redémarrage. Couper les connexions d’une clé compromise demande encore un redémarrage. |
| 1.3 | [Perte du coordinateur d’un calcul détaché](CALCUL-AUTONOME.md#ce-qui-survit-déjà-à-une-panne) | Point 4. L’étape en cours est recalculée. Pendant une coupure, un seul côté poursuit. Garder les contributions déjà reçues n’est pas prévu. |

**Hors périmètre actuel.** Conserver la [décision explicite][excluded] pour le moteur SQL complet,
la génération de code façon Spark, l’apprentissage automatique, les graphes, le stockage par
niveaux (dont le cache Dataset sur plusieurs supports), XA, le cache Hibernate de second niveau
et les sessions web. Les [lots de tâches][JPPF] écartent aussi un pilote dédié et la compatibilité
directe avec JPPF. Pour réexaminer un de ces sujets, documenter d’abord le changement de périmètre.

[v19]: VERSIONS-STABLES.md#190--données-événementielles
[ext]: VERSIONS-STABLES.md#extensions-indépendantes-à-arbitrer
[disk]: guides/persistance.md
[crypto]: ../README.md#chiffrement
[maps]: ../README.md#écouteurs-dentrées
[helm]: ../charts/legio/README.md
[demo]: ../legio-examples/README.md#pas-encore-de-démo
[prod]: ../ROADMAP.md#jalon-7--production
[jobs]: CALCUL-AUTONOME.md#jalons
[calcul12]: ../ROADMAP.md#12--calcul-et-api-java
[obs]: ../ROADMAP.md#12--legio-observatory
[history]: guides/incidents.md
[rolling]: guides/rolling-restart.md
[maintenance]: guides/maintenance.md
[offheap]: ../legio-offheap/README.md
[near]: ../README.md#near-cache
[affinity]: ../README.md#clés-daffinité
[jcache]: ../legio-jcache/README.md#limites
[grid]: COMPARAISON.md
[secu]: ../README.md#sécurité
[JPPF]: LOTS-DE-TACHES.md
[Calcul]: CALCUL-AUTONOME.md#jalons
[Dataset]: CALCUL-AUTONOME.md#5-optimiser-les-traitements-structurés
[Calcite]: CALCUL-AUTONOME.md#apache-calcite-et-le-moteur-dataset
[DuckDB]: CALCUL-AUTONOME.md#sql-avec-duckdb-20-quack-et-duckherder
[Spark]: CALCUL-AUTONOME.md#comparaison-avec-spark
[Architecture]: ../ARCHITECTURE.md
[excluded]: ../ROADMAP.md#hors-périmètre
