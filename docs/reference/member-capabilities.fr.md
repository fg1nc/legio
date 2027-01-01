[Guide de Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](member-capabilities.md)

<!-- À garder synchronisé avec member-capabilities.md. -->

# Services et capacités des membres

Pour lancer deux membres, suivez le [guide de démarrage](../guides/getting-started.fr.md).

**Première réalisation.** Le [service d’écho](../../legio-service-test/README.fr.md)
met en œuvre la découverte par membre et l’aller-retour entre deux JVM. Les services
annoncent directement leurs couples nom/version via SWIM, dans un attribut borné.

**Calcul et Dataset.** [Le calcul](../../legio-compute/README.fr.md) et
[Dataset](../../legio-dataset/README.fr.md) sont désormais des fournisseurs activés par membre.
Le test `:legio-dataset:moduleSmoke` reproduit le comptage à trois JVM et une lecture
avec transformation. Le module client contient le planificateur et les contrats Dataset.

**Reprise Dataset.** [La coordination](../../legio-coordination/README.fr.md)
attribue les mandats aux exécuteurs. Les appels [`countRecoverable` et `collectRecoverable`](../../legio-dataset/README.fr.md#reprendre-un-job-après-la-perte-de-c)
activent cette garantie pour les lectures rejouables. Les actions suivies ordinaires
gardent leur comportement antérieur. Le consensus Raft est fourni par [`legio-raft`](../../legio-raft/README.fr.md).

**Streaming.** [`legio-stream`](../../legio-stream/README.fr.md) exécute les flux
sur les membres qui activent `Streams.SERVICE`. Les membres de stockage restent
en dehors des barrières. Avec les votants CP configurés, le registre arbitre la
reprise entre exécuteurs et la validation des checkpoints.

**Fichiers.** [`legio-files`](../../legio-files/README.fr.md) fournit le système de fichiers
`legio:` et les arborescences sur les membres qui activent `LegioFiles.SERVICE`.
Les copies des blocs peuvent migrer alors que tous les clients Fichiers sont arrêtés.

**Premier déploiement.** Le [parcours à trois JVM](../../scripts/qualification/first-cluster/README.fr.md)
utilise les artefacts publiés localement. A et B stockent les données. C cumule
Dataset et Fichiers pour exécuter SQL sur un fichier Parquet.

**Placement selon les capacités.** Les exécuteurs publient les contrats des
connecteurs installés avec leur service. Le coordinateur recherche les capacités
requises sur **un même processus**. Il vérifie chaque étape Dataset séparément.
Pour Streaming, chaque participant reçoit le plan entier et doit donc réunir les
capacités des sources et des destinations du flux, y compris les sorties tardives.

Utilisez une même version des modules sur tous les membres. Les plans Dataset
passent au format 2 et les états des jobs Streaming au format 4. Le premier
déploiement part d’un cluster neuf, sans reprise de jobs d’une ancienne version.

### Soumission à distance

Un membre de données ou un membre léger peut soumettre un plan et suivre son
exécution sans installer les moteurs. Il rejoint le cluster avec les mêmes
paramètres de transport que les autres membres. Chaque client dépend du cœur et de son API.

| Usage | Dépendance du demandeur | Point d’entrée |
|---|---|---|
| Exécuter un plan fini ou interroger une map | [`legio-dataset-client`](../../legio-dataset-client/README.fr.md) | `DatasetClient.connect(node)` |
| Lancer, suivre ou arrêter un flux | [`legio-stream-client`](../../legio-stream-client/README.fr.md) | `StreamClient.connect(node)` |

Les appels `Datasets.on(node)`, `Streams.on(node)` et `LegioFiles.on(node, ...)` nécessitent
toujours le service local correspondant. Le [test à deux JVM](../../legio-service-test/README.fr.md#soumission-sans-moteur-local)
vérifie la soumission avec seulement le cœur, l’API et les deux clients côté demandeur.
Un appel perdu peut avoir produit des effets. Le client ne réessaie pas automatiquement.
Une action Dataset avec reprise distingue l’acceptation par la majorité et
l’observation de la décision. Le même identifiant et le même plan permettent de
retrouver cette décision sur un autre exécuteur.

### Façades et contrats

Pour une première installation, choisissez le rôle de chaque JVM. Les dépendances
Gradle et Maven des moteurs apportent leur façade. Activez le service sur le membre
qui doit l’exécuter avec `LegioConfig.builder().service(...)`.

| Rôle | Artefact direct | Paquet à importer | Appel sur un membre démarré |
|---|---|---|---|
| Stockage | `legio` | `io.fginc.legio` | `node.memberMap("prix")` |
| Calcul fini local | `legio-dataset` | `io.fginc.legio.dataset.api` | `Datasets.on(node)` après activation de `Datasets.SERVICE` |
| Flux local | `legio-stream` | `io.fginc.legio.stream.api` | `Streams.on(node)` après activation de `Streams.SERVICE` |
| Arborescence et NIO | `legio-files` | `io.fginc.legio.files.api` | `LegioFiles.on(node, "docs")` et `LegioFiles.fileSystem(node)` après activation de `LegioFiles.SERVICE` |

Les deux clients de soumission ci-dessus contiennent les plans, les contrats
d’exécution et le code Java de leur domaine. Un flux ne dépend pas du client
Dataset. Le module [legio-operations-api](../../legio-operations-api/README.fr.md)
fournit les vues Java 17 sur un membre ou sur Nuntius. Un membre de stockage
seul ne charge aucun de ces modules. L’appel local échoue si le service manque.

```java
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.DatasetOptions;
import io.fginc.legio.dataset.api.Datasets;

var config = LegioConfig.builder()
        .service(Datasets.SERVICE)
        .option(DatasetOptions.SHUFFLE_MEMORY, 64L << 20)
        .build();
try (var node = LegioNode.start(config)) {
    long total = Datasets.on(node).range(0, 100, 4).count();
}
```

Choisissez les options Dataset avec `DatasetOptions.SHUFFLE_DIR` et
`DatasetOptions.ADAPTIVE`. Pour les checkpoints, utilisez
`StreamOptions.CHECKPOINT_INTERVAL` et `StreamOptions.CHECKPOINT_TIMEOUT`.
Les modules installés lisent les variables d’environnement correspondantes.
Pour une arborescence, utilisez `storagePolicy("docs", FileTreeConfig.builder().build())`.

Ces changements supposent un **cluster neuf**. Les types des plans sérialisés
changent de paquet et les maps de contrôle utilisent désormais
`__legio.service:<service>/`. Ne réutilisez pas les anciens états de jobs.
Le cœur applique la même règle à tous les services pendant la maintenance.
Les écritures de contrôle peuvent se terminer, les écritures applicatives
sont refusées et le mode passif bloque les deux.

### Ce qui reste local

La préparation locale d’une requête SQL sur `legio:` nécessite Fichiers pour
consulter les métadonnées. Le demandeur et les exécuteurs qui lisent ce fichier
doivent posséder les modules requis. Une étape sans accès aux fichiers peut être
confiée à un autre exécuteur. Le [parcours à cinq JVM](../../scripts/qualification/first-cluster/README.fr.md#placement-à-cinq-jvm)
vérifie cette configuration avec des ensembles de JAR différents.
[Une sixième JVM](../../scripts/qualification/first-cluster/README.fr.md#soumission-sql-à-six-jvm)
peut préparer la requête et en lire le résultat sans exécuter de tâche.

## Comment une opération trouve ses exécutants

Une **capacité** désigne une opération qu’un membre peut servir à distance, avec
un identifiant stable et une version de contrat. La présence d’un module, le rôle de
stockage et la disponibilité instantanée sont trois informations indépendantes.

| Opération demandée | Où les capacités doivent-elles être présentes ? | Si un élément manque |
|---|---|---|
| Lire ou écrire une clé | Sur les détenteurs des partitions selon la cohérence demandée | Appliquer les règles de copie et de quorum de la map. |
| Compter une map | Un coordinateur Dataset et au moins un exécuteur Dataset, éventuellement sur le même membre | Refuser avant la création du job. Aucun déplacement de partition. |
| Interroger du Parquet sur `legio:/` avec SQL Studio | Planification SQL sur le demandeur, moteur Dataset disponible et lecture Parquet et Files réunies sur chaque tâche de lecture | Nommer la combinaison manquante avant de lancer les tâches. |
| Consommer Kafka avec reprise | Moteur Streaming et connecteur sur les lecteurs, stockage des checkpoints et coordination de la reprise | Refuser la garantie demandée si la chaîne est incomplète. Aucune consommation anticipée. |

Par exemple, disposer de Parquet sur C et de Files sur D ne suffit pas pour affecter
une tâche qui a besoin des deux à la fois. Chaque module décrit les exigences de
ses tâches. Le cœur ne connaît aucun de ces noms.

### Capacités fournies par les connecteurs

Un [descripteur de connecteur](../../legio-core/src/main/java/io/fginc/legio/spi/Connector.java)
annonce un contrat versionné sous le nom du service. Le descripteur est découvert
avec `ServiceLoader`. Seul un service activé sur le membre publie les contrats
de ses connecteurs. La présence d’un JAR ne démarre aucun service.

| Travail | Exigences de placement |
|---|---|
| Étape Dataset ordinaire | `dataset@1` |
| Lecture ou écriture CSV, JDBC ou Parquet | Dataset et le contrat correspondant, `dataset.csv@1`, `dataset.jdbc@1` ou `dataset.parquet@1` |
| Étape SQL | Dataset et `dataset.sql@1`, plus les exigences des connecteurs de l’étape |
| Flux Kafka | `stream@1` et `stream.kafka@1` |
| Accès à `legio:` | `files@1` en plus des autres exigences du traitement |

Ces annonces vérifient la disponibilité du code. Elles ne garantissent ni
l’accès aux données, ni la présence du pilote d’une base donnée, ni la connexion
à un courtier Kafka. Les classes applicatives restent à installer sur les
membres qui les exécutent.

### Découverte et contrôle à la réception

1. **Adhésion.** Vérifier l’identité du cluster et la version du protocole de base
   avant l’entrée dans le placement. Pour la première livraison, déployer une version
   commune du cœur. Une différence de modules est normale.
2. **Annonce.** Chaque processus publie l’UUID du membre, sa génération de démarrage,
   une révision et les capacités prêtes. SWIM peut transporter la révision et permettre
   de récupérer une description bornée à la demande. Un redémarrage invalide les
   annonces précédentes. Une annonce absente laisse les capacités facultatives inconnues.
3. **Choix.** Le demandeur vérifie les exigences de chaque tâche et la version exacte
   de chaque contrat utilisé. Il écarte les membres en maintenance pour les nouveaux
   travaux. Il attend au plus le délai de l’appel si la découverte est incomplète.
4. **Réception.** Avant tout effet, la cible vérifie sa génération, le service, la
   version, son état et les autorisations de l’appelant. Une annonce périmée peut
   causer un refus. Elle ne donne aucun droit d’exécution.

La liste des exécuteurs peut changer sans modifier les propriétaires des clés.
La préparation d’un plan ne réserve pas les ressources. Une panne entre la
vérification et l’envoi reste possible.

## Qui reprend un travail

Le contrat de soumission distingue le calcul lié à un appel du travail qui doit
survivre à son coordinateur. L’utilisateur choisit cette garantie avant le lancement.

| Mode | Engagement | Si le coordinateur disparaît |
|---|---|---|
| Appel simple, par défaut | Le coordinateur suit l’appel. Une tâche de lecture peut être recalculée si les règles de sa source l’autorisent. Aucun groupe de consensus à configurer. | Le client reçoit un échec ou une issue inconnue et décide de relancer. Aucune reprise automatique du job complet. |
| Job avec reprise | Le moteur confirme l’acceptation après enregistrement de l’identifiant, du plan et des références aux données nécessaires à la reprise. | Un autre coordinateur compatible peut acquérir un nouveau mandat. En l’absence de candidat ou de majorité, la reprise attend. |

Un **mandat** est un numéro croissant attribué au responsable d’un job. Le registre
refuse toute validation portée par un numéro périmé. Le module de coordination fournit
la décision exclusive. Le moteur définit le contenu à enregistrer et les règles de reprise.

### Exemple de panne pendant un job avec reprise

A et B détiennent les données. C et D exécutent Dataset. Le service de coordination
est configuré sur trois membres pouvant aussi tenir d’autres rôles. Ces membres
conservent un registre des jobs à reprendre, interrogeable sans parcourir les maps
utilisateur. La configuration des votants est explicite et indépendante du placement.

1. C accepte le job sous l’identifiant stable fourni par le demandeur. Le registre associe cet identifiant
   au moteur, au plan conservé, au responsable C et au mandat 7. Un nouvel envoi
   du même identifiant et du même plan retrouve le job. Un plan différent est refusé.
2. C devient inaccessible. D consulte le registre et demande la responsabilité du
   job. Une majorité doit confirmer le transfert au mandat 8. Une suspicion SWIM
   suffit pour tenter la reprise, jamais pour l’accorder.
3. D repart du dernier état validé. La publication d’un résultat ou d’un checkpoint
   vérifie le mandat dans la même décision que la validation. Si C revient avec
   le mandat 7, il ne peut plus publier de résultat faisant autorité.
4. Si D est absent et que C reste inaccessible, le travail attend. L’arrivée d’un exécuteur compatible
   permet une nouvelle tentative. A et B continuent à servir les maps selon leurs
   garanties propres, même en cas d’indisponibilité du registre.

Les données volumineuses restent en dehors du registre. Le moteur écrit d’abord
les objets immuables, attend le niveau de réplication prévu, puis valide leurs
références. Une référence indisponible suspend la reprise. Les objets abandonnés
sont récupérés par le module propriétaire après vérification des références.

La reprise après panne d’un membre suppose des copies disponibles. Pour survivre à
l’arrêt simultané de toutes les JVM, le registre **et** les données référencées
doivent être persistants. Un mandat ne protège pas à lui seul un effet externe.
Une destination doit pouvoir rejeter les anciennes tentatives, dédupliquer ou
participer à un protocole transactionnel selon la garantie annoncée.

## Ce que chaque moteur prend en charge

**Collections.** Installez `legio-collections` sur tous les membres d’un cluster qui
utilise ces structures. Le fournisseur reçoit les mises à jour dès l’entrée du membre.
Seule l’ouverture d’une structure à copie locale ou la réception de changements
déclenche les échanges périodiques. Les files et topics utilisent les partitions
ordinaires et leurs sauvegardes. Un membre qui héberge uniquement des maps
partitionnées peut démarrer avec les deux JAR du cœur.

**Calcul.** Installer [`legio-compute`](../../legio-compute/README.fr.md) permet de préparer
une requête portable ou de déployer une application sans annoncer un exécuteur.
Un primaire équipé seulement du cœur sait appliquer une modification de texte sur
clé. Pour charger un processeur déployé, il lui faut aussi le module.
Activer `ClusterExecutor.SERVICE` démarre l’exécuteur et le suivi des jobs.
Les applications restent des données soumises aux règles d’écriture ordinaires.
Seul le registre des jobs utilise l’espace de contrôle du service de calcul.

**Dataset.** Le coordinateur découpe le plan et demande aux exécuteurs de lire les
partitions autorisées, localement ou à distance. Le cœur fournit une lecture paginée
bornée avec un indicateur de changement de propriétaire. Le moteur décide de relire
ou d’échouer selon le contrat de lecture. Un parcours de map modifiée en parallèle
ne constitue pas un instantané. Le moteur gère ses données intermédiaires et leur
recalcul. Le propriétaire d’une partition ne reçoit aucune classe de tâche à exécuter.

**Streaming.** Le coordinateur enregistre les participants et leurs tentatives pour
chaque génération du job. Seules ces tâches reçoivent les barrières et accusent
réception des checkpoints. Un changement de participants invalide le checkpoint
incomplet. La reprise utilise le dernier checkpoint validé, les positions de lecture
et les règles de la destination. Un membre qui réplique des octets ne participe
à aucune barrière.

**Fichiers.** Le module découpe les fichiers en blocs immuables et stocke leurs
octets dans des maps réservées. Il publie la liste ordonnée des blocs une fois leurs
copies confirmées. La réplication et les migrations portent sur des entrées ordinaires.
Le module vérifie l’intégrité à la lecture, signale les blocs manquants et récupère
les blocs inutilisés en tenant compte des lectures en cours. Les contrôles de capacité
du stockage portent sur les octets. Les diagnostics propres aux fichiers appartiennent
au module. Seules les JVM qui utilisent le système de fichiers installent le fournisseur
NIO. Il est donc possible de stocker des blocs sans charger `legio-files`.


## Tester le placement des calculs

Le [test du premier cluster](../../scripts/qualification/first-cluster/README.fr.md) vérifie la réplication et le placement des calculs sur plusieurs JVM.
