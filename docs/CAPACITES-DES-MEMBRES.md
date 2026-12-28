# Concevoir le premier cluster Legio

**Architecture cible.** Ce document décrit la conception d’origine et ce qui en a été
réalisé. Les noms de modules et les appels proposés illustrent les
contrats à construire. Pour essayer la version disponible, suivre le
[guide de démarrage](guides/demarrage.md).

**Première réalisation.** Le [service d’écho](../legio-service-test/README.md)
met en œuvre la découverte par membre et l’aller-retour entre deux JVM. Les services
annoncent directement leurs couples nom/version via SWIM, dans un attribut borné.

**Calcul et Dataset.** [Le calcul](../legio-compute/README.md) et
[Dataset](../legio-dataset/README.md) sont désormais des fournisseurs activés par membre.
Le test `:legio-dataset:moduleSmoke` reproduit le comptage à trois JVM et une lecture
avec transformation. Le module client contient le planificateur et les contrats Dataset.

**Reprise Dataset.** [La coordination](../legio-coordination/README.md)
attribue les mandats aux exécuteurs. Les appels [`countRecoverable` et `collectRecoverable`](../legio-dataset/README.md#reprendre-un-job-après-la-perte-de-c)
activent cette garantie pour les lectures rejouables. Les actions suivies ordinaires
gardent leur comportement antérieur. Le consensus Raft est fourni par [`legio-raft`](../legio-raft/README.md).

**Streaming.** [`legio-stream`](../legio-stream/README.md) exécute les flux
sur les membres qui activent `Streams.SERVICE`. Les membres de stockage restent
en dehors des barrières. Avec les votants CP configurés, le registre arbitre la
reprise entre exécuteurs et la validation des checkpoints.

**Fichiers.** [`legio-files`](../legio-files/README.md) fournit le système de fichiers
`legio:` et les arborescences sur les membres qui activent `LegioFiles.SERVICE`.
Les copies des blocs peuvent migrer alors que tous les clients Fichiers sont arrêtés.

**Premier déploiement.** Le [parcours à trois JVM](../scripts/qualification/first-cluster/README.md)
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
| Exécuter un plan fini ou interroger une map | [`legio-dataset-client`](../legio-dataset-client/README.md) | `DatasetClient.connect(node)` |
| Lancer, suivre ou arrêter un flux | [`legio-stream-client`](../legio-stream-client/README.md) | `StreamClient.connect(node)` |

Les appels `Datasets.on(node)`, `Streams.on(node)` et `LegioFiles.on(node, ...)` nécessitent
toujours le service local correspondant. Le [test à deux JVM](../legio-service-test/README.md#soumission-sans-moteur-local)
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
Dataset. Le module [legio-operations-api](../legio-operations-api/README.md)
fournit les vues Java 21 sur un membre ou sur Nuntius. Un membre de stockage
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
confiée à un autre exécuteur. Le [parcours à cinq JVM](../scripts/qualification/first-cluster/README.md#placement-à-cinq-jvm)
vérifie cette configuration avec des ensembles de JAR différents.
[Une sixième JVM](../scripts/qualification/first-cluster/README.md#soumission-sql-à-six-jvm)
peut préparer la requête et en lire le résultat sans exécuter de tâche.

## Décision proposée

**Une dépendance, un appel, une map.** Le premier nœud sait stocker et répliquer des
clés et des valeurs. L’équipe ajoute ensuite du calcul, des flux ou des fichiers
sur les seuls membres qui en ont besoin. Elle peut aussi réunir tous ces rôles
dans une JVM.

Trois choix structurent la conception.

1. **Les maps seules constituent le démarrage par défaut.** Un JAR présent sur le
   chemin des classes n’active aucun moteur. Chaque service est activé explicitement.
2. **Les membres peuvent avoir des fonctions différentes dès le premier cluster.**
   Ils partagent le protocole du cœur. Chaque opération détermine quelles capacités
   doivent être réunies pour l’exécuter.
3. **Stocker un état et en être responsable sont deux fonctions distinctes.**
   Un nœud peut répliquer les octets d’un job sans connaître son plan. Seul un
   membre doté du moteur correspondant peut coordonner sa reprise.

La conception part d’un cluster neuf, sans données à convertir ni client déjà déployé.

[Premier essai](#du-premier-essai-au-premier-cluster) · [Modules](#découpage-des-modules) ·
[Reprise](#qui-reprend-un-travail) · [Première réalisation](#première-réalisation-et-critères-de-réussite)

## Du premier essai au premier cluster

### 1. Écrire une valeur

L’application ajoute `io.fginc.legio:legio`. Le code suivant illustre l’API cible.

```java
try (var node = LegioNode.start()) {
    var prix = node.map("prix");
    prix.put("pomme", "3");
    System.out.println(prix.get("pomme"));
}
```

Le programme affiche `3`. Par défaut, le membre écoute sur la boucle locale et
stocke en mémoire. Le diagnostic indique **un membre, une copie, aucune redondance**.
Un arrêt complet efface ces données. Aucun moteur de calcul, serveur HTTP, répertoire
de travail ou fournisseur de système de fichiers n’est nécessaire.

### 2. Vérifier la réplication

L’équipe lance A et B sur deux ports locaux avec la même identité de cluster.
Elle donne à B l’adresse de A et demande une copie de secours. B doit signaler
qu’il attend son pair si A est inaccessible. Il ne doit pas créer silencieusement
un second cluster. Une fois les deux copies confirmées, l’équipe arrête A et relit
`pomme` depuis B. Le diagnostic signale la perte de redondance jusqu’au retour de A.

### 3. Ajouter un calcul sans redéployer A et B

L’équipe démarre C avec Dataset activé et sans partitions de données. Elle lance
un comptage sur la map `prix`. C prépare et exécute le travail. A et B servent les
lectures à travers l’API des maps. Sur cette map stable, le résultat vaut `1`.

```mermaid
flowchart LR
    App["Application avec le client Dataset"] -->|soumet le comptage| C["C · Dataset"]
    C -->|lit les partitions| A["A · maps"]
    C -->|lit les partitions| B["B · maps"]
    A <-->|réplication| B
    D["D · Dataset facultatif"] -.->|peut aussi lire| B
```

Si C s’arrête, les maps restent accessibles. Sans autre moteur Dataset, un nouveau
comptage est refusé avec le motif « aucun exécuteur Dataset disponible ». Ajouter D
rend le calcul possible à nouveau. La reprise d’un travail déjà accepté dépend du
[contrat d’exécution](#qui-reprend-un-travail).

Pour un essai sur une seule machine, A peut aussi exécuter Dataset. Lorsqu’un moteur
est éloigné des données, il paie le coût des lectures réseau. Le planificateur préfère
un exécuteur proche des partitions quand plusieurs candidats conviennent.

## Découpage des modules

Le [guide de modularité](guidelines/modularite.md) fixe le périmètre du cœur.
Le choix d’un module répond à un besoin de l’application ou de l’exploitant.

| Besoin | Module cible | Responsabilité |
|---|---|---|
| Utiliser une map en Java | `legio-api` | Contrat portable Java 21 des maps, codecs et erreurs communs. |
| Héberger un membre | `legio-core`, publié sous `io.fginc.legio:legio` | Membre Java 25, appartenance, partitions, réplication, transport, sérialisation de base et opérations atomiques sur une clé. Dépend uniquement du JDK et de `legio-api`. |
| Former les groupes CP et répliquer le registre des moteurs | [`legio-raft`](../legio-raft/README.md) | Sur chaque membre configuré pour CP. Le registre exige des votants fixes. |
| Utiliser les structures CP | [`legio-cp`](../legio-cp/README.md) | Sessions, verrous à jeton, compteurs, sémaphores et transactions. Le registre privé des moteurs fonctionne aussi sur un votant sans ce module. |
| Sauvegarder et restaurer les maps persistantes | [`legio-backup`](../legio-backup/README.md) | Format, contrôle de toutes les partitions et restauration sur le membre qui lance l’opération. |
| Utiliser des structures distribuées | [`legio-collections`](../legio-collections/README.md) | Réplication intégrale des petites maps, compteurs et ensembles. Capacité, séquences et curseurs des files et topics. |
| Exécuter des tâches | `legio-compute` | Exécution bornée, tentatives et jobs nommés. Le même module fournit les requêtes portables et les applications Java. |
| Soumettre un traitement | `legio-dataset-client` ou `legio-stream-client` | Créer le plan, choisir un coordinateur et suivre le travail. |
| Traiter un ensemble fini | `legio-dataset` | Plans, placement des tâches, échanges intermédiaires et résultats. Utilise le calcul générique. |
| Traiter un flux | `legio-stream` | Sous-tâches, contrôle des débits, barrières et checkpoints. Peut fonctionner sans Dataset. |
| Partager des fichiers | `legio-files` | Arborescences, blocs, publication des versions et fournisseur NIO `legio:`. |
| Assurer une décision exclusive malgré une coupure | `legio-coordination` | Mandats et validation des changements de responsable. Facultatif pour les maps et le calcul simple. |

Les modules SQL, Parquet, Kafka, HTTP, console et les intégrations de frameworks
s’appuient sur les services qu’ils utilisent. Une application peut installer un
client de soumission sans embarquer le moteur. La console peut proposer une
distribution de démonstration complète, choisie explicitement au lancement.

### Une API par usage

- Le contrat portable commun expose les maps. L’API du membre ajoute le cycle de vie
  et l’observation du cluster. Aucune de ces deux interfaces ne référence de type
  Dataset, Streaming, SQL ou Files.
- Chaque module publie ses types et son point d’entrée. Par exemple, une application
  qui ajoute le client Dataset appelle `DatasetClient.connect(node)`. Elle peut
  soumettre à distance. Pour exécuter sur place, elle active en plus le moteur à la
  construction du membre.
- La distribution et l’activation sont distinctes. Le module Dataset peut apporter
  le JAR de calcul par dépendance transitive. Son activation déclare aussi le besoin
  de calcul local. Le démarrage résout et affiche cet ensemble avant d’ouvrir le port.
- Les options locales, comme le cache de lecture et le chiffrement applicatif, suivent
  la JVM qui les utilise. Elles n’imposent ni clés ni dépendances aux détenteurs des
  copies. Un travail qui nécessite de lire en clair doit être placé sur un exécuteur
  autorisé ou refusé.

Aucun paquet Java n’est partagé entre deux modules JPMS. Les dépendances vont des
extensions vers les contrats publics. Une dépendance vers `io.fginc.legio.internal` ou un
registre de moteurs connus dans le cœur ferait échouer la revue.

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

Un [descripteur de connecteur](../legio-core/src/main/java/io/fginc/legio/spi/Connector.java)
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

**Calcul.** Installer [`legio-compute`](../legio-compute/README.md) permet de préparer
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

## Le contrat minimal à éprouver

Un fournisseur de test situé dans un module séparé doit pouvoir démarrer, répondre
à une requête et s’arrêter sans importer de classe interne. Il sert à dimensionner
l’interface d’extension (SPI) avant d’engager les moteurs réels.

| Point de contact | Responsabilité du cœur | Responsabilité du fournisseur |
|---|---|---|
| Déclaration | Découvrir par `ServiceLoader` les fournisseurs demandés, résoudre leurs dépendances et refuser les doublons ou cycles avant écoute | Déclarer ses capacités, versions, dépendances et options à valider |
| Préparation | Fournir une instance par membre, une horloge et une exécution contrôlables en simulation | Enregistrer ses opérations dans son propre espace de noms, sans démarrer de travail |
| Échanges | Acheminer une enveloppe bornée avec cible, génération, capacité, version, opération, identifiant de requête et délai restant | Décoder la charge utile, valider la demande et définir les règles de réessai |
| Mise en service | Après adhésion, publier les capacités prêtes et fournir une vue consultable des pairs | Signaler sa disponibilité et limiter le nombre de travaux acceptés |
| Fin de service | Suspendre les admissions, maintenir les échanges en cours puis fermer dans l’ordre inverse des dépendances | Rapporter son activité, terminer ou transmettre le travail et libérer ses ressources une seule fois |

Le transport distingue les messages du cœur et les enveloppes d’extension. Un espace
de noms local au module évite d’attribuer un numéro global à chaque opération métier.
Les erreurs du transport et les erreurs métier restent distinguables. Aucune charge
utile ne doit déclencher le chargement automatique de code reçu d’un pair.

L’accès aux maps d’un service passe par un espace réservé au fournisseur, séparé des
noms utilisateur. Le module ne reçoit ni le magasin interne, ni le gestionnaire de
partitions, ni un accès général aux messages des autres services. Ajouter une nouvelle
opération de stockage à la SPI demandera un cas d’usage vérifiable lors de l’extraction
concernée et une [revue de modularité](guidelines/modularite.md).

### Refus et incidents à rendre compréhensibles

| Situation | Comportement observable |
|---|---|
| Fournisseur demandé absent ou mal configuré | Refuser le démarrage du membre en donnant le nom du module et la cause. Si une phase échoue après adhésion, retirer les annonces et libérer les ressources. |
| Moteur prêt, connecteur manquant | Refuser l’opération concernée et indiquer le connecteur requis et son emplacement. Les autres services restent disponibles. |
| Cible en maintenance ou remplacée avant exécution | Refuser les nouvelles tâches. Le demandeur peut choisir une autre cible dans son délai si la non-exécution est certaine. |
| Réponse perdue après envoi | Signaler une issue inconnue. Pour un job enregistré, rechercher son identifiant avant toute relance. |
| Délai de maintenance dépassé | Signaler quel service reste actif. La redondance des maps et l’arrêt des travaux sont deux contrôles indépendants. |

## Première réalisation et critères de réussite

**La première réalisation se limite au contrat de service et à un aller-retour entre deux membres.**
Le seul service activé pour ce test est un écho sur B. Un client de test sur A
découvre B et lui envoie une requête. Les moteurs existants peuvent encore être
présents dans le dépôt. La preuve attendue porte sur l’indépendance du nouveau
contrat. Le parcours du premier déploiement vérifie le démarrage limité aux maps.

L’étape suivante isole le calcul générique et vérifie le comptage simple.
Une autre isole la coordination et ajoute la reprise. Ainsi, ni le consensus ni
un catalogue de jobs ne sont des prérequis du premier exemple.

| Étape | Démonstration attendue |
|---|---|
| Frontière du cœur | Compiler le fournisseur de test avec les seules API publiques, puis omettre son JAR et vérifier les maps. Contrôler les dépendances résolues, les exports JPMS et les règles ArchUnit. Tester aussi deux membres dans une JVM pour exclure un registre global. |
| Service fictif | Tester l’écho, le refus d’une version inconnue, une annonce retardée après redémarrage avec le même UUID, un doublon de fournisseur et l’arrêt pendant une requête. Aucun effet sur les partitions des maps. |
| Dataset | Reproduire le comptage sur A, B et C. Ajouter D, déplacer la clé qui contient le plan, perdre C et vérifier que seul le nouveau mandat peut publier le résultat du job avec reprise. |
| Streaming | Perdre un participant pendant un checkpoint. Vérifier que les membres de stockage ne bloquent aucune barrière et qu’une ancienne tentative ne peut valider une sortie. |
| Fichiers | Écrire un fichier depuis C, éteindre C, déplacer les copies entre membres de stockage puis relire depuis D équipé du module. Comparer les octets et vérifier la détection d’un bloc manquant. |
| Premier déploiement | Rejouer le parcours en JVM séparées depuis un cache de dépendances vide. Vérifier sur A et B que seuls les JAR du cœur et de l’API sont nécessaires et qu’aucun moteur métier n’est chargé. Exécuter également une requête SQL sur Parquet, puis retirer le dernier exécuteur et vérifier que les maps restent utilisables. |

La [simulation de la reprise Dataset](../legio-core/src/test/java/io/fginc/legio/sim/SimulatedDatasetRecoveryTest.java)
couvre le déplacement du plan, le retour de C, l’arrivée tardive de D et la perte de majorité.
La [simulation Streaming](../legio-core/src/test/java/io/fginc/legio/sim/SimulatedStreamExactlyOnceTest.java)
isole le coordinateur pendant un checkpoint. La [simulation Fichiers](../legio-core/src/test/java/io/fginc/legio/sim/SimulatedFilesRolesTest.java)
remplace les membres de stockage entre l’écriture et la relecture. Pour les rejouer
et vérifier les deux moteurs séparément sur le chemin des modules, lancer

```sh
./gradlew :legio-core:simTest --tests '*SimulatedStreamExactlyOnceTest' --tests '*SimulatedFilesRolesTest'
./gradlew :legio-service-test:streamSmoke :legio-service-test:filesSmoke
```

Le [parcours à trois JVM](../scripts/qualification/first-cluster/README.md)
contrôle les dépendances résolues, les classes chargées, le résultat de la requête SQL
et la disponibilité des maps après le départ de C.
