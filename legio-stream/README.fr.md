<!-- À garder synchronisé avec README.md. -->

# legio-stream

[English](README.md)

Importez `io.fginc.legio.stream.api.*` pour utiliser la façade locale. Voir les [dépendances par rôle](../docs/reference/member-capabilities.fr.md#façades-et-contrats).

Ajoutez `io.fginc.legio:legio-stream` à la version du cœur sur chaque membre qui
coordonne ou exécute un flux. L’appel `service(Streams.SERVICE)` annonce
`stream@1`. Le moteur utilise les codecs de `legio-compute` et les mandats de
`legio-coordination`. Il peut fonctionner sans activer Compute ni installer
Dataset. Le code des opérateurs et les connecteurs utilisés doivent être
disponibles sur chaque participant.

Sur un membre qui soumet des flux à distance, installez
[`legio-stream-client`](../legio-stream-client/README.fr.md) et appelez
`StreamClient.connect(node)`. Cette vue expose la construction du flux et
son suivi. Le module moteur apporte ce client par dépendance transitive.

## Démarrer un flux

Sur un membre disposant du module, ce job recopie les commandes urgentes d’un
topic à l’autre tant que le cluster reste actif.

```java
var config = LegioConfig.builder()
        .service(Streams.SERVICE)
        .option(StreamOptions.CHECKPOINT_INTERVAL, java.time.Duration.ofSeconds(2))
        .build();
var node = LegioNode.start(config);
var job = Streams.on(node)
        .from(TopicStreamSource.<String>of("orders", 4096), WatermarkStrategy.none())
        .filter(order -> order.startsWith("urgent"))
        .to(TopicStreamSink.<String>of("priority", 4096))
        .start("priority-orders");
```

Utilisez `job.cancel()` pour arrêter le flux et `node.close()` pour arrêter
le membre. Le chargement du JAR seul laisse le service désactivé.
`Streams.on(node)` lève une `LegioException` si le membre ne participe pas.

## Placer les opérateurs

Chaque source et chaque destination, y compris celle des événements tardifs,
peut déclarer les versions de services nécessaires via `requirements()`. Les
chemins `legio:/` demandent `files@1`. Les chemins locaux ne demandent aucun service supplémentaire.
Pour les sources et destinations de type topic Legio, installez
[`legio-collections`](../legio-collections/README.fr.md) sur tous les membres. La présence
du JAR suffit, sans appel à `service(...)`.

Chaque sous-tâche reçoit le plan Java complet. Tous les membres qui exécutent
une sous-tâche ou reprennent la coordination doivent donc réunir `stream@1`
et toutes les capacités du plan. Par exemple, pour lire Kafka et écrire dans
`legio:/`, un même membre doit annoncer `stream@1`, `stream.kafka@1` et
`files@1`. Si aucun membre ne convient au démarrage, `start` lève une
`LegioException` avant de lister les partitions de la source ou d’enregistrer
le job. Si le dernier exécutant compatible quitte le cluster, le redéploiement
attend le retour d’un membre compatible.

## Reprendre un flux avec des mandats

A et B possèdent les partitions et ajoutent [`legio-raft`](../legio-raft/README.fr.md)
au cœur. Sur C et D, Streaming apporte ce module à l’exécution.
C et D exécutent le flux sans posséder de partition. Pour quatre membres d’un
même cluster, appliquez les réglages suivants à chaque constructeur. La liste
des votants fixes doit être identique partout.

```java
var builder = LegioConfig.builder().nodeId(id).cpVoters("A", "B", "D");
if (id.equals("C") || id.equals("D")) {
    builder.liteMember(true)
            .service(Streams.SERVICE)
            .option(StreamOptions.CHECKPOINT_INTERVAL, java.time.Duration.ofSeconds(2));
}
```

Attendez que `node.serviceDirectory().targets(Streams.SERVICE)` indique deux
participants avant de soumettre le job sur C. Chaque déploiement enregistre
la génération du job, les membres affectés aux sous-tâches et la génération
du processus de chacun. Seules les sous-tâches affectées injectent les
barrières et les acquittent. A et B répliquent les octets du plan, des
positions de lecture et des snapshots.

Si C disparaît pendant un checkpoint, D acquiert un nouveau mandat. Le registre
CP arbitre dans une même entrée le changement de propriétaire et la validation
du checkpoint. D abandonne le checkpoint incomplet et repart du dernier
checkpoint validé. Un ancien acquittement ne peut plus autoriser la publication
des sorties préparées sur C. Sans majorité des votants, la validation attend
le retour du quorum.

Sans votants fixes, la coordination repose sur les opérations conditionnelles
des maps réservées. Sans intervalle de checkpoint, les lecteurs repartent de
leur position initiale. La garantie de traitement exactement une fois dépend
aussi des connecteurs. La source doit pouvoir relire les données depuis sa
position enregistrée et la destination doit différer la publication jusqu’au
commit et accepter qu’il soit rejoué. Une écriture externe déjà visible ne peut
pas être annulée par le registre.

## Vérifier la reprise

Le test unitaire intercale une prise de mandat entre le dernier acquittement
et la publication. La simulation coupe C après la préparation d’une transaction,
le réintègre et vérifie chaque élément publié et chaque compteur par clé.

```shell
./gradlew :legio-stream:test
./gradlew :legio-core:simTest --tests '*SimulatedStreamExactlyOnceTest.storageOnly*'
```

## Reprendre un flux depuis un point de sauvegarde

Un checkpoint permet au moteur de redémarrer le même job après une panne.
Un point de sauvegarde (savepoint) est une copie indépendante du dernier checkpoint
complet. Vous choisissez sa durée de conservation et vous pouvez lancer un nouveau job
avec un autre parallélisme. Activez les checkpoints dès la soumission et exportez
depuis un membre qui exécute le service de flux.

```java
var plan = Streams.on(node)
        .from(TopicStreamSource.<String>of("orders", 4096), WatermarkStrategy.none())
        .to(TopicStreamSink.<String>of("received", 4096));
var job = plan.start("orders-v1", 1);
var wait = java.time.Duration.ofSeconds(60);
if (!job.awaitCheckpoint(1, wait)) throw new IllegalStateException("Checkpoint absent");
var point = job.savepoint("orders-v1");
var file = java.nio.file.Path.of("orders.lsp");
java.nio.file.Files.write(file, point.toBytes(), java.nio.file.StandardOpenOption.CREATE_NEW);
var verified = StreamSavepoint.fromBytes(java.nio.file.Files.readAllBytes(file));
job.cancel();
if (job.awaitTermination(wait) != StreamJob.Status.CANCELLED) {
    throw new IllegalStateException("Annulation de l’ancien job non confirmée");
}
var resumed = plan.startFrom("orders-replay", 3, "orders-v1", verified);
```

Le nom du nouveau job est libre. L’identifiant de schéma couvre les versions de vos
fonctions, types et codecs. Utilisez le même plan sérialisé et des codecs compatibles.
Une empreinte différente, un autre schéma, un fichier tronqué, une partition source
manquante ou une destination incompatible font échouer la reprise. Si le nettoyage supprime un fragment pendant la copie, le moteur
recommence tout l’export depuis un checkpoint complet plus récent, dans la limite du délai
des opérations. Sans nouveau checkpoint ou après ce délai, l’export échoue. Tous les fragments lus
appartiennent à une seule génération complète. La somme de contrôle détecte les
altérations accidentelles. Réservez ces fichiers aux opérateurs de confiance. Ils
peuvent contenir des valeurs métier et des informations sur les transactions préparées.

- Les positions, la fin de chaque partition et les horodatages suivent les identifiants
  de source. Le parallélisme de la source est limité au nombre de partitions. Un topic
  n’en possède qu’une. Sur le job repris, une position de topic expirée arrête la lecture.
- Les opérateurs après `keyBy` peuvent passer de 1 à 3 sous-tâches dans cet exemple si
  vous en ajoutez au plan initial. Les clés, valeurs, minuteries et fenêtres de session
  ouvertes sont redistribuées avec la même fonction de partitionnement que les événements.
  Lors du redimensionnement, le moteur conserve le minimum des bornes de temps pour ne
  pas fermer prématurément les fenêtres les plus lentes.
- Conservez une capacité suffisante pour les entrées reçues pendant l’arrêt. Une source
  personnalisée doit pouvoir rouvrir ses positions. Les [événements rejetés](../docs/guides/rejected-events.fr.md)
  se rejouent par date et position, avec contrôle du retard et de la rétention.
- L’export laisse le job d’origine actif. Attendez son arrêt propre et la fin des
  écritures avant de reprendre. Les sorties postérieures au checkpoint peuvent être
  répétées. Dédupliquez-les par identifiant métier. Le nouveau job utilise sa propre
  numérotation et ne reprend aucune transaction de l’ancien. Les topics et la file de
  rejets acceptent ce rejeu. Les destinations transactionnelles, dont les fichiers,
  restent exclues par défaut. Leur protocole de validation en deux phases continue
  de s’appliquer aux redémarrages automatiques du même job.
- Le point de sauvegarde est transporté avec le plan du nouveau job. Leur taille cumulée
  doit tenir dans les limites de transport et de stockage du plan. Au démarrage, chaque
  nouvelle sous-tâche parcourt les anciens fragments de son opérateur. Les checkpoints
  suivants prennent ensuite le relais.
