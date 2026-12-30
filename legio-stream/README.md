# legio-stream

Importez `io.fginc.legio.stream.api.*` pour utiliser la façade locale. Voir les [dépendances par rôle](../docs/reference/member-capabilities.fr.md#façades-et-contrats).

Ajoutez `io.fginc.legio:legio-stream` à la version du cœur sur chaque membre qui
coordonne ou exécute un flux. L’appel `service(Streams.SERVICE)` annonce
`stream@1`. Le moteur utilise les codecs de `legio-compute` et les mandats de
`legio-coordination`. Il peut fonctionner sans activer Compute ni installer
Dataset. Le code des opérateurs et les connecteurs utilisés doivent être
disponibles sur chaque participant.

Sur un membre qui soumet des flux à distance, installez
[`legio-stream-client`](../legio-stream-client/README.md) et appelez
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
[`legio-collections`](../legio-collections/README.md) sur tous les membres. La présence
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

A et B possèdent les partitions et ajoutent [`legio-raft`](../legio-raft/README.md)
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
