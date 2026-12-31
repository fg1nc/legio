# Soumettre un flux depuis un membre sans moteur

Ajoutez `io.fginc.legio:legio-stream-client` à la version du cluster. En JPMS, déclarez
`requires io.fginc.legio.stream.client;`. L’application rejoint le cluster comme
membre de données ou membre léger. Le client apporte uniquement le cœur et son API.

Consultez les guides pour [versionner les événements et rejouer les rejets](REJETS.md)
et [reprendre un flux depuis un point de sauvegarde](../legio-stream/README.md#reprendre-un-flux-depuis-un-point-de-sauvegarde).

Installez [`legio-stream`](../legio-stream/README.md) et activez
`service(Streams.SERVICE)` sur les membres qui coordonnent et exécutent les flux.
Pour les topics de l’exemple, ajoutez [`legio-collections`](../legio-collections/README.md)
à l’exécution sur tous les membres, demandeur compris.
Avant le premier envoi, attendez qu’un membre compatible apparaisse dans
`node.serviceDirectory().targets(Streams.SERVICE)`.

```java
import io.fginc.legio.stream.api.*;
import io.fginc.legio.stream.client.StreamClient;

var streams = StreamClient.connect(node);
var job = streams.from(TopicStreamSource.<String>of("orders", 4096), WatermarkStrategy.none())
        .to(TopicStreamSink.of("received", 4096))
        .start("forward-orders");
var status = job.status();
job.cancel();
```

Le demandeur sérialise le plan et choisit un coordinateur qui réunit les
contrats de toutes les sources et destinations, y compris les sorties tardives.
Le coordinateur vérifie ces exigences puis liste les partitions de la source.
Ainsi, une lecture `FileStreamSource.of("legio:/docs/in")` peut être soumise
sans installer Fichiers sur le demandeur. Les exécuteurs doivent disposer de
Fichiers. Pour Kafka, ajoutez [le connecteur](../legio-stream-kafka/README.md)
au demandeur et aux participants.

`start` attend l’enregistrement du job. Les réglages de checkpoint sont ceux
du coordinateur qui l’enregistre. Le demandeur ne participe à aucune barrière
et peut quitter le cluster. Depuis un autre membre, retrouvez le job avec
`StreamClient.connect(node).job(id)` pour le suivre ou l’annuler.

Les appels de suivi recherchent un membre Streaming disponible à chaque lecture.
Le plan et les réponses doivent tenir dans le budget d’un message. Chaque appel
est borné par `callTimeout`. Après une réponse perdue au démarrage, vérifiez
`streams.jobs()` avant de relancer. Le premier flux peut avoir démarré.
