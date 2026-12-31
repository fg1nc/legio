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

## Suivre les mutations d’une map

`MapChangeSource` publie une image initiale puis les changements d’une map. Installez
`legio-stream-client` et `legio-collections` sur tous les membres. Une seule capture par map
alimente un topic fiable borné par partition. Gardez cette capture ouverte sur un membre
de confiance, y compris lorsque les consommateurs se déconnectent. Les lecteurs peuvent
être d’autres membres. Le service JDBC n’a pas besoin de connaître les abonnés.

```java
var orders = new MapChangeSource<Long, String>("orders", 4096);
try (var capture = orders.capture(node)) {
    capture.ready().toCompletableFuture().get(30, java.util.concurrent.TimeUnit.SECONDS);
    node.<Long, String>memberMap("orders").put(42L, "expédiée");
    int p = node.<Long, String>memberMap("orders").partitionOf(42L);
    // Appeler périodiquement pour chaque partition. Une lecture peut rendre zéro élément.
    orders.consume(node, "warehouse", p, 100, change -> System.out.println(change));
}
```

Pour une table JDBC avec clé BIGINT, utilisez `MapChangeSource<Long, Row>` et le nom de la
map gérée. INSERT et UPDATE donnent des `UPSERT` avec la ligne courante. DELETE donne la clé.
Une suppression, une expiration ou une éviction produit un `DELETE`. La capture sert à
maintenir une vue par clé. Elle ne distingue pas la cause du retrait ni les commandes SQL.

- `BEGIN` ouvre la première image de la partition. Appliquez les `UPSERT` et `DELETE`
  dans l’ordre et de façon idempotente. Pendant le chargement, la même clé peut être
  annoncée plusieurs fois. `READY` marque une image complète. La méthode `follow` ordonne
  les entrées et les modifications concurrentes dans la même file du primaire.
- `RESET` signale une possible discontinuité, y compris lors d’une migration, d’une perte
  d’événements, d’un vidage ou d’une nouvelle capture. Reconstruisez cette partition à
  partir de zéro jusqu’au prochain `READY`. Les autres partitions gardent leur position.
- Donnez un seul consommateur actif à chaque couple nom et partition. L’acquittement
  répliqué intervient après le traitement du lot. Une exception ou une réponse perdue peut
  entraîner un rejeu. Les curseurs suivent les migrations. Ils survivent à la perte d’un
  membre avec une copie disponible. Un arrêt complet sans persistance perd l’historique.
- Pour utiliser le moteur de flux, passez la source à `Streams.on(node).from(orders,
  WatermarkStrategy.none())` après `ready()`. Les checkpoints conservent leurs propres
  positions par partition. Les positions des abonnements nommés sont indépendantes.
- `progress(node, "warehouse", p)` indique la position et les bornes. Le retard en
  enregistrements vaut `end() - next()` tant que `available()` est vrai. Une lecture
  expirée échoue explicitement. Prévoyez la taille de l’image, les marqueurs et les
  écritures durant l’indisponibilité dans la capacité. Chaque topic doit tenir dans une
  entrée de map. Pour reconstruire après expiration, fermez et relancez la capture,
  attendez sa disponibilité, puis utilisez `forget` sur le curseur inactif avant de
  reprendre. Pour un flux, démarrez un nouveau job sur cette nouvelle image.
- Surveillez `capture.completion()`. Une erreur de décodage ou de publication arrête
  la capture. Après la perte du membre, attendez son départ de la vue du cluster puis
  relancez la capture. Une coupure peut faire perdre des états intermédiaires. Le contrôle
  d’unicité suppose un cluster connecté. La publication est asynchrone et distincte
  de la validation de l’écriture de la map.
