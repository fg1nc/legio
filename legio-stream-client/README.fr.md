<!-- À garder synchronisé avec README.md. -->

# Soumettre un flux depuis un membre sans moteur

[English](README.md)

Ajoutez `io.fginc.legio:legio-stream-client` à la version du cluster. En JPMS, déclarez
`requires io.fginc.legio.stream.client;`. L’application rejoint le cluster comme
membre de données ou membre léger. Le client apporte uniquement le cœur et son API.

Consultez les guides pour [versionner les événements et rejouer les rejets](../docs/guides/rejected-events.fr.md)
et [reprendre un flux depuis un point de sauvegarde](../legio-stream/README.fr.md#reprendre-un-flux-depuis-un-point-de-sauvegarde).

Installez [`legio-stream`](../legio-stream/README.fr.md) et activez
`service(Streams.SERVICE)` sur les membres qui coordonnent et exécutent les flux.
Pour les topics de l’exemple, ajoutez [`legio-collections`](../legio-collections/README.fr.md)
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
Fichiers. Pour Kafka, ajoutez [le connecteur](../legio-stream-kafka/README.fr.md)
au demandeur et aux participants.

`start` attend l’enregistrement du job. Les réglages de checkpoint sont ceux
du coordinateur qui l’enregistre. Le demandeur ne participe à aucune barrière
et peut quitter le cluster. Depuis un autre membre, retrouvez le job avec
`StreamClient.connect(node).job(id)` pour le suivre ou l’annuler.

Sans votants CP fixes, le cluster conserve l’état d’un flux terminé pendant
environ cinq minutes. Une fois cet état oublié, `streams.job(id)` renvoie `null`.
Sur un `StreamJob` déjà obtenu, `status()` et `awaitTermination(...)` renvoient
`UNKNOWN` et `error()` renvoie `null`. Seule une annulation enregistrée donne
`CANCELLED`.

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
  entrée de map. Pour reconstruire après expiration, fermez et relancez la capture.
  Dès qu’une nouvelle image est publiée, l’abonné et le flux y reprennent avec son `RESET`.
- Si toutes les copies d’un journal sont perdues, chaque lecteur reçoit le `RESET` de l’image
  suivante, quelle que soit la longueur du nouveau journal. Cela vaut pour un abonné nommé, un job
  en cours et une position restaurée d’un point de sauvegarde. Une capture restée ouverte constate
  la perte à sa première écriture dans ce journal et publie de nouveau toutes les partitions. Entre
  la perte et cette image, la lecture échoue avec `CDC log discontinuity` : réessayez.
  Un job s’arrête après plusieurs échecs de suite : relancez-le depuis un point de sauvegarde.
- En mode manuel, surveillez `capture.completion()`. Une erreur de décodage ou de
  publication arrête la capture. Après la perte du membre, attendez son départ de la
  vue du cluster puis relancez la capture. Une coupure peut faire perdre des états intermédiaires. Le contrôle
  d’unicité suppose un cluster connecté. La publication est asynchrone et distincte
  de la validation de l’écriture de la map.

### Lire plusieurs partitions avec un même abonné

Si un seul lecteur traite toutes les partitions, conservez un lecteur local entre les appels.

```java
var orders = new MapChangeSource<Long, String>("orders", 4096);
var reader = orders.subscriber(node, "warehouse");
// Après le chargement de la capture, répétez cet appel sur un seul thread.
long processed = reader.poll(128, change -> System.out.println(change));
```

La limite de 128 s’applique à **chaque partition**. Le lecteur regroupe les lectures des positions
et des images par membre. Il réutilise les accès aux journaux et relit les curseurs répliqués
à chaque tour. Les événements et les positions ne sont pas conservés en cache entre deux tours.
Chaque partition est acquittée après le dernier rappel réussi de son lot. Si un rappel échoue,
le lot de cette partition peut être rejoué. Les partitions déjà acquittées gardent leur avancement.

Le nom et les curseurs sont partagés avec `consume`. Arrêtez le lecteur précédent avant de reprendre
sur un autre membre. Il suffit de recréer le lecteur avec le même nom. Pour répartir les partitions
entre plusieurs consommateurs, utilisez `consume` avec leurs numéros respectifs.

### Reprendre la capture sur un autre membre

Pour activer la relève, appelez `autoCapture` sur chaque membre de données candidat,
une fois `node.isReady()` vrai. Utilisez partout le même nom de map, les mêmes types
et la même capacité. Conservez chaque inscription jusqu’à l’arrêt du membre.

```java
var orders = new MapChangeSource<Long, String>("orders", 4096);
MapChangeSource.Candidate candidate = orders.autoCapture(node);
candidate.completion().whenComplete((ignored, error) -> {
    if (error != null) System.getLogger("cdc").log(System.Logger.Level.ERROR, "Capture arrêtée", error);
});
```

- Un seul candidat suit la map. Les autres vérifient environ toutes les 250 ms
  la majorité et le propriétaire enregistré. Une acquisition atomique départage les
  candidats. Une suspicion seule ne permet pas de remplacer un propriétaire vivant.
  La fermeture volontaire libère la place. Une capture manuelle déjà ouverte garde
  la priorité jusqu’à sa fermeture ou la perte du membre.
- Pour tolérer la perte brutale d’un membre, prévoyez au moins trois membres de
  données et une copie de secours. Inscrivez chaque membre comme candidat afin
  qu’il participe au suivi de la majorité. Avant de tester une panne, vérifiez
  que `MemberContext.of(node).side().settled()` est vrai sur chaque membre.
  En cas de perte de majorité, la collecte automatique se suspend. Elle reprend
  avec une nouvelle image lorsque la majorité et la propriété sont vérifiées.
- `active()` inclut la phase de chargement. `ready()` indique la première image
  complète produite par ce candidat. Un remplaçant en attente peut donc ne jamais
  terminer ce futur. Après une relève, reprenez avec le même nom d’abonné sur un
  membre disponible. Chaque journal existant annonce `RESET`, puis l’image des clés
  courantes, puis `READY`. Une interruption peut regrouper plusieurs écritures en
  un seul état final. La rétention continue de s’appliquer aux curseurs.
- Une erreur d’accès au cluster interrompt la publication. Le candidat réessaie après
  250 ms, puis attend deux fois plus longtemps à chaque échec, jusqu’à une minute. Chaque
  essai écrit une image complète dans les journaux bornés. Un refus persistant, par exemple
  un module absent, exige une correction de la configuration. Une entrée illisible arrête le candidat en erreur.
  À l’arrêt du service, appelez `candidate.close()` avant de fermer le membre.
  Attendez `candidate.completion()` pour confirmer la libération de la capture.
- La durée de reprise dépend de la détection de panne, de la disponibilité des
  partitions et du temps de chargement. Le contrôle de majorité et la vérification
  du propriétaire avant publication ne constituent pas un verrou de consensus.
  Entre une coupure réseau et sa détection, des publications peuvent encore
  aboutir. Pour arrêter la collecte, fermez toutes les inscriptions.
