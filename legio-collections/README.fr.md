<!-- À garder synchronisé avec README.md. -->

# legio-collections

[English](README.md)

Pour utiliser les collections distribuées, ajoutez ce module à **tous les membres**
d’un cluster neuf, y compris les membres légers. Utilisez la même version que
le cœur. Le serveur et la console l’incluent. Le membre découvre les fournisseurs
sur le classpath ou le chemin des modules Java, sans option de démarrage.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    runtimeOnly("io.fginc.legio:legio-collections:$legioVersion")
}
```

```java
try (var node = LegioNode.start()) {
    var queue = node.<String>memberQueue("travail", 32);
    if (queue.offer("commande-1")) {
        System.out.println(queue.poll());
    }
}
```

Pour du code qui tourne aussi sur un client HTTP, préférez `queue`, `crdtSet`, `topic` et `counter`, avec un codec
si les éléments ne sont pas du texte. La page
[Collections et services](../docs/reference/services.fr.md) compare les deux accès.

La console appelle `CollectionCounts.from(info)` sur la vue du cluster pour compter les files et
topics qui ont déjà reçu une écriture. Les curseurs ne comptent pas comme des
topics. Pour utiliser ce relevé directement en Java, déclarez le module avec
`implementation` et importez `io.fginc.legio.collections.api.CollectionCounts`.

## Choisir une structure

| Accès sur le membre | Garantie et limite |
|---|---|
| `memberReplicatedMap` | Lecture locale. Les écritures concurrentes convergent selon leur date puis l’identité du processus. |
| `counter` | Somme des contributions signées par processus. Deux membres peuvent lire des valeurs différentes avant synchronisation. |
| `memberSet` | Un retrait ne supprime que les ajouts déjà observés. Un ajout concurrent survit. |
| `memberQueue` | File FIFO. Une file pleine refuse `offer`. Si la réponse à `poll` se perd, le client signale une issue inconnue et ne rejoue pas le retrait. |
| `DurableQueue.on` | Petite file FIFO avec réservation et acquittement explicite. Une réservation expirée peut être reprise. |
| `multiMap` | Valeurs distinctes sous une clé, dans leur ordre d’ajout. Une clé pleine refuse `add`. Voir [ses règles et son coût](../docs/reference/multimap.fr.md). |
| `memberTopic` | Journal borné. Chaque nom d’abonné partage un curseur. Après un écrasement, `resumeAtOldest()` accepte la perte et reprend au plus ancien message. `addMessageListener` avance le curseur après chaque rappel et annonce la perte. |
| `ringBuffer` | Journal borné lu par séquence. Chaque lecteur garde sa position. Une position écrasée ou perdue lève `SequenceGoneException`. Voir [ses règles et son coût](../docs/reference/ring-buffer.fr.md). |
| `list` | Liste ordonnée avec doublons, lue et modifiée par indice. Une liste pleine refuse `add`. Un parcours par pages lève `ConcurrentModificationException` si des éléments ont changé de place. Voir [ses règles et son coût](../docs/reference/list.fr.md). |

`counter(nom).session()` garantit de relire ses propres changements et de ne jamais reculer. Avec `read` et `add`,
cette garantie suit un utilisateur d'un membre à l'autre. Voir
[Compteurs et sessions](../docs/reference/services.fr.md#compteurs-et-sessions).

Une petite map à copie locale, un compteur ou un ensemble lance les échanges
périodiques à la première utilisation ou à la réception de changements.
Une coupure peut retarder la convergence. Une modification peut disparaître
si son auteur tombe avant de la transmettre.

### Durée de vie d'une entrée répliquée

```java
ReplicatedMap<String, String> sessions = node.memberReplicatedMap("sessions");
sessions.put("s-1", "alice", Duration.ofMinutes(30));  // Duration.ZERO : jamais
sessions.put("s-1", "alice");                          // retire l'échéance
```

L'échéance est la date de l'écriture plus la durée. Elle voyage avec l'entrée et chaque membre la
compare à son horloge. Gardez les horloges synchronisées bien en deçà du plus petit TTL. Une durée
négative est refusée, une durée inférieure à la milliseconde compte pour une milliseconde.
La purge regarde chaque seconde les seules entrées échues. Sans aucune durée de vie, elle ne démarre pas.
Les règles de conflit, la mémoire et les limites sont dans la
[référence](../docs/reference/maps.fr.md#durée-de-vie-dans-une-map-répliquée).

## Écouter les changements

```java
sessions.addEntryListener(e -> afficher(e.type(), e.key()), true);                      // cette copie de la map
node.<String>addSetListener("tags", e -> afficher(e.type(), e.value()), true);         // cette copie de l'ensemble
node.<String>addQueueListener("travail", e -> afficher(e.type(), e.value()), true);    // la file, sans rien retirer
```

Chaque méthode renvoie une inscription à fermer. Une map répliquée et un ensemble annoncent ce que montre la copie du
membre. Une fusion qui ne change rien de visible n'annonce rien. Les changements d'une file viennent de son primaire. Un écouteur lent perd des
événements et le sait par `onLost`. Voir les garanties pour
[une map répliquée](../docs/reference/maps.fr.md#écouter-une-map-répliquée) et pour
[une file ou un ensemble](../docs/reference/services.fr.md#écouter-une-file-ou-un-ensemble).

## Files et topics

```java
ReliableTopic<String> actu = node.memberTopic("actu", 128);
Registration ecoute = actu.addMessageListener("lecteur", message -> afficher(message.value()));
actu.publishAsync("bonjour").thenAccept(sequence -> afficher("publié en " + sequence));
ecoute.close();
```

Le rappel s’exécute hors des threads du cluster. Avec un nom, un arrêt pendant un rappel fait revenir ce message
chez l’écouteur suivant. Avec un numéro de séquence, la position reste dans le processus. Les erreurs, la saturation et
la reprise après un écrasement sont décrites dans
[Écouter un topic](../docs/reference/services.fr.md#écouter-un-topic).

Les files et les topics utilisent les copies de secours des partitions. Le client
transmet uniquement l’opération et les éléments concernés. Le primaire
réplique encore la valeur complète vers ses copies de secours à chaque modification, une seule fois par lot :
préférez `addAll`, `drainTo` et `publishAll` quand plusieurs éléments sont prêts. Voir
[les lots, leur coût et ce qu’une réponse perdue emporte](../docs/reference/services.fr.md#lots-sur-une-file-ou-un-topic).
Choisissez la même capacité sur tous les membres. En maintenance, les nouvelles
écritures applicatives sont refusées. Le mode passif bloque toutes les écritures.

Les [simulations](../legio-core/src/test/java/io/fginc/legio/sim/CollectionsSimulationTest.java)
vérifient la perte d’une réponse après retrait et mesurent le trafic entre un
membre léger et les primaires. Les [tests des lots](../legio-core/src/test/java/io/fginc/legio/sim/QueueBatchSimulationTest.java)
comptent requêtes et octets copiés, et couvrent réponse perdue, panne du primaire et lecteurs concurrents. Les [tests de convergence](../legio-core/src/test/java/io/fginc/legio/sim/ReplicasSimulationTest.java)
couvrent pertes de messages, coupures et redémarrages. Les [tests des sessions](../legio-core/src/test/java/io/fginc/legio/sim/CounterSessionSimulationTest.java)
déplacent une session de compteur entre des membres coupés les uns des autres. Les [tests d'expiration](../legio-core/src/test/java/io/fginc/legio/sim/ReplicatedMapExpirySimulationTest.java)
couvrent lectures locales, arrivée d'un membre, retour d'un membre isolé et réécriture concurrente. Les [tests des écouteurs](../legio-core/src/test/java/io/fginc/legio/sim/SimulatedCollectionListenerTest.java)
couvrent écritures concurrentes, coupures, expirations, écouteur lent et panne du primaire d'une file.

## File de travail avec acquittement

Sur un membre Java, déclarez `legio-collections` avec `implementation` et importez
`io.fginc.legio.collections.api.DurableQueue`. Chaque producteur et consommateur ouvre
la même file avec le même type et la même capacité. Le premier ajout fixe cette capacité.

```java
var file = DurableQueue.<String>on(node, "factures", 32);
var id = file.offer("commande-1"); // null si pleine

var livraison = file.reserve(Duration.ofSeconds(30));
if (livraison != null) {
    traiterUneFois(livraison.id(), livraison.value());
    if (!file.acknowledge(livraison.receipt())) {
        signalerReservationPerdue(livraison.id());
    }
}
```

Le message de tête compte dans la capacité et bloque la suite. Tant qu’il est réservé,
`reserve` renvoie `null`, comme pour une file vide. Après une panne du consommateur,
un autre peut reprendre le même message dès l'échéance. Pour réessayer tout de suite,
appelez `release(receipt)`. La libération ou une nouvelle réservation invalide le jeton
précédent. L’échéance seule autorise la reprise et laisse le jeton valable jusque-là.

Gardez les horloges synchronisées et prévoyez un délai supérieur au temps de traitement.
Un arrêt après l’effet métier et avant l’acquittement peut entraîner un second traitement.
Dédupliquez sur `livraison.id()`, stable au fil des tentatives. Une réponse perdue à
`offer` laisse l’ajout incertain. Pour le rejouer, prévoyez aussi une clé métier unique.

Chaque opération lit toute la file. Chaque modification remplace une entrée de map
par comparaison sur le primaire avec `Consistency.ALL`. Réservez cet usage aux petites
files qui tiennent dans une valeur de map. Il faut un cluster connecté et toutes
les copies configurées disponibles, donc deux membres de données avec une copie de secours.
Pour continuer après une panne avec une copie de secours, démarrez au moins trois membres.
Une coupure réseau peut laisser une écriture partiellement appliquée.

Pour retrouver les messages et les réservations après un arrêt complet, installez
`legio-persistence` sur chaque membre de données. Conservez son identité et son répertoire
de données puis ajoutez à son `LegioConfig.Builder` les deux réglages suivants.
Le motif `*` ignore cette map réservée.

```java
builder.persistentMaps(DurableQueue.STORAGE)
       .persistenceSync(LegioConfig.PersistenceSync.ALWAYS);
```

Le [test de reprise](src/test/java/io/fginc/legio/collections/DurableQueueTest.java)
vérifie la concurrence, le redémarrage depuis le disque et la perte brutale de la JVM
propriétaire après réservation. Il contrôle aussi la convergence d’une
[vue filtrée](../legio-query-cache/README.fr.md) pendant la bascule.

```sh
./gradlew :legio-collections:test --tests '*DurableQueueTest'
```

## Topic sans historique

Pour diffuser des notifications éphémères, activez `LiveTopic.SERVICE` sur chaque membre Java
participant. Déclarez `legio-collections` avec `implementation` pour accéder à son API.

```java
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.collections.api.LiveTopic;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

var config = LegioConfig.builder().service(LiveTopic.SERVICE).build();
try (var node = LegioNode.start(config)) {
    LiveTopic<String> prices = LiveTopic.on(node, "prices");
    var received = new LinkedBlockingQueue<String>();
    try (var registration = prices.addMessageListener(32, m -> received.add(m.value()))) {
        var result = prices.publish("EUR 42");
        System.out.println(result.acknowledged() + "/" + result.targeted());
        System.out.println(received.poll(5, TimeUnit.SECONDS));
    }
}
```

- **Diffusion.** Chaque publication envoie en parallèle une requête à chaque membre visible
  et disponible qui annonce le service, y compris le membre local. Le coût augmente avec le
  nombre de participants, même en l’absence d’abonné. Le nom suit les règles d’une map
  avec un maximum de 120 unités UTF-16. Utilisez des sérialiseurs compatibles.
- **Confirmation et ordre.** `publish` attend les réponses ou les délais d’appel.
  `acknowledged()` compte les membres qui ont traité la demande, y compris ceux sans abonné.
  Les rappels sont asynchrones. Un destinataire ordonne les messages à leur arrivée.
  Si l’appelant attend la confirmation de ce membre avant chaque nouvel envoi, celui-ci
  conserve leur ordre. Les envois concurrents peuvent arriver dans des ordres différents.
- **Pertes.** Un abonné reçoit les demandes traitées localement depuis son inscription.
  Une coupure, la maintenance ou une vue incomplète du cluster peuvent masquer des messages.
  Ces pertes réseau sont indétectables par l’abonné. Une réponse manquante laisse la livraison
  incertaine. Le service ne réessaie jamais. Après un redémarrage, abonnez-vous de nouveau.
  Les publications survenues pendant une absence ne sont pas rejouées.
- **Abonné lent.** Chaque inscription a sa file et un seul rappel en cours.
  La file contient par défaut 1 024 messages en attente, réglable de 1 à 10 000, avec un
  seuil d’environ 64 Mio. Une fois pleine, elle refuse les arrivées suivantes jusqu'à
  épuisement des éléments en attente, puis appelle `onLost(position, nombre)`.
  Un message impossible à décoder déclenche aussi `onLost`.
  La séquence démarre à zéro par inscription et compte les arrivées locales, pertes comprises.
  Elle sert au diagnostic. Une exception du rappel est journalisée et le traitement continue.
- **Fermeture.** `Registration.close()` est idempotent. Il écarte les messages en attente
  et laisse finir le rappel en cours. L’arrêt du membre ferme ses inscriptions locales.

Le topic fiable `memberTopic` reste indépendant, même si les noms coïncident. Utilisez-le pour la
relecture par curseur. Depuis Nuntius, `topic` donne accès à ce journal fiable. La diffusion
`LiveTopic` est réservée aux membres Java et ne propose aucune route HTTP.
