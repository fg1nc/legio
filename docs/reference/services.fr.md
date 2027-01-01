[Guide de Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](services.md)

<!-- À garder synchronisé avec services.md. -->

# Collections et services

Files, ensembles, compteurs, topics, sessions CP et tâches : ce que le même code peut faire sur un membre et par le client HTTP.

## Le même code sur un membre et sur un client

`io.fginc.legio.api.Legio` est le contrat commun. Le code écrit avec lui tourne sans changement sur un membre
de données, un membre lite et [Nuntius](../../legio-nuntius/README.fr.md), le client HTTP. Les maps ont
[leur propre page](maps.fr.md#le-même-code-sur-un-membre-et-sur-un-client), et la [MultiMap](multimap.fr.md) aussi.

```java
static Integer next(Legio legio) throws Exception {
    LegioQueue<Integer> jobs = legio.queue("jobs", 32, Codec.INTEGER);
    LegioSet<Integer> done = legio.crdtSet("done", Codec.INTEGER);
    Integer job = jobs.poll(Duration.ofSeconds(5));     // null after five seconds without a job
    if (job != null) done.add(job);
    return job;
}

try (LegioNode node = LegioNode.start(); Legio client = Nuntius.connect(uri, token)) {
    client.queue("jobs", 32, Codec.INTEGER).offer(12, Duration.ofSeconds(5));   // waits for a free slot
    next(node);     // 12
}
```

| Opération | Membre | Membre lite | Nuntius |
|---|---|---|---|
| Compteur : `get`, `addAndGet`, `incrementAndGet`, `decrementAndGet`, `subtractAndGet`, `getAndAdd`, `getAndIncrement`, `getAndDecrement`, `getAndSubtract` | oui | oui | oui |
| Compteur : `session` | oui | oui | capacité `counter-session/1` |
| Ensemble : `add`, `remove`, `values` | oui | oui | oui |
| Ensemble : `contains` | oui | oui | capacité `set-contains/1` |
| Ensemble : `size` | oui | oui | capacité `set-size/1` |
| File : `offer`, `peek`, `poll`, `poll` avec attente, `size` | oui | oui | oui |
| File : `offer` avec attente | oui | oui | capacité `queue-offer-wait/1` |
| File : `addItemListener` | oui | oui | capacité `queue-item-listener/1` |
| Ensemble : `addItemListener` | oui | oui | capacité `set-item-listener/1` |
| Topic : `publish`, `publishAsync`, `subscribe` et `addMessageListener` à un curseur | oui | oui | oui |
| Topic : `publishAll`, `publishAllAsync` | oui | oui | capacité `topic-publish-all/1` |
| [LiveTopic sans historique](../../legio-collections/README.fr.md#topic-sans-historique) | avec `LiveTopic.SERVICE` | avec `LiveTopic.SERVICE` | non |
| [RingBuffer](ring-buffer.fr.md) : `add`, `read`, `readOne`, `bounds` | oui | oui | capacité `ringbuffer/1` |
| [List](list.fr.md) : `add`, `get`, `set`, `remove`, `size`, `page` | oui | oui | capacité `list/1` |
| `watch`, `nextId` | oui | oui | oui |
| Vues typées des files, ensembles, topics et maps CP, par un `Codec` | oui | oui | oui |
| Session CP : verrous, sémaphores, compteurs, maps, `transact` | oui | oui | oui, réservée à l'opérateur |
| Session CP : `drainPermits`, `increasePermits`, `reducePermits` | oui | oui | capacité `cp-semaphore-permits/1`, réservée à l'opérateur |
| Session CP : `putIfAbsent`, `set` et `delete` sur une map CP | oui | oui | capacité `cp-map-writes/1`, réservée à l'opérateur |
| [Référence atomique](cluster.fr.md#références-atomiques), sans session | oui | oui | capacité `atomic-reference/1`, réservée à l'opérateur |
| [Compte à rebours](cluster.fr.md#comptes-à-rebours), sans session | oui | oui | capacité `count-down-latch/1`, réservée à l'opérateur |
| [Inventaire, statistiques et destruction](objects.fr.md) des objets de tout type | oui | oui | capacité `objects/1`, réservée à l'opérateur |
| Tâches : `execute` sur un membre quelconque, sur tous, sur un membre ou sur une clé, `submit`, `submitDetached`, `schedule`, `service` | oui | oui | oui, réservées à l'opérateur |
| Compteur : `read` et `add` avec l'observation d'un autre membre | oui | oui | non, une session la garde pour vous |
| Tâches : `schedule` avec un délai, une fréquence fixe ou un délai fixe, `cancel` d'une planification | oui | oui | capacité `schedule/1`, réservée à l'opérateur |
| Tâches : `runs`, les dernières exécutions d'une planification | oui | oui | capacité `schedule-runs/1`, réservée à l'opérateur |
| [Tâches durables](compute.fr.md#tâches-durables) avec `DurableTasks` | oui | oui | capacité `durable-tasks/1`, jeton opérateur |
| `memberQueue` : `put` et `take` sans limite, parcours, `remainingCapacity`, [lots](#lots-sur-une-file-ou-un-topic) avec `addAll`, `drainTo` et `clear` | oui | oui | non |
| `memberSet` : vue `Set`, objets Java | oui | oui | non |
| `memberTopic` : position gardée sous un nom d'abonné, pour `subscribe` et `addMessageListener`, `read` par séquence, objets Java | oui | oui | non, gardez vous-même le curseur |
| `cp()` : [verrou tenu par un thread](cluster.fr.md#possession-et-interruption-dun-verrou), son inspection et `lockInterruptibly`, état des groupes, compteurs changés par une fonction ou sans bloquer, transactions écrites comme une fonction | oui | oui | non, voir `openSession` et `transact` |
| `executor()`, `executorService()`, `jobs()` : tâches et plans donnés comme objets Java, groupes de membres | oui | oui | non, déployez la classe puis utilisez `compute()` |

Ce qui reste sur les membres demande une chose qu'un client n'a pas : les classes Java, un thread qui tient
un verrou, ou une attente sans limite qui occuperait pour toujours une requête du serveur.

## Éléments typés

Une structure contient du texte. Un `Codec` en donne une vue typée : une autre application, la console ou le client Python
lit les mêmes éléments en texte.

```java
LegioTopic<UUID> orders = legio.topic("orders", 128, Codec.UUID_TEXT);
orders.publish(id);
try (LegioFeed<UUID> feed = orders.subscribe()) {
    var message = feed.poll();      // null while the topic is idle
}
```

- Les codecs sont ceux des [maps typées](../../legio-api/README.fr.md#maps-typées). Ils s'exécutent dans la JVM appelante.
- Dans un ensemble, des éléments égaux doivent toujours donner le même texte. `values()` lève une `IllegalArgumentException`
  si l'ensemble contient un texte que le codec aurait écrit autrement.
- `poll` retire l'élément avant que le codec le lise. Si le codec échoue, son exception parvient à l'appelant et
  l'élément a quitté la file. Gardez un seul codec par file.
- `memberQueue`, `memberSet` et `memberTopic` contiennent des objets Java. Avec des éléments `String`, ils partagent leur contenu
  avec la vue texte. Un client ne peut pas lire les autres types.

## Compteurs et sessions

Chaque membre a une copie de chaque compteur. Un changement s'applique à une copie, puis atteint les autres un peu plus tard.
**Toute valeur rendue est le total d'une copie à cet instant, jamais le total du cluster.**
`getAndAdd` change et lit sa copie en une seule étape, mais deux membres peuvent rendre le même nombre au même moment.
Ne l'utilisez pas pour distribuer des identifiants ni pour faire respecter une limite : `nextId()` et les compteurs CP d'une
[session](../../legio-api/README.fr.md#sessions-cp) servent à cela. Le total est un entier signé de 64 bits, qui repart de l'autre borne en cas de dépassement.

Un client qui change de serveur peut lire une copie en retard : le total recule, et ses propres changements semblent perdus.
Une session de compteur évite cela.

```java
static long sell(Legio legio, long amount) throws Exception {
    CounterSession sales = legio.counter("sales").session();
    sales.addAndGet(amount);
    try {
        return sales.get();         // includes the amount, whichever server answers
    } catch (StaleReplicaException late) {
        sales.restart();            // or try again later
        return sales.get();
    }
}
```

| Une session promet | Comment |
|---|---|
| Ses propres changements sont visibles (lecture de ses écritures) | Chaque réponse contient tous les changements que cette session a faits et dont elle a reçu la réponse |
| Elle ne recule jamais (lectures monotones) | Chaque réponse contient tout ce que contenait une réponse précédente. Le nombre, lui, baisse quand quelqu'un soustrait |
| Une garantie perdue est signalée | `StaleReplicaException` : aucune copie joignable n'en a vu autant. Rien n'a changé |
| Un nouveau départ sans toucher au total | `restart()` oublie ce que la session a vu. L'opération suivante accepte n'importe quelle copie |

- Après une `StaleReplicaException`, réessayez : les copies se rattrapent en général en un intervalle de synchronisation. Si le membre
  qui avait les changements manquants est tombé avant de les envoyer, ou si tout le cluster a redémarré,
  ils ne reviendront pas. `restart()` accepte cette perte.
- Une session ne promet rien sur les changements des autres, qui peuvent encore être en route.
- Une addition dont la réponse est perdue a pu s'appliquer. Ni la session ni le client ne la renvoient.
  La session continue sans elle : une lecture suivante peut la contenir ou non, et ne dit rien de son sort. Si compter
  deux fois est pire qu'échouer, utilisez un `transact` sur des maps CP, avec l'identifiant de l'opération comme clé.
- `counter.session()` ne contacte personne et il n'y a rien à fermer. Ses opérations passent une par une, depuis n'importe quel thread.

Sur un membre, la session lit la copie de ce membre, qui ne recule jamais tant que le processus tourne. Pour suivre un utilisateur
dont les requêtes arrivent sur plusieurs membres de votre application, transmettez vous-même l'observation :

```java
var written = first.counter("sales").add(5, "");                         // "": accept the copy as it is
var read = second.counter("sales").read(written.observation());          // includes the 5, or StaleReplicaException
```

Avec Nuntius, le client garde l'observation et l'envoie avec chaque opération. Un serveur en retard refuse par un 412,
avant de changer quoi que ce soit, et un client qui a plusieurs serveurs demande au suivant. Avec un seul serveur, l'exception
arrive tout de suite. L'arithmétique ne demande aucune capacité, la session si. Une observation prend environ cent
caractères pour chaque processus qui a un jour changé le compteur, redémarrages compris.

## Écouter un topic

Pour des notifications éphémères entre membres Java, activez `LiveTopic.SERVICE` sur les participants et utilisez
`LiveTopic.on(node, "news")`. Chaque inscription commence à zéro et reçoit uniquement les messages qui arrivent
pendant son activité. Un rappel lent peut perdre des messages. Pour relire un historique ou utiliser Nuntius,
choisissez le topic fiable décrit ci-dessous.

`addMessageListener` appelle votre code pour chaque message, dans l'ordre des séquences, jusqu'à ce que vous fermiez l'inscription.
`subscribe` reste là pour un code qui préfère demander avec `poll`.

```java
LegioTopic<String> news = legio.topic("news", 128);
Registration listener = news.addMessageListener(new TopicListener<>() {
    public void onMessage(TopicMessage<String> message) {
        show(message.sequence(), message.value());
    }

    public void onLost(long cursor, long count) {
        reload();       // count messages are missing before cursor, -1 when unknown
    }
});
CompletableFuture<Long> sent = news.publishAsync("hello");
news.publishAllAsync(List.of("one", "two"));
listener.close();
```

| Question | Réponse |
|---|---|
| Où s'exécute le rappel ? | Sur un thread à lui, un message à la fois. Un rappel lent ne retarde ni le cluster, ni ceux qui publient, ni les autres écouteurs |
| Quand la position avance-t-elle ? | Après le retour du rappel, et avant le message suivant |
| Que se passe-t-il si le rappel lève une exception ? | L'exception va dans le journal et le message suivant arrive. Le message n'est pas livré de nouveau |
| Et si l'écouteur est trop lent ? | Rien ne s'accumule sans limite : les messages suivants restent dans le topic. Ceux que le topic écrase avant leur tour sont annoncés à `onLost` avec leur nombre exact, puis l'écoute reprend au plus ancien message conservé |
| Et si un message est illisible ? | Un message que le codec refuse, ou qui n'est pas du texte, compte pour un message perdu |
| Et si le topic repart de zéro ? | Au premier nouveau message, `onLost` reçoit le nombre `-1`, puis l'écoute reprend au plus ancien message. Cela arrive quand toutes les copies du topic ont disparu |
| Et si le membre est coupé du cluster ? | L'écouteur garde sa position et continue de là quand le cluster est de nouveau complet |
| En combien de temps un message arrive-t-il ? | En 100 ms environ dans un flux régulier. Après une période calme, le topic est lu toutes les deux secondes au plus : un message peut alors attendre deux secondes |
| Que fait la fermeture ? | Aucun nouvel appel ne commence. Un rappel en cours se termine normalement. L'arrêt du membre ou la fermeture du client ferme ses écouteurs |

**Après un arrêt brutal.** La position de `addMessageListener(curseur, écouteur)` vit dans votre processus. Enregistrez `message.cursor()`
après votre traitement et passez-le au démarrage suivant : seul le dernier message peut alors venir deux fois. Si vous l'enregistrez avant,
un arrêt brutal peut sauter ce message. Sur un membre, un nom d'abonné garde cette position dans le cluster :

```java
ReliableTopic<Order> orders = node.memberTopic("orders", 1024);
orders.addMessageListener("billing", message -> bill(message.value()));    // members only
```

Si le membre s'arrête pendant un rappel, l'écouteur suivant nommé `billing` reçoit de nouveau ce message, sur n'importe quel membre. Les
précédents ne reviennent pas. Rendez le traitement répétable. `poll` sur le même nom partage cette position, mais l'avance
avant le traitement. Donnez un seul écouteur à la fois à un nom : deux écouteurs partagent la position sans partager le travail, et un
message peut parvenir aux deux.

**Publier sans attendre.** `publishAsync` rend un `CompletableFuture` qui donne la séquence.

- Les publications d'un même objet `LegioTopic` partent l'une après l'autre, dans l'ordre des appels. Aucun ordre n'est garanti
  par rapport à `publish`, ni par rapport à un autre objet pour le même topic.
- Le `CompletableFuture` échoue avec l'exception que `publish` aurait levée. Après une issue inconnue, le message peut être dans le topic
  ou y arriver encore, et Legio ne le renvoie pas. Les publications suivantes continuent.
- Au plus 1024 messages d'un même objet attendent en même temps, et ils restent en mémoire. Au-delà, le `CompletableFuture` échoue aussitôt avec une
  `RejectedExecutionException` et rien n'est envoyé : attendez une publication précédente avant de réessayer.
- Annuler un `CompletableFuture` n'empêche qu'une publication qui n'a pas commencé.
- `publishAll` prend 64 messages au plus et 4 Mio par requête en HTTP. Tous sont publiés, avec des séquences qui se suivent,
  ou aucun. Préférez-la à de nombreux appels de `publishAsync` quand les messages sont prêts ensemble.

Avec Nuntius, un écouteur occupe un flux d'événements du serveur, qui en accepte huit par identité. L'inscription attend une place
jusqu'à six secondes, puis lève une `HttpStatusException` 429.

## Écouter une file ou un ensemble

Un écouteur est appelé pour chaque élément qui entre ou qui sort, quel que soit l'auteur du changement. Il ne retire rien de la file.

```java
LegioQueue<Integer> jobs = legio.queue("jobs", 32, Codec.INTEGER);
Registration registration = jobs.addItemListener(new ItemListener<>() {
    @Override
    public void onEvent(ItemEvent<Integer> e) {
        show(e.type(), e.value());                  // ADDED 12, then REMOVED 12
    }

    @Override
    public void onLost(long count) {                // -1: unknown, also after a reconnection
        reload();
    }
}, true);                                           // false: without the elements
registration.close();

node.<Order>addQueueListener("orders", e -> show(e.value()), true);     // Java objects, on a member
node.<String>addSetListener("tags", e -> show(e.value()), true);
```

| Sujet | File | Ensemble |
|---|---|---|
| Ce qui est annoncé | Les changements faits par le membre qui détient la file : les mêmes pour chaque écouteur | Ce que montre la copie de ce membre, ou du serveur qui tient le flux |
| `ADDED` | Un par élément ajouté, dans l'ordre de la file | L'élément était absent de cette copie. L'ajouter encore ne donne rien |
| `REMOVED` | Un par élément retiré, quel que soit le lecteur | L'élément a disparu de cette copie. Un ajout concurrent qui le garde ne donne rien |
| Ordre | L'ordre des changements de la file | L'ordre dans lequel cette copie a appliqué les changements |
| Trafic | Les éléments concernés vont vers chaque membre qui écoute, même sans `includeValue` | Aucun de plus |

- **Ce n'est pas une façon de consommer.** `ADDED` dit qu'un élément a été présent, pas que `poll` le rendra. Pour un travail, utilisez `poll`.
- **Écouteur lent.** Il ne retarde ni les auteurs ni les autres écouteurs. Avec 10 000 changements ou 64 Mio en attente, certains
  sont écartés et `onLost` donne leur nombre. Un changement peut porter plusieurs éléments avec `addAll` ou `drainTo`.
- **Panne du membre qui détient une file.** Le suivant continue, et `onLost` signale un écart. Un changement qu'aucune copie n'avait reçu
  est perdu avec le membre : un élément annoncé comme retiré peut revenir et être annoncé encore, un élément annoncé comme ajouté peut avoir disparu.
- **Coupure réseau.** Si les deux côtés ont changé une file, une version gagne au rétablissement. Ce que la fusion change dans une file n'est pas annoncé :
  relisez-la après une coupure. Un ensemble annonce la différence.
- **`includeValue` à `false`.** La valeur est `null`. Vers un client, elle ne quitte pas le serveur.
- **Élément illisible.** Si le codec ne peut pas le lire, ou s'il n'est pas du texte pour une vue texte, `onLost(1)` le signale.
- **Client.** Chaque écouteur est un flux ouvert, avec les mêmes [limites et reconnexions](maps.fr.md#écouter-depuis-un-client) qu'un
  écouteur de map.

Pour garder les messages d'un lecteur qui arrive plus tard, utilisez un topic.

## Lots sur une file ou un topic

Une file ou un topic est une seule entrée de map partitionnée. Chaque changement réécrit cette entrée sur son primaire et l'envoie **entière** aux
sauvegardes, quelle que soit la taille du changement. Un lot le fait une fois pour beaucoup d'éléments : utilisez-en un dès que plusieurs éléments sont prêts.

```java
BlockingQueue<Order> orders = node.memberQueue("orders", 10_000);
orders.addAll(received);                    // batches of 128, in order

List<Order> batch = new ArrayList<>();
try {
    orders.drainTo(batch, 100);             // at most 100, nothing waits
} catch (UnknownOutcomeException lost) {
    alert(lost);                            // up to 100 orders may be gone, those in batch are yours
}
batch.forEach(this::handle);

LegioTopic<String> news = client.topic("news", 128);      // a member or a client
news.publishAll(List.of("one", "two"));
```

Lancez `./gradlew demo -Pdemo=queue` pour voir une file remplie et vidée par lots.

| Lot | Où | Limites | S'il ne tient pas |
|---|---|---|---|
| `drainTo`, `clear` d'une `memberQueue` | membres | 128 éléments et 1 Mio par opération, puis le lot suivant part de lui-même | prend ce qu'il y a, n'attend jamais |
| `addAll` vers une `memberQueue` | membres | les mêmes | les premiers éléments sont dans la file, puis `IllegalStateException` |
| `publishAll` vers un topic | membres et Nuntius, capacité `topic-publish-all/1` | 64 messages, et 4 Mio en HTTP. Aucune limite de nombre avec `memberTopic` | les messages les plus anciens partent |
| `read` d'un RingBuffer | membres et Nuntius, capacité `ringbuffer/1` | voir [sa page](ring-buffer.fr.md) | rend ce qu'il y a |

**Depuis Nuntius**, une file n'a pas de lot : `offer` et `poll` portent un élément par requête. Quand un client a beaucoup d'éléments à envoyer
d'un coup, utilisez un topic ou un RingBuffer, ou soumettez une tâche qui appelle `drainTo` sur un membre.

Éléments de 100 octets, une sauvegarde, opérations demandées par un membre sans données. Octets envoyés à la sauvegarde, mesurés dans le simulateur de cluster :

| Opération | 10 éléments | 100 éléments | 1 000 éléments |
|---|---|---|---|
| Les ajouter avec `offer`, un par un | 10 requêtes, 8 ko | 100 requêtes, 592 ko | 1 000 requêtes, 57 Mo |
| Les ajouter avec `addAll` | 1 requête, 1,3 ko | 1 requête, 12 ko | 8 requêtes, 524 ko |
| Vider la file avec `poll` | 11 requêtes, 7 ko | 101 requêtes, 581 ko | 1 001 requêtes, 57 Mo |
| Vider la file avec `drainTo` | 1 requête, 0,2 ko | 1 requête, 0,2 ko | 8 requêtes, 391 ko |
| Un `offer`, `poll` ou `publish` sur une structure qui les contient | 1 requête, 1,4 ko | 1 requête, 12 ko | 1 requête, 114 ko |

- **Ordre.** Un lot prend les premiers éléments de la file, ou ajoute les siens à la fin, sans autre élément entre eux. Deux membres
  qui vident la file ensemble se partagent les éléments lot par lot. Donnez un maximum à `drainTo` pour laisser du travail aux autres.
- **Réponse perdue.** Comme avec `poll`, le lot n'est jamais demandé deux fois. `drainTo` lève `UnknownOutcomeException` : les lots précédents sont dans
  votre collection, et les éléments du lot en cours sont encore dans la file ou sont partis. La perte la plus grande est donc le plus petit
  nombre entre votre maximum et 128, contre un avec `poll`. Après `addAll`, le lot en cours est dans la file
  autant que la place le permet, ou absent.
- **Panne du membre qui détient la file.** Le suivant continue avec ce que la sauvegarde a reçu. Un lot que vous avez reçu ne revient
  pas, sauf si la sauvegarde a été trop lente à le confirmer, comme pour toute écriture de map.
- **Élément illisible, ou refusé par votre collection.** Il est perdu, comme avec `poll`. Les autres éléments de son lot sont quand même ajoutés à
  la collection, puis l'exception est levée et aucun autre lot ne part. Ne videz pas la file dans une collection bornée déjà pleine. Une file ouverte avec une
  `Class` vérifie avant de retirer : un élément d'un autre type reste en tête.
- **Écouteurs.** Ils reçoivent un événement par élément, dans l'ordre. Le primaire leur envoie les éléments du lot, pas la file. Un lot fait venir
  les événements plus vite : un écouteur client en retard de plus de 256 événements en perd, et `onLost` le dit.

## Attentes et limites

| Attente | Limite | Résultat à la fin |
|---|---|---|
| `queue.offer(value, timeout)` | 0 à 300 secondes | `false`, l'élément n'a pas été ajouté |
| `queue.poll(timeout)` | 0 à 300 secondes | `null` |
| `latch.await(timeout)` d'un [compte à rebours](cluster.fr.md#comptes-à-rebours) | 0 à 300 secondes | `false`, le compte n'est pas à zéro |
| `session.tryLock`, `session.tryAcquire` | plus courte que le bail de la session | `0` ou `false` |
| Bail de `openSession` | 1 à 300 secondes, renouvelé par chaque opération | `Coordination.Lost` |
| `feed.poll()` | un temps court, choisi par Legio | `null`, rappelez-la |

Une attente hors limites lève une `IllegalArgumentException`, sur un membre comme sur un client. Pour les attentes d'une session,
le serveur vérifie le bail : Nuntius rapporte son refus par une `HttpStatusException` 400.
Une attente occupe une requête HTTP du serveur. Nuntius laisse au réseau 30 secondes de plus que l'attente d'une file.

## Capacités et erreurs

Les opérations qui ont une capacité ont été ajoutées après le protocole de base. Comme pour les
[maps](maps.fr.md#capacités-dun-serveur), un serveur plus ancien les refuse sans rien exécuter, et un client
avec plusieurs serveurs en choisit un qui les propose. Une session CP reste sur le serveur qui l'a ouverte : si ce serveur est
plus ancien, les opérations sur les [permis des sémaphores](cluster.fr.md#permis-des-sémaphores) et les
[écritures d'une map CP](cluster.fr.md#maps-cp-et-transactions) qui demandent une capacité sont refusées, quoi que proposent les autres.

```java
boolean known = legio.capabilities().contains(Capabilities.SET_CONTAINS)
        ? done.contains(12)
        : done.values().contains(12);
```

| Cas | Membre | Nuntius |
|---|---|---|
| Nom, valeur, capacité ou attente de file invalide | `IllegalArgumentException` ou `NullPointerException` | les mêmes, avant tout envoi |
| Opération inconnue du serveur | n'arrive pas | `UnsupportedCapabilityException`, rien n'a changé |
| Session de compteur : aucune copie n'en a vu autant | `StaleReplicaException`, par `read` et `add` seulement | `StaleReplicaException`, rien n'a changé |
| Refus : droits, verrou non tenu, permis hors bornes, élément qui n'est pas du texte | `IllegalMonitorStateException`, `IllegalStateException`, `ClassCastException`… | `HttpStatusException` avec un statut 4xx, rien n'a changé |
| Cluster indisponible, réponse perdue | `LegioException`, `UnknownOutcomeException` | `IOException`, ou `HttpStatusException` avec un statut 5xx : l'issue d'une écriture est inconnue |
| Session expirée | `Coordination.Lost` | `Coordination.Lost` |
| Thread interrompu | `InterruptedException` ou `LegioException` | `InterruptedException` |

La [référence atomique](cluster.fr.md#références-atomiques) et le [compte à rebours](cluster.fr.md#comptes-à-rebours)
lèvent les mêmes exceptions sur un membre et sur un client :
`UnknownOutcomeException` quand le résultat d'un changement est inconnu, une autre `LegioException` quand rien n'a changé.

Un serveur plus ancien vérifie le droit d'écriture avant de regarder l'opération. Un client qui n'a que le droit `read` reçoit alors
un 403 sur `contains`, ou sur le `get` d'une session de compteur, au lieu d'une `UnsupportedCapabilityException`. Rien ne s'exécute dans les deux cas.

## Après une déconnexion

Les vues restent valables : le même objet `queue`, `set`, `counter` ou `topic` fonctionne de nouveau dès que le membre retrouve le cluster,
ou que le client retrouve un serveur. Aucune opération n'est rejouée à votre place.

| Structure | Ce qui se passe |
|---|---|
| File, `offer` | Le serveur termine une attente commencée, même si le client est parti : l'élément peut être ajouté |
| File, `poll` | De même : un élément peut être retiré pour un client qui ne le recevra jamais. Utilisez `submitDetached` pour un travail à ne pas perdre |
| Compteur, ensemble | Un client qui change de serveur lit la copie du nouveau, qui peut avoir un peu de retard. Une [session de compteur](#compteurs-et-sessions) refuse de reculer |
| Topic | Un flux se reconnecte à son propre serveur et continue après le dernier message reçu. Si ce serveur a disparu, ouvrez un autre flux avec `subscribe(curseur)` |
| Topic, écouteur | Il continue de lui-même après le dernier message reçu, sur un membre dès que le topic se lit de nouveau, sur un client avec n'importe quel serveur prêt. Si le serveur le refuse pour de bon, par exemple parce que le jeton a été retiré, `onEnd` reçoit la raison et rien ne vient ensuite |
| Topic, `publishAsync` | La publication en cours échoue avec une issue inconnue. Celles qui attendent sont envoyées, ou échouent à leur tour |
| Session CP | Elle appartient au serveur qui l'a ouverte. Après un redémarrage de ce serveur ou la fin du bail, ouvrez-en une nouvelle : les verrous et les permis sont libres, les données CP restent |
| Session CP, `drainPermits` à la réponse perdue | La session tient peut-être les permis. Fermez-la : ils reviennent |
| Tâche | `execute` ne rend sa réponse qu'à l'appelant. `submitDetached` garde le résultat : redemandez-le avec le même identifiant |

Un message `Kind.LOST` dans un flux dit que des messages ont été écrasés avant d'être lus.
