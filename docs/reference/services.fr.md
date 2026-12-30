[Guide de Legio](../README.fr.md) / [Référence](../../REFERENCE.fr.md) · [English](services.md)

<!-- À garder synchronisé avec services.md. -->

# Collections et services

Files, ensembles, compteurs, topics, sessions CP et tâches : ce que le même code peut faire sur un membre et par le client HTTP.

## Le même code sur un membre et sur un client

`io.fginc.legio.api.Legio` est le contrat commun. Le code écrit avec lui tourne sans changement sur un membre
de données, un membre lite et [Nuntius](../../legio-nuntius/README.md), le client HTTP. Les maps ont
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
| Topic : `publish`, `subscribe` à un curseur | oui | oui | oui |
| `watch`, `nextId` | oui | oui | oui |
| Vues typées des files, ensembles, topics et maps CP, par un `Codec` | oui | oui | oui |
| Session CP : verrous, sémaphores, compteurs, maps, `transact` | oui | oui | oui, réservée à l'opérateur |
| Session CP : `drainPermits`, `increasePermits`, `reducePermits` | oui | oui | capacité `cp-semaphore-permits/1`, réservée à l'opérateur |
| [Référence atomique](cluster.fr.md#références-atomiques), sans session | oui | oui | capacité `atomic-reference/1`, réservée à l'opérateur |
| Tâches : `execute` sur un membre quelconque, sur tous, sur un membre ou sur une clé, `submit`, `submitDetached`, `schedule`, `service` | oui | oui | oui, réservées à l'opérateur |
| Compteur : `read` et `add` avec l'observation d'un autre membre | oui | oui | non, une session la garde pour vous |
| `memberQueue` : `put` et `take` sans limite, `drainTo`, parcours, `remainingCapacity` | oui | oui | non |
| `memberSet` : vue `Set`, objets Java | oui | oui | non |
| `memberTopic` : position gardée sous un nom d'abonné, `publishAll`, `read` | oui | oui | non, gardez vous-même le curseur |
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

- Les codecs sont ceux des [maps typées](../../legio-api/README.md#maps-typées). Ils s'exécutent dans la JVM appelante.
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
[session](../../legio-api/README.md#sessions-cp) servent à cela. Le total est un entier signé de 64 bits, qui repart de l'autre borne en cas de dépassement.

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

## Attentes et limites

| Attente | Limite | Résultat à la fin |
|---|---|---|
| `queue.offer(value, timeout)` | 0 à 300 secondes | `false`, l'élément n'a pas été ajouté |
| `queue.poll(timeout)` | 0 à 300 secondes | `null` |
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
plus ancien, les opérations sur les [permis des sémaphores](cluster.fr.md#permis-des-sémaphores) sont refusées, quoi que proposent les autres.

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

La [référence atomique](cluster.fr.md#références-atomiques) lève les mêmes exceptions sur un membre et sur un client :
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
| Session CP | Elle appartient au serveur qui l'a ouverte. Après un redémarrage de ce serveur ou la fin du bail, ouvrez-en une nouvelle : les verrous et les permis sont libres, les données CP restent |
| Session CP, `drainPermits` à la réponse perdue | La session tient peut-être les permis. Fermez-la : ils reviennent |
| Tâche | `execute` ne rend sa réponse qu'à l'appelant. `submitDetached` garde le résultat : redemandez-le avec le même identifiant |

Un message `Kind.LOST` dans un flux dit que des messages ont été écrasés avant d'être lus.
