# legio-collections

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

Les files et les topics utilisent les sauvegardes des partitions. Le client
transmet uniquement l’opération et les éléments concernés. Le primaire
réplique encore la valeur complète vers ses sauvegardes à chaque modification, une seule fois par lot :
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
