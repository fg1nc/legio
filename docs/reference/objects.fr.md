[Guides Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](objects.md)

<!-- À tenir à jour avec objects.md. -->

# Objets distribués

`legio.objects()` liste les objets nommés d’un cluster, en mesure un et le détruit. Les mêmes appels marchent sur un membre
et avec Nuntius.

## Essayer

```java
static void retirer(Legio legio, String queue) {
    DistributedObjects objects = legio.objects();
    for (var object : objects.list(DistributedObjects.QUEUE).objects()) {
        long waiting = objects.statistics(object).cluster().get("elements");
        System.out.println(object.name() + " : " + waiting);
    }
    objects.destroy(DistributedObjects.QUEUE, queue);   // true : elle contenait quelque chose
    objects.destroy(DistributedObjects.QUEUE, queue);   // false : il ne reste rien, rappeler est sans danger
}

try (LegioNode node = LegioNode.start(); Legio client = Nuntius.connect(uri, operatorToken)) {
    retirer(node, "orders-2025");
    retirer(client, "orders-2026");
}
```

Lancer `./gradlew demo -Pdemo=objects` pour voir une file détruite et son nom réutilisé.

| | Membre de données | Membre lite | Nuntius, un serveur | Nuntius, plusieurs serveurs |
|---|---|---|---|---|
| `list`, `statistics`, `destroy` | oui | oui | oui | oui |
| Condition | aucune | aucune | jeton opérateur, serveur qui offre `objects/1` | l’appel va à un serveur qui offre `objects/1` |

## Types

Un objet a un type et un nom. Deux objets de types différents peuvent porter le même nom : détruire la file `orders` laisse la
map `orders`. Un objet existe tant qu’il contient quelque chose. Ouvrir un accès ne crée rien.

| Type | Objet | Mesures `cluster` | Mesures `local` |
|---|---|---|---|
| `map` | `map(name)` | entrées, mémoire, lectures trouvées ou non, écritures, retraits, écouteurs et les autres de `stats()` | les mêmes, pour le membre qui répond |
| `queue`, `topic`, `ring-buffer` | `queue`, `topic`, `ringBuffer` | `elements`, `capacity`, `bytes`, `oldest-sequence`, `next-sequence` | aucune |
| `multimap` | `multiMap` | `keys`, `bytes` | aucune |
| `list` | `list` | `elements`, `bytes` | aucune |
| `replicated-map` | `replicatedMap` | aucune | `entries`, `listeners` |
| `set` | `crdtSet` | aucune | `elements`, `listeners` |
| `counter` | `counter` | aucune | `total`, `listeners` |
| `lock` | verrou d’une session CP | `holds`, `waiters` | aucune |
| `semaphore` | sémaphore d’une session CP | `available`, `held`, `waiters` | aucune |
| `atomic-long` | compteur CP | `value` | aucune |
| `atomic-reference` | `atomicReference` | `bytes` | aucune |
| `count-down-latch` | `countDownLatch` | `count` | aucune |
| `cp-map` | map CP | `entries`, `bytes` | aucune |

`DistributedObjects` a une constante par type. Les types de `queue` à `counter` demandent le module
[`legio-collections`](../../legio-collections/README.fr.md), les six derniers des membres CP. Un cluster qui ne les a pas ne les
liste pas et refuse leur nom par une `IllegalArgumentException`. Un serveur plus récent que le client peut lister d’autres types.

**Local ou cluster.** `cluster()` mesure tout l’objet : chaque membre donne la même réponse. `local()` est ce que le membre
`observer()` est seul à savoir, sa propre copie ou ce qu’il a fait depuis son démarrage : un autre membre donne d’autres valeurs. Ne jamais
additionner les deux groupes. Les structures que chaque membre copie n’ont que des mesures locales, car leurs copies s’accordent
[un peu plus tard](services.fr.md#compteurs-et-sessions).

**Complet ou non.** `list().complete()` vaut `false` quand une partie du cluster n’a pas répondu : des objets peuvent manquer. `statistics`
lève une `LegioException` dans le même cas, plutôt qu’un nombre partiel.

## Ce que fait une destruction

`destroy` retire le contenu de chaque membre, des copies de secours et des disques. **C’est irréversible.** Le nom peut resservir
aussitôt, pour un objet vide.

`destroy` rend la main une fois que chaque copie a confirmé : n’importe quel membre peut alors s’arrêter sans ramener le contenu. Les maps
répliquées, ensembles et compteurs ont une copie sur chaque membre. Pour eux, il rend la main une fois que chaque membre a
confirmé ou n’a pas pu être joint, et ces derniers apprennent la destruction par les autres.

| Sujet | Après la destruction |
|---|---|
| Accès déjà ouverts | toujours valables, sur chaque membre et client. La prochaine écriture crée un nouvel objet, et son auteur fixe à nouveau la capacité |
| Écouteurs | toujours inscrits, ils suivent le nouvel objet |
| Écouteurs d’éléments d’une file ou d’un ensemble | un retrait par élément détruit |
| Écouteurs d’entrées d’une map ou d’une map répliquée | une map ne donne aucun événement, comme pour `clear`. Une map répliquée donne un retrait par clé |
| Écouteurs et flux d’un topic | au premier message du nouveau topic, une perte dont le nombre est inconnu (-1) |
| Lecteurs d’un ring buffer | `SequenceGoneException` pour les anciennes positions. Aucune séquence n’est donnée deux fois |
| Le parcours d’une liste en cours | `ConcurrentModificationException`, comme quand un autre programme modifie la liste |
| [Vues](maps.fr.md#vue-locale-par-requête) ouvertes sur la map | vidées, puis elles suivent la nouvelle map |
| Une lecture ou une écriture en cours | faite avant la destruction, puis détruite, ou faite après, dans le nouvel objet |
| L’attente d’un élément | continue, et reçoit un élément du nouvel objet |
| Un verrou ou des permis détenus, ou attendus | `IllegalStateException`, rien ne change |
| Un compte à rebours au-dessus de zéro | `IllegalStateException`, rien ne change : ceux qui attendent prendraient la destruction pour la fin du compte. Le compter jusqu’à zéro. À zéro, il ne reste rien à détruire |
| Jetons des verrous | continuent de croître après la destruction |
| Une transaction ouverte qui a lu la map CP | refusée à la validation |
| La base derrière une map | intacte, comme ses écritures encore en attente. Une lecture suivante peut recharger la valeur |

`destroy` répond si l’objet contenait quelque chose. La rappeler après un échec : ce qui est déjà détruit le reste.

| Échec | Sens | Que faire |
|---|---|---|
| `UnknownOutcomeException` | une copie n’a pas confirmé à temps : une partie de l’objet peut rester | rappeler |
| `IllegalStateException` | le verrou ou le sémaphore est utilisé, ou le compte à rebours est au-dessus de zéro | le libérer, ou compter jusqu’à zéro |
| `IllegalArgumentException` | type inconnu, nom invalide, ou nom réservé par Legio | corriger l’appel |
| une autre `LegioException` | refus, rien n’a changé : membre plus ancien encore présent, cluster passif, [trop peu de membres](cluster.fr.md#protection-split-brain), droit absent | lever la cause |

## Rien ne revient

Une copie qui a manqué la destruction, parce que son membre était isolé ou arrêté, ne ramène pas le contenu à son retour.
Ce qu’elle garde est comparé à la destruction, puis jeté.

| Famille | Ce qui reste des écritures faites de l’autre côté d’une coupure |
|---|---|
| Maps, maps répliquées, ensembles | celles faites après la destruction, comme pour tout [retrait](cluster.fr.md#conflits-entre-copies) |
| Files, topics, listes, multimaps, ring buffers, compteurs | aucune de celles faites dans l’ancien objet, même plus tard : elles contiennent ses anciens éléments |
| Verrous, sémaphores, comptes à rebours, valeurs atomiques, maps CP | une telle écriture n’existe pas : sans majorité, un membre CP ne change rien |

Pour les maps, files, topics, listes, multimaps et ring buffers, la destruction est retenue pendant `tombstoneTtl`, 10 minutes par défaut, comme
un retrait. Un membre resté arrêté plus longtemps [jette sa propre copie](maps.fr.md#maps-persistantes). Un membre qui a tourné isolé plus longtemps
peut ramener des entrées : après une telle coupure, rappeler `destroy`. Pour les maps répliquées, ensembles et compteurs,
la destruction est retenue tant que le cluster tourne : elle coûte quelques dizaines d’octets par nom détruit.

Les dates viennent des horloges des membres. Les garder à l’heure : une entrée écrite par un
membre dont l’horloge avance peut compter comme écrite après la destruction.

Une sauvegarde faite avant contient toujours les données. Restaurée tant que la destruction est retenue, ses entrées sont refusées, comme les
[entrées retirées](maps.fr.md#maps-persistantes). Restaurée plus tard, elle ramène la map.

## Droits et trace

En HTTP, les trois opérations demandent le jeton opérateur, quels que soient les droits d’un client sur la map. Sans
jeton configuré, `list` et `statistics` répondent sur l’interface locale et `destroy` est refusée.

`destroy` prend un nom exact. Aucun caractère n’est un motif : `orders*` détruit l’objet appelé `orders*` et aucun autre.
Les noms qui commencent par `__legio` ne sont ni listés ni détruits.

L’[audit d’administration](../guides/audit.fr.md) note `object.destroy`, sans le nom. Le membre qui l’a exécutée écrit le type et le
nom dans son log.

## En HTTP

Nuntius utilise la capacité `objects/1`, que le serveur [annonce](maps.fr.md#capacités-dun-serveur). Il atteint chaque type
du tableau ci-dessus, avec les mêmes résultats qu’un membre. Un serveur plus ancien ne change rien et donne une
`UnsupportedCapabilityException`. Les routes sont dans le [contrat HTTP](../../clients/openapi.yaml), sous `/portable/object/`.
Le client Python offre les mêmes opérations avec `client.objects()`.

Pendant une mise à jour du cluster, `destroy` est refusée tant qu’un membre de données a une version qui ne la connaît pas. Pour les types CP, mettre à jour chaque
membre CP avant la première `destroy` : jusque-là une `list` peut être incomplète.

## Non couvert

- Les tâches, plannings, calculs détachés et flux ont des propriétaires et des exécutions en cours. Utiliser `cancel`, `removeJob` et `cancelStream`.
- Les [arborescences de fichiers](files.fr.md) ont leur propre suppression.
- Un cache JCache garde [`destroyCache`](../../legio-jcache/README.fr.md).
