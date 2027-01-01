[Guides Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](list.md)

<!-- À garder synchronisé avec list.md. -->

# List

Une liste ordonnée partagée par le cluster. Elle garde les doublons, et chaque élément se lit, se remplace ou se retire par son indice.

## Essayer

```java
static void prepare(Legio legio, String order) {
    LegioList<String> steps = legio.list(order);
    steps.add("unload");                             // 0, its index
    steps.add("check");
    steps.add("unload");                             // a duplicate is kept
    steps.add(0, "open");                            // the others move up by one
    steps.set(2, "weigh");                           // "check", the element replaced
    steps.remove(3);                                 // "unload", the element removed

    String cursor = null;
    do {
        var page = steps.page(cursor, 500);
        page.elements().forEach(System.out::println); // open, unload, weigh
        cursor = page.next();
    } while (cursor != null);
}

try (LegioNode node = LegioNode.start(); Legio client = Nuntius.connect(uri, token)) {
    prepare(node, "order-1");
    prepare(client, "order-2");
}
```

Lancez `./gradlew demo -Pdemo=list` pour voir deux membres modifier la même liste, et un parcours apprendre qu'il doit recommencer.

Les types sont `io.fginc.legio.api.Legio` et `LegioList`. Les membres ont besoin du module
[`legio-collections`](../../legio-collections/README.fr.md), tous dans la même version. Le serveur l'embarque. Pour des
éléments autres que du texte, donnez un `Codec` :

```java
LegioList<Integer> scores = legio.list("scores", Codec.INTEGER);
```

| | Membre de données | Membre lite | Nuntius, un serveur | Nuntius, plusieurs serveurs |
|---|---|---|---|---|
| Toutes les méthodes | oui | oui | oui | oui |
| Condition | `legio-collections` sur chaque membre | la même | un serveur qui propose `list/1` | l'appel va à un serveur qui propose `list/1` |

Une liste, une [file](services.fr.md) ou un [journal circulaire](ring-buffer.fr.md) ? Une file donne chaque élément à un seul consommateur. Un journal
circulaire numérote ses éléments une fois pour toutes et abandonne les plus anciens. Une liste garde tout jusqu'au retrait, dans l'ordre que vous choisissez.

## Règles

| Sujet | Règle |
|---|---|
| Nombre d'éléments | `MAX_SIZE`, 10 000 au plus |
| Taille des éléments ensemble | `MAX_BYTES`, 1 Mio au plus en UTF-8 |
| Liste pleine | `add` lève une `IllegalStateException`, et `set` aussi avec un élément trop long. Rien n'a changé |
| Indice de `get`, `set`, `remove` | de 0 à `size() - 1`. En dehors : `IndexOutOfBoundsException`, rien n'a changé |
| Indice de `add(index, element)` | de 0 à `size()`. La taille ajoute à la fin |
| Doublons | gardés, chacun à son indice |
| `null` | refusé |
| Liste vide | ne prend pas de mémoire. Une liste existe dès qu'elle a un élément |
| Nom partagé avec une map | deux structures distinctes, avec les mêmes droits d'accès |

## Modifications concurrentes

Chaque méthode est une étape atomique, exécutée par le primaire de la liste. Toutes les écritures, d'où qu'elles viennent, suivent un seul ordre, et
chaque lecteur voit leur résultat dans cet ordre. Deux membres qui ajoutent en même temps gardent chacun leur élément, l'un après l'autre.

**Un indice n'est vrai qu'au moment de l'appel.** Si quelqu'un insère ou retire un élément avant lui, le
même indice désigne un autre élément à votre appel suivant. `get(3)` suivi de `remove(3)` peut retirer un élément que vous n'avez pas
lu. `set` et `remove` rendent l'élément qu'ils ont pris : comparez-le à celui que vous attendiez.

Aucune opération ne cherche un élément par sa valeur, ni ne vérifie l'élément avant de le remplacer. Quand plusieurs programmes modifient les mêmes positions,
confiez ce travail à l'un d'eux, ou gardez un [verrou CP](cluster.fr.md#verrous-compteurs-et-sémaphores-cp) autour de la lecture et de l'écriture.

## Lire une longue liste

`page(cursor, limit)` donne des éléments consécutifs et le curseur de la page suivante : `null` pour commencer, puis
`page.next()`, jusqu'à `null`. Le curseur est un texte. Il vaut sur chaque membre et chaque client du cluster, n'expire pas et
ne retient rien sur les membres.

| Entre deux pages | Ce que fait le parcours |
|---|---|
| Un élément est ajouté à la fin | il continue, et le voit |
| Un élément est remplacé | il continue, et le voit avant ou après le changement |
| Un élément est inséré avant la fin, ou retiré | `ConcurrentModificationException` |
| Un autre membre devient le primaire, et la liste est modifiée | `ConcurrentModificationException` |

Un parcours ne saute donc jamais un élément et n'en donne jamais un deux fois sans vous le dire. Après l'exception,
recommencez avec `null`.

Une page est lue en une seule étape. Avec `MAX_SIZE` comme limite, c'est toute la liste à un même instant, 1 Mio au plus. Préférez-la quand
d'autres programmes insèrent et retirent sans arrêt : un parcours en plusieurs pages pourrait ne jamais arriver au bout.

## Pourquoi ce n'est pas une `java.util.List`

`java.util.List` promet un itérateur, `contains`, `equals`, `sort`, `subList` et des streams. À travers un réseau, chacun
ferait un appel par élément ou copierait tout, et aucun ne serait atomique. Pour cela, prenez une copie et travaillez dessus :

```java
List<String> copy = steps.page(null, LegioList.MAX_SIZE).elements();
```

## Pannes

Un changement confirmé est sur le primaire et sur les sauvegardes qui ont répondu à temps. Il a les garanties d'une écriture
de map [sans niveau explicite](maps.fr.md#cohérence-par-opération). L'ordre des éléments fait partie de ce qui est
copié : il survit à un changement de primaire.

| Ce qui se passe | Ce que reçoit l'appelant | Que faire |
|---|---|---|
| Un membre arrive ou part proprement | rien : la liste suit. Un parcours peut recevoir une `ConcurrentModificationException` | recommencer le parcours |
| Le primaire s'arrête avant l'envoi de l'appel | l'appel attend le primaire suivant | rien |
| La réponse à une lecture se perd | un membre redemande ; Nuntius lève une `LegioException` | relire |
| La réponse à une écriture se perd | `UnknownOutcomeException` : le changement a été fait une fois, ou pas du tout | voir plus bas |
| Le nouveau primaire a manqué les derniers changements | la liste telle qu'elle était avant eux. Un parcours qui avait lu plus loin reçoit une `ConcurrentModificationException` | recommencer le parcours |
| Toutes les copies sont perdues | une liste vide. Un parcours reçoit une `ConcurrentModificationException` | remplir la liste à nouveau |
| Une coupure se termine | un côté garde sa liste entière, les changements de l'autre côté sont perdus | voir plus bas |
| Le serveur est plus ancien | `UnsupportedCapabilityException`, rien n'a changé | mettre le serveur à jour |
| Le serveur refuse l'accès | `LegioException`, causée par une `HttpStatusException` 401 ou 403 | vérifier les droits |

**Après une `UnknownOutcomeException`, ne répétez pas simplement l'écriture.** Un second `add` peut ajouter l'élément deux fois, et un second
`remove` peut prendre l'élément suivant. Lisez d'abord la liste. Cela ne répond que si vous reconnaissez l'élément : mettez-y un
identifiant quand la liste peut en contenir d'égaux. Un second `set` est sans danger tant que personne ne déplace les éléments.

Si une partition réseau coupe le cluster, les deux côtés peuvent accepter des changements de la même liste. Quand ils se rejoignent, l'une
des deux listes est gardée entière : elles ne sont pas fusionnées. La [protection split brain](cluster.fr.md#protection-split-brain) empêche
le plus petit côté d'accepter des changements.

Les éléments restent en mémoire et ne sont couverts ni par le chiffrement des maps, ni par les maps persistantes.

## Coût

Toute la liste est une entrée d'une seule partition.

| Opération | Entre l'appelant et le primaire | Sur le primaire | Vers chaque sauvegarde |
|---|---|---|---|
| `add`, `set`, `remove` | un élément | réécrit toute la liste | toute la liste |
| `get` | un élément | saute les éléments avant l'indice | rien |
| `page` | les éléments de la page | saute les éléments avant la page | rien |
| `size` | un nombre | lit un nombre | rien |

Une liste de 1 Mio déplace donc environ 1 Mio par écriture et par sauvegarde, pour un petit élément. Remplir une liste un élément à la
fois coûte au total le carré de sa taille, et ajouter à la fin coûte autant qu'insérer au début.

- Gardez quelques centaines de petits éléments si les écritures sont fréquentes. Les limites protègent le cluster, ce ne sont pas des objectifs.
- Une liste ne se répartit jamais sur plusieurs membres. Découpez une grande liste en plusieurs, une par commande ou par jour par exemple.
- Pour lire beaucoup d'éléments, prenez des pages plutôt qu'un `get` par indice.

## Par HTTP

Nuntius utilise la capacité `list/1`, que le serveur [annonce](maps.fr.md#capacités-dun-serveur). Un serveur
qui ne l'a pas ne connaît pas les routes et ne change rien. Les [routes](../../legio-server/README.fr.md#structures-distribuées)
suivent les droits donnés au nom exact : `read=steps` pour `get`, `size` et `page`, `rw=steps` pour les
changements. Le client Python propose les mêmes opérations avec `list("steps")`.
