[Guides Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](multimap.md)

<!-- Garder synchronisé avec multimap.md. -->

# MultiMap

Plusieurs valeurs distinctes sous une clé, ajoutées et retirées une à une sans lire les autres d’abord.

## Essayer

```java
static void follow(Legio legio) {
    LegioMultiMap<String, String> orders = legio.multiMap("orders");
    orders.add("ada", "order-1");      // true
    orders.add("ada", "order-2");      // true
    orders.add("ada", "order-1");      // false : déjà là, elle garde sa place
    orders.values("ada");              // [order-1, order-2]
    orders.count("ada");               // 2
    orders.remove("ada", "order-1");   // true
    orders.removeAll("ada");           // [order-2], et la clé disparaît
}

try (LegioNode node = LegioNode.start(); Legio client = Nuntius.connect(uri, token)) {
    follow(node);
    follow(client);
}
```

Lancez `./gradlew demo -Pdemo=multimap` pour voir deux membres écrire sous la même clé.

Les types sont `io.fginc.legio.api.Legio` et `io.fginc.legio.api.LegioMultiMap`. Les membres ont besoin
du module [`legio-collections`](../../legio-collections/README.fr.md), tous dans la même version. Le serveur l’inclut. Pour des clés et
des valeurs autres que du texte, donnez un `Codec` pour chacune, comme pour une [map](maps.fr.md#le-même-code-sur-un-membre-et-sur-un-client) :

```java
LegioMultiMap<Integer, Long> lots = legio.multiMap("lots", Codec.INTEGER, Codec.LONG);
```

| | Membre de données | Membre léger | Nuntius, un serveur | Nuntius, plusieurs serveurs |
|---|---|---|---|---|
| Les six méthodes | oui | oui | oui | oui |
| Condition | `legio-collections` sur chaque membre | la même | un serveur qui offre `multimap/1` | l’appel va à un serveur qui offre `multimap/1` |

## Règles

| Sujet | Règle |
|---|---|
| Ordre | celui dans lequel les valeurs ont été ajoutées, le même pour tous les lecteurs |
| Doublons | refusés : `add` répond `false`, et la valeur garde sa place |
| Égalité | deux valeurs sont égales quand leurs textes encodés en UTF-8 le sont, pas selon `equals` |
| Valeurs par clé | `MAX_VALUES`, 10 000 au plus |
| Octets par clé | `MAX_BYTES`, 1 Mio au plus : la somme des valeurs en UTF-8 |
| Au-delà d’une limite | `add` lève une `IllegalStateException` et ne change rien |
| Clé sans valeur | n’existe pas : `values` rend une liste vide, `count` rend 0 |
| Dernière valeur retirée | la clé disparaît avec elle |
| Clés et noms | les mêmes règles que pour une map ; les noms réservés sont refusés |
| Nom partagé avec une map | deux structures séparées, avec les mêmes droits d’accès |

Des valeurs distinctes permettent de répéter un appel sans risque : ajouter deux fois donne le même contenu qu’ajouter
une fois. Si une valeur peut revenir plusieurs fois, mettez ce qui la distingue dans le texte, par exemple un identifiant.

## Modifications concurrentes

Chaque méthode est une seule étape atomique sur sa clé, exécutée par le primaire de la partition :

- deux rédacteurs sur la même clé gardent chacun leurs valeurs, sans verrou ni reprise dans votre code ;
- si deux rédacteurs ajoutent la même valeur, un seul obtient `true` ;
- `values` ne montre jamais la moitié d’une modification ;
- une valeur retirée par `removeAll` n’est rendue qu’à un seul appelant.

Rien n’est atomique entre deux clés, ni entre deux appels. `count` suivi de `add` n’est pas une réservation.

## Coût d’une modification

Les valeurs d’une clé forment une seule entrée. `add` et `remove` n’envoient que la valeur au primaire, mais celui-ci
réécrit ensuite toute l’entrée et l’envoie à chaque sauvegarde. Un ajout à une clé qui porte 1 Mio, avec une
sauvegarde, déplace donc environ 1 Mio entre les membres pour une petite valeur. Remplir une clé
valeur par valeur coûte au total le carré de sa taille.

- Gardez quelques dizaines ou centaines de valeurs par clé. Les limites protègent le cluster, elles ne sont pas une cible.
- Pour une liste qui grandit sans fin, ajoutez le jour ou un numéro à la clé.
- `count` ne rend que le nombre. `values` et `removeAll` transfèrent toute la liste.

## Pannes

Une modification confirmée est sur le primaire et sur les sauvegardes qui ont répondu. Elle a les garanties d’une écriture
dans une map [sans niveau explicite](maps.fr.md#cohérence-par-opération). Les entrées suivent
leur partition quand un membre arrive, part ou tombe.

| Ce qui arrive | Ce que reçoit l’appelant | Que faire |
|---|---|---|
| Le primaire s’arrête avant l’envoi | l’appel attend le primaire suivant | rien |
| La réponse à une lecture se perd | un membre redemande ; Nuntius lève une `LegioException` | relire |
| La réponse à une écriture se perd | `UnknownOutcomeException` : la modification a pu être appliquée, une fois | voir plus bas |
| La clé est pleine | `IllegalStateException`, rien n’a changé | retirer des valeurs ou prendre une autre clé |
| Le serveur est plus ancien | `UnsupportedCapabilityException`, rien n’a changé | mettre à jour le serveur |
| Le serveur refuse l’accès | `LegioException`, causée par une `HttpStatusException` 401 ou 403 | vérifier les droits |

Après une `UnknownOutcomeException`, un second appel donne toujours le contenu voulu :

- `add` de nouveau : la valeur est là une fois. `false` peut vouloir dire que le premier appel l’avait ajoutée ;
- `remove` de nouveau : la valeur est partie. `false` peut vouloir dire que le premier appel l’avait retirée ;
- `removeAll` de nouveau : la clé est vide, mais les valeurs prises par le premier appel ne sont pas rendues. Si vous devez
  traiter chaque valeur, lisez-les avec `values`, traitez-les, puis retirez-les une à une avec `remove`.

Si un autre programme modifie la même valeur entre-temps, le second appel s’applique à ce qu’il trouve : un `add`
répété peut remettre une valeur que quelqu’un vient de retirer.

Si une partition réseau coupe le cluster, les deux côtés peuvent accepter des modifications de la même clé. À la réunion, une
des deux listes est gardée entière : elles ne sont pas fusionnées. La [protection split brain](cluster.fr.md#protection-split-brain) l’évite.

Les valeurs restent en mémoire. Ni le chiffrement des maps ni les maps persistantes ne les couvrent.

## En HTTP

Nuntius utilise la capacité `multimap/1`, que le serveur [annonce](maps.fr.md#capacités-dun-serveur). Un serveur
qui ne l’a pas ignore les routes et ne change rien. Les [routes](../../legio-server/README.fr.md#structures-distribuées)
suivent les droits donnés au nom exact : `read=orders` pour `values` et `count`, `rw=orders` pour les
modifications. Le client Python offre les mêmes opérations avec `multi_map("orders")`.
