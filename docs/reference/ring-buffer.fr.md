[Guides Legio](../README.fr.md) / [Référence](../REFERENCE.fr.md) · [English](ring-buffer.md)

<!-- À garder synchronisé avec ring-buffer.md. -->

# RingBuffer

Les derniers éléments ajoutés, chacun avec un numéro qui ne change jamais. Lire ne retire rien : chaque lecteur garde sa
position et avance à son rythme.

## Essayer

```java
static void follow(Legio legio) throws InterruptedException {
    LegioRingBuffer<String> readings = legio.ringBuffer("readings", 1_000);   // keeps the last 1,000
    long first = readings.add("12.4");
    readings.add("12.7");
    readings.readOne(first).value();                                           // 12.4

    long position = LegioRingBuffer.OLDEST;
    while (true) {
        try {
            var batch = readings.read(position, 100, Duration.ofSeconds(30));  // waits for an element
            if (batch.elements().isEmpty()) return;                            // nothing for 30 seconds
            for (var element : batch.elements()) store(element.sequence(), element.value());
            position = batch.next();
        } catch (SequenceGoneException gone) {
            position = gone.resumeAt();                                        // elements were missed
        }
    }
}

try (LegioNode node = LegioNode.start(); Legio client = Nuntius.connect(uri, token)) {
    follow(node);
    follow(client);
}
```

Lancez `./gradlew demo -Pdemo=ring-buffer` pour voir deux lecteurs suivre le même journal, l'un d'eux trop lentement.

Les types sont `io.fginc.legio.api.Legio`, `LegioRingBuffer` et `SequenceGoneException`. Les membres ont besoin
du module [`legio-collections`](../../legio-collections/README.fr.md), tous dans la même version. Le serveur l'embarque. Pour des
éléments autres que du texte, donnez un `Codec` :

```java
LegioRingBuffer<Long> temperatures = legio.ringBuffer("temperatures", 1_000, Codec.LONG);
```

| | Membre de données | Membre lite | Nuntius, un serveur | Nuntius, plusieurs serveurs |
|---|---|---|---|---|
| Toutes les méthodes | oui | oui | oui | oui |
| Condition | `legio-collections` sur chaque membre | la même | un serveur qui propose `ringbuffer/1` | l'appel va à un serveur qui propose `ringbuffer/1` |

RingBuffer ou [topic](services.fr.md) ? Un topic pousse ses messages vers un abonné, et un membre peut garder la position
d'un abonné par son nom. Un RingBuffer se lit par position : tout élément gardé peut être relu, un journal plein peut refuser, et un lecteur
apprend exactement ce qu'il a manqué.

## Règles

| Sujet | Règle |
|---|---|
| Capacité | de 1 à `MAX_CAPACITY`, 10 000. Le premier ajout la fixe. Un objet ouvert avec une autre capacité lève une `IllegalArgumentException` à l'usage |
| Taille d'un élément | `MAX_ELEMENT_BYTES`, 1 Mio au plus en UTF-8 |
| Taille des éléments réunis | `MAX_BYTES`, 4 Mio au plus. Au-delà le journal est plein, même sous sa capacité |
| Journal plein, `add(element)` | les plus anciens éléments laissent la place |
| Journal plein, `add(element, Overflow.REFUSE)` | rend `FULL`, -1, et ne change rien. Les lecteurs ne libèrent aucune place |
| Ordre | celui des séquences, le même pour tous les lecteurs |
| Lot | `read(position, max)` rend au plus `max` éléments, et `next()`, la position à lire ensuite |
| Bornes | `bounds()` rend la plus ancienne séquence, la plus récente et le nombre d'éléments, en une étape. Vide : 0, -1 et 0 |
| Nom partagé avec une map | deux structures distinctes, avec les mêmes droits d'accès |

La réponse d'une lecture dépend de la position :

| Position | Réponse |
|---|---|
| `OLDEST`, -1 | à partir du plus ancien élément gardé |
| 0 | à partir du tout premier élément ajouté : perdue dès qu'un élément est écrasé |
| La séquence d'un élément gardé | à partir de cet élément |
| `batch.next()` ou `bounds().next()` | ce qui a été ajouté depuis. Rien encore : un lot vide, aussitôt ou à la fin de l'attente |
| Un élément écrasé ou perdu | `SequenceGoneException`, aussitôt même avec une attente |

L'exception donne `oldest()`, la plus ancienne séquence gardée, et `resumeAt()`, la première position après le trou.
Aucune lecture ne saute des éléments que le journal sait avoir abandonnés.

## Séquences

Une séquence est un nombre de 64 bits, grand dès le départ : environ 1,17 × 10¹⁷ en 2027. En JSON c'est une chaîne, car
les nombres de JavaScript perdent des chiffres au-delà de 2⁵³.

**Ce qui est promis.** Dans un journal, les séquences ne font que croître, et une séquence ne désigne jamais deux éléments. Cela reste
vrai après un changement de primaire, après la perte de toutes les copies, et des deux côtés d'une coupure réseau, aux conditions ci-dessous.

**Comment.** Le primaire numérote les éléments l'un après l'autre. Quand un autre membre devient primaire, ou quand les
sauvegardes changent, le numéro suivant est pris à l'horloge, bien au-dessus de ceux déjà donnés. Un primaire qui a manqué
les derniers ajouts, ou qui repart de rien, ne peut donc pas redonner leurs numéros. Les numéros sautent aussi
sans aucun changement du cluster, chaque fois qu'ils terminent un bloc de 65 536. La numérotation peut partir de n'importe où dans un bloc :
cela peut donc venir après quelques éléments.

**Sur quoi cela repose.** Les horloges des membres doivent s'accorder à mieux que le temps de constater une panne, quelques
secondes. NTP y suffit. Un cas demeure : si les deux côtés d'une coupure reprennent leur numérotation à la même milliseconde, chacun part
d'un autre endroit de celle-ci, et leurs numéros peuvent se rejoindre après quelques milliers d'éléments.

**Ce que cela implique pour votre code.** Les numéros sautent. Des éléments consécutifs ont d'ordinaire des séquences consécutives, mais
ne soustrayez pas des séquences pour compter des éléments, et ne calculez pas vous-même la position suivante. `batch.next()` franchit un saut
sans exception quand rien n'est connu comme manquant.

## Pannes

Un ajout confirmé est sur le primaire et sur les sauvegardes qui ont répondu à temps. Il a les garanties d'une écriture
de map [sans niveau explicite](maps.fr.md#cohérence-par-opération).

| Ce qui se passe | Ce que reçoit l'appelant | Que faire |
|---|---|---|
| Un membre arrive ou part proprement | rien : les éléments suivent, et les numéros sautent | rien |
| Le primaire s'arrête avant l'envoi de l'appel | l'appel attend le primaire suivant | rien |
| La réponse à une lecture se perd | un membre redemande ; Nuntius lève une `LegioException` | relire la même position |
| La réponse à un ajout se perd | `UnknownOutcomeException` : l'élément a été ajouté une fois, ou pas du tout | lire la fin du journal avant de recommencer, ou accepter un doublon |
| Le nouveau primaire a manqué les derniers ajouts | un lecteur qui les avait lus reçoit une `SequenceGoneException` | reprendre à `resumeAt()` |
| Toutes les copies sont perdues | `SequenceGoneException` pour toute position connue, `resumeAt()` vaut 0 | reprendre à 0 |
| Une coupure se termine | un côté garde ses éléments. Les lecteurs de l'autre côté reçoivent une `SequenceGoneException` | reprendre à `resumeAt()` |
| Le serveur est plus ancien | `UnsupportedCapabilityException`, rien n'a changé | mettre le serveur à jour |
| Le serveur refuse l'accès | `LegioException`, causée par une `HttpStatusException` 401 ou 403 | vérifier les droits |

Une perte est silencieuse. Si le primaire tombe avant qu'une sauvegarde ait reçu un élément, et qu'aucun lecteur ne l'avait lu, personne ne peut
savoir qu'il a existé : les lecteurs voient un saut, sans exception. Son auteur a reçu une `UnknownOutcomeException`, ou une réponse si les
sauvegardes n'ont pas répondu à temps. `clusterInfo()` indique si les copies sont complètes.

La [protection split brain](cluster.fr.md#protection-split-brain) empêche le plus petit côté d'accepter des ajouts.
Les éléments restent en mémoire et ne sont couverts ni par le chiffrement des maps, ni par les maps persistantes.

## Coût

Tout le journal est une entrée d'une seule partition. Un ajout n'envoie que l'élément au primaire, mais le primaire réécrit ensuite
l'entrée et l'envoie à chaque sauvegarde. Un journal de 1 Mio déplace environ 1 Mio par ajout et par sauvegarde.

- Gardez quelques centaines de petits éléments si les ajouts sont fréquents. Les limites protègent le cluster, ce ne sont pas des objectifs.
- Répartissez un flux chargé sur plusieurs journaux, un par appareil ou par jour par exemple.
- Une lecture ne rend que les éléments demandés. Une lecture qui attend redemande au primaire au moins cinq fois par seconde.

## Par HTTP

Nuntius utilise la capacité `ringbuffer/1`, que le serveur [annonce](maps.fr.md#capacités-dun-serveur). Un serveur
qui ne l'a pas ne connaît pas les routes et ne change rien. Les [routes](../../legio-server/README.fr.md#structures-distribuées)
suivent les droits donnés au nom exact : `read=readings` pour `read` et `bounds`, `rw=readings` pour `add`.
Le client Python propose les mêmes opérations avec `ring_buffer("readings", 1000)`.
