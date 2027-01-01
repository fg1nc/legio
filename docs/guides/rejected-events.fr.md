<!-- À garder synchronisé avec rejected-events.md. -->

# Versionner les événements et rejouer les rejets

[English](rejected-events.md)

Un producteur envoie un `EventSchema.Event<T>` portant un identifiant stable, une version de schéma
positive, le temps de l’événement en millisecondes depuis l’époque Unix et une charge utile.
`EventSchema` appelle la même fonction pour les anciennes versions et la version courante.
Elle valide les données et les convertit dans le format courant. Les identifiants et les dates
restent inchangés.

Installez `legio-collections` sur tous les membres pour les topics et activez le service de flux
sur les exécuteurs. Les types des événements et la fonction de migration doivent être disponibles
sur ces membres. Avec les [imports du client de flux](../../legio-stream-client/README.fr.md), sur un membre exécutant le service,
on peut par exemple convertir des montants en centimes.

```java
import io.fginc.legio.stream.api.*;
import io.fginc.legio.stream.api.EventSchema.Event;
import java.math.BigDecimal;
import java.time.Duration;

var streams = Streams.on(node);
var errors = new DeadLetters<String>("orders-invalid", 4096);
var schema = new EventSchema<String, Long>(2, event -> {
    if (event.payload() == null) throw new EventSchema.Rejected("MISSING_AMOUNT");
    try {
        var amount = new BigDecimal(event.payload());
        return (event.version() == 1 ? amount.movePointRight(2) : amount).longValueExact();
    } catch (NumberFormatException | ArithmeticException invalid) {
        throw new EventSchema.Rejected("INVALID_AMOUNT");
    }
});
var orders = streams.from(TopicStreamSource.<Event<String>>of("orders", 4096),
        WatermarkStrategy.eventTime(Event::time, Duration.ofSeconds(5)));
var job = schema.apply(orders, errors)
        .to(TopicStreamSink.of("orders-cents", 4096))
        .start("validate-orders");
```

- Une version supérieure à 2 donne le code `UNSUPPORTED_VERSION`. Pour les autres rejets,
  la migration doit lancer `EventSchema.Rejected` avec un code non sensible. **La file contient
  les événements d’origine**, à protéger comme le topic source.
- Une panne de publication, une erreur inattendue ou un événement illisible avant la migration
  fait échouer la sous-tâche. Pour isoler des erreurs de format, conservez une enveloppe décodable
  et analysez la charge utile dans la fonction.
- Chaque rejet est publié immédiatement dans le topic dédié. La reprise d’un checkpoint ou
  d’un savepoint peut dupliquer les rejets et les sorties. Dédupliquez sur l’identifiant métier.
  Les publications dans les deux topics ne sont pas atomiques.

## Examiner le retard et rejouer un intervalle

```java
long offset = 0L; // position durable du lecteur, à fournir par l’application
long behind = errors.lag(node, offset);
var page = errors.read(node, offset, 100);
for (var failure : page.messages()) {
    System.out.println(failure.event().id() + " " + failure.reason());
}
long next = page.first() + page.messages().size();
```

Le retard compte les enregistrements à partir de la position demandée, avant filtrage temporel.
Les lectures ne déplacent aucun curseur. Conservez `next` après traitement de la page.
Si la capacité est dépassée ou si la position est au-delà de la fin, le lecteur signale une
`IllegalStateException`. Dans ce cas, vérifiez l’archive source et décidez explicitement
de reprendre depuis une position disponible.

Après correction de la migration, créez un flux de reprise séparé. Ici, `corrected` est le
nouveau schéma de type `EventSchema<String, Long>`, et `from` et `until` sont des `long`.

```java
var replay = errors.replay(node, offset, from, until);
var retry = streams.from(replay, WatermarkStrategy.eventTime(Duration.ofSeconds(5)));
var repair = corrected.apply(retry, new DeadLetters<String>("orders-still-invalid", 4096))
        .to(TopicStreamSink.of("orders-cents", 4096))
        .start("repair-orders");
```

Le rejeu fige la fin du journal lors de l’appel à `replay`. Il examine chaque entrée dans l’ordre
du topic et émet les événements dont la date d’origine appartient à `[from, until[`, y compris si
ces dates ne sont pas triées. La position conservée dans un checkpoint est la prochaine séquence
à examiner. La fin figée ne bloque pas la rotation du topic. Toute position expirée pendant la
reprise provoque un échec. Conservez le même journal pendant la reprise et dimensionnez sa capacité
pour toute la durée de l’incident. Ce contrat concerne le rejeu strict de la file de rejets.
Le connecteur général `TopicStreamSource` conserve sa politique de saut avec avertissement.
