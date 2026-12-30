[Guide de Legio](../README.fr.md) / [Référence](../../REFERENCE.fr.md) · [English](serialization.md)

<!-- À garder synchronisé avec serialization.md. -->

# Sérialiseurs

Clés et valeurs sont écrites dans un format compact : un identifiant de type (1 octet en général),
puis la valeur, entiers en longueur variable. Seule la JVM qui lit une valeur la désérialise ; les
nœuds qui la stockent n'ont pas besoin de ses classes.

| Valeurs | Format |
|---|---|
| `null`, `Boolean`, `Byte`, `Short`, `Character`, `Integer`, `Long`, `Float`, `Double`, `String`, `byte[]` | Compact, intégré |
| `UUID`, `BigInteger`, `BigDecimal`, `Instant`, `LocalDate`, `LocalTime`, `LocalDateTime`, `OffsetDateTime`, `ZonedDateTime`, `Duration`, `Period`, `Optional` | Compact, intégré |
| Toute `List`, tout `Set`, toute `Map` de valeurs supportées | Relues en `ArrayList`, `LinkedHashSet`, `LinkedHashMap` (ordre d'itération gardé) |
| Records et enums | Compact, sans sérialisation Java ; nom de classe dans les octets, ou identifiant si enregistré |
| Classe avec un `TypeSerializer` enregistré | Ce qu'écrit le sérialiseur, précédé de son identifiant |
| Autre objet `Serializable` | Sérialisation Java, si elle n'est pas désactivée |

```java
LegioConfig config = LegioConfig.builder()
        .registerType(Order.class, 100)          // record : identifiant stable au lieu du nom de classe
        .registerType(Status.class, 101)         // enum : écrit par nom de constante
        .typeSerializer(new MoneySerializer())   // autre classe : TypeSerializer<Money>, identifiant 102
        .javaSerialization(false)                // refuse la sérialisation Java, à l'écriture et à la lecture
        .build();
```

- **Identifiants** : à partir de 64 (en dessous, réservés à Legio), un octet jusqu'à 127. Chaque JVM
  qui lit ou écrit le type doit l'enregistrer avec le même identifiant. Un identifiant fait partie
  du format stocké : ne le réutilisez jamais pour un autre type. Un identifiant inconnu à la lecture
  donne une erreur qui le nomme.
- **Records sans enregistrement** : écrits avec leur nom de classe complet, rechargé à la lecture par
  le chargeur de classes du thread puis celui de Legio. Renommer ou déplacer la classe rend les
  valeurs déjà écrites illisibles ; enregistrer un identifiant l'évite et économise les octets du nom.
- **Évolution d'un record** : chaque composant est écrit avec son nom et sa longueur ; la lecture
  associe par nom et passe par le constructeur canonique (qui peut compléter ou refuser des valeurs).
    - composant ajouté depuis l'écriture : `null`, `0` ou `false` ;
    - composant retiré : ignoré, même si son type n'existe plus chez le lecteur ;
    - composants réordonnés : sans effet ;
    - composant **renommé** : c'est un retrait plus un ajout, la valeur est perdue ;
    - composant dont le **type change** : erreur à la lecture qui nomme le composant (gardez l'ancien
      nom pour l'ancien type, donnez un nom nouveau au nouveau).
- **Enums** : écrits par nom de constante ; ajouter ou réordonner des constantes est sans risque,
  renommer ou retirer une constante encore stockée donne une erreur à la lecture.
- **Accès** : dans une application modulaire, un record non public doit être dans un paquet ouvert
  au module `io.fginc.legio` (`opens ... to io.fginc.legio`).
- **Profondeur** : 256 niveaux d'imbrication au plus (collections, `Optional`, records, types
  enregistrés). Au-delà, l'écriture échoue, et des octets plus profonds sont refusés à la lecture.
- **Clés** : deux clés sont égales si leurs octets le sont. Évitez `HashSet` et `HashMap` comme clés
  (l'ordre d'itération, donc les octets, peut différer pour deux valeurs égales).
- **Sérialisation Java** : en dernier recours pour les objets `Serializable` sans autre format.
  `javaSerialization(false)` (ou `LEGIO_JAVA_SERIALIZATION=false`) la refuse : l'écriture échoue avec
  le nom de la classe, la lecture d'une valeur écrite ainsi aussi. Cela tient aussi la
  désérialisation Java, et le code qu'elle peut exécuter, hors de la JVM. Activée, la lecture
  n'accepte que les classes de sa liste d'autorisation : le JDK (`java.base`), Legio, les types
  enregistrés et `LEGIO_JAVA_SERIALIZATION_ALLOW` (voir [Sécurité](security.fr.md#sécurité)).
- **Rendu texte** (`Serializer.describe`, utilisé par la console web et `LegioMap.describeEntries()`) :
  avec [legio-reports](../../legio-reports/README.md), le sérialiseur par défaut lit la structure stockée sans charger de classe ni exécuter de code
  d'application (records et enums nommés par leur nom simple, valeurs Java sérialisées par leur seul
  nom de classe) ; un type à `TypeSerializer` enregistré sur la JVM est lu par lui et montré par son
  `toString()`. Un sérialiseur personnalisé rend par défaut `fromBytes(...).toString()`.

Pour une commande typique (record de 6 composants, 3 lignes, `BigDecimal`, `UUID`, enum) : 215 octets
enregistrée, 304 sans enregistrement, 1 030 en sérialisation Java ; écriture puis lecture en
1,2 µs, 2,3 µs et 15 µs.
