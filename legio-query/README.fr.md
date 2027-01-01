<!-- À garder synchronisé avec README.md. -->

# legio-query

[English](README.md)

Installez ce module sur **chaque membre de données** et sur les membres qui
lancent des requêtes Java, dès le premier démarrage du cluster. Ce choix couvre
aussi les futurs primaires après une migration. Les distributions serveur et
console le chargent déjà via `legio-compute`.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    implementation("io.fginc.legio:legio-query:$legioVersion")
}
```

Utilisez la même version sur tous les membres. Dans une application modulaire,
déclarez `requires io.fginc.legio.query;`. Si vos attributs sont lus par réflexion
dans un paquet privé, ouvrez ce paquet à `io.fginc.legio.query` en plus des accès
requis par le sérialiseur. Le fournisseur est découvert par `ServiceLoader`,
sans activation d’un service de calcul.

## Première requête

```java
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.query.Aggregators;
import io.fginc.legio.query.Predicates;

var cities = MapConfig.builder().index("this", MapConfig.IndexType.HASH).build();
var config = LegioConfig.builder().map("cities", cities).build();
try (var member = LegioNode.start(config)) {
    var map = member.<String, String>memberMap("cities");
    map.put("fr", "Paris");
    long paris = map.aggregate(Aggregators.count(), Predicates.equal("this", "Paris"));
    System.out.println(paris);  // 1
}
```

Sans index, les primaires parcourent les entrées. Le prédicat s’applique aux
candidats dans les deux cas. Chaque primaire doit connaître les classes des
données et du code envoyé. Les règles de désérialisation du membre restent
applicables. Les maps chiffrées refusent les requêtes distribuées et les index.

## Choisir les modules

- Avec le seul cœur, les lectures et écritures simples, les opérations atomiques
  sur clé, `entrySet()` et la lecture par pages restent disponibles. Un index
  déclaré sans fournisseur empêche le démarrage.
- Les surcharges de `values`, `keySet` et `entrySet` avec prédicat ainsi que
  `project` et `aggregate` exigent le fournisseur. Si un primaire en est
  dépourvu, la requête échoue avec un diagnostic nommant `legio-query`.
- Les requêtes portables de [legio-compute](../legio-compute/README.fr.md)
  filtrent et projettent les pages sur l’appelant. Elles peuvent ainsi lire
  un primaire de stockage seul. Leurs agrégations s’exécutent sur les primaires
  et exigent aussi ce module sur les membres de données.

## Migration des sources

Remplacez les imports `io.fginc.legio.Predicates` et `io.fginc.legio.Aggregators` par
ceux de l’exemple, y compris les imports statiques. Conservez `io.fginc.legio.Projection`,
`io.fginc.legio.EntryPredicate`, `io.fginc.legio.Aggregator` et les appels sur `LegioMap`.
Recompilez les consommateurs et démarrez ensemble les membres à la même version.
Les classes des requêtes sérialisées ont changé de paquet.

[Prédicats, projections et index](../docs/reference/maps.fr.md#requêtes)
