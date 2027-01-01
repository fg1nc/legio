<!-- À garder synchronisé avec README.md. -->

# legio-otel

[English](README.md)

Un adaptateur OpenTelemetry pour le `MapTracer` du cœur : un span par opération de map, côté appelant,
rattaché au contexte courant. L'application garde la main sur le SDK, l'échantillonnage, l'exporteur
et l'arrêt.

- **Dépend de** : [`legio-core`](../legio-core/README.fr.md) et `io.opentelemetry:opentelemetry-api`
  (1.69.1), tous deux exposés en `api`. Pas de SDK : c'est à l'application d'en fournir un. Module
  `io.fginc.legio.otel`.
- Le cœur ne connaît pas OpenTelemetry : il appelle l'interface `io.fginc.legio.spi.MapTracer`, que ce
  module implémente.

## Utilisation

Utilisez la [version du cluster](../docs/REFERENCE.fr.md#dépendance-gradle-et-publication).

```kotlin
dependencies { implementation("io.fginc.legio:legio-otel:$legioVersion") }
```

```java
OpenTelemetry telemetry = …;   // le SDK configuré par l'application
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .mapTracer(new OpenTelemetryMapTracer(telemetry))
        .build());
```

Chaque opération sur une clé produit un span `legio.map.<Opération>` (par exemple `legio.map.Put`) du
traceur `io.fginc.legio.otel`, rattaché au contexte courant, qui englobe le routage et ses nouvelles tentatives. Il est le span courant jusqu'à la fin de
l'opération : les logs écrits pendant ce temps peuvent porter sa trace. Un échec le marque
`ERROR`. Aucune clé, valeur, nom de map ni exception n'est exportée.

Une opération asynchrone (`getAsync`, `putAllAsync`…) produit un seul span, lot compris, rattaché au contexte de
l'appelant. Il n'est le span courant d'aucun thread : les fonctions de rappel ne portent pas sa trace.

`legio-server` n'a pas besoin de ce code : [`legio-otlp`](../legio-otlp/README.fr.md) branche cet adaptateur pour lui.

## Configuration

Aucune : tout passe par le `OpenTelemetry` fourni au constructeur.

## Voir aussi

[Référence](../docs/reference/observability.fr.md#métriques-et-traces) · [ARCHITECTURE.md](../docs/ARCHITECTURE.fr.md) (Modules) ·
démo `metrics` de [`legio-examples`](../legio-examples/README.fr.md) (exporteur en mémoire, sans
collecteur) : `./gradlew demo -Pdemo=metrics`. Mesures locales : [`legio-metrics`](../legio-metrics/README.fr.md).
