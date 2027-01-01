<!-- Keep in sync with README.fr.md. -->

# legio-otel

[Français](README.fr.md)

An OpenTelemetry adapter for the `MapTracer` of the core: one span per map operation, on the caller side,
attached to the current context. The application stays in control of the SDK, the sampling, the exporter
and the shutdown.

- **Depends on**: [`legio-core`](../legio-core/README.md) and `io.opentelemetry:opentelemetry-api`
  (1.69.1), both exposed as `api`. No SDK: the application must provide one. Module
  `io.fginc.legio.otel`.
- The core does not know OpenTelemetry: it calls the interface `io.fginc.legio.spi.MapTracer`, which this
  module implements.

## Usage

Use the [version of the cluster](../docs/REFERENCE.md#gradle-dependency-and-publishing).

```kotlin
dependencies { implementation("io.fginc.legio:legio-otel:$legioVersion") }
```

```java
OpenTelemetry telemetry = …;   // the SDK configured by the application
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .mapTracer(new OpenTelemetryMapTracer(telemetry))
        .build());
```

Each operation on a key produces a span `legio.map.<Operation>` (for example `legio.map.Put`) of the
tracer `io.fginc.legio.otel`, attached to the current context, which covers the routing and its retries. It is the current span until the end of
the operation: the logs written during this time can carry its trace. A failure marks it
`ERROR`. No key, value, map name or exception is exported.

An asynchronous operation (`getAsync`, `putAllAsync`…) produces a single span, batch included, attached to the context of
the caller. It is the current span of no thread: the callbacks do not carry its trace.

`legio-server` does not need this code: [`legio-otlp`](../legio-otlp/README.md) plugs in this adapter for it.

## Configuration

None: everything goes through the `OpenTelemetry` given to the constructor.

## See also

[Reference](../docs/reference/observability.md#metrics-and-traces) · [ARCHITECTURE.md](../docs/ARCHITECTURE.md) (Modules) ·
`metrics` demo of [`legio-examples`](../legio-examples/README.md) (in-memory exporter, without a
collector): `./gradlew demo -Pdemo=metrics`. Local measurements: [`legio-metrics`](../legio-metrics/README.md).
