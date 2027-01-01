<!-- Keep in sync with README.fr.md. -->

# legio-otlp

[Français](README.fr.md)

Sends the logs, the metrics and the traces of [`legio-server`](../legio-server/README.md) over OTLP, the
OpenTelemetry protocol: to Loki, Prometheus and Tempo (to read them in Grafana), an OpenTelemetry collector or Grafana Alloy.

- **Depends on**: [`legio-core`](../legio-core/README.md), [`legio-metrics`](../legio-metrics/README.md),
  [`legio-otel`](../legio-otel/README.md), [`legio-reports`](../legio-reports/README.md),
  Logback and the OpenTelemetry SDK (1.69.1), with the HTTP client of the JDK. About 1.5 MB. Module `io.fginc.legio.otlp`.
- **Idle by default**: nothing is sent until a destination is given.
- **Already in the Docker image** of `legio-server`, not in its archive.

## Usage

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=http://loki:3100/otlp                                      # logs
export OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://prometheus:9090/api/v1/otlp/v1/metrics      # metrics
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://tempo:4318/v1/traces                         # traces
```

Outside Docker, first copy the jars into the `drivers` folder of the server, next to `lib`:

```bash
./gradlew :legio-otlp:driversArchive     # legio-otlp/build/distributions/legio-otlp-<version>-drivers.zip
```

In Grafana: [the logs](../docs/guides/logs-grafana.md), [the metrics](../docs/guides/metrics-grafana.md) and
[the traces](../docs/guides/traces-grafana.md), with a complete example and a dashboard.

## The logs

The lines written to standard error, at the same level (`INFO` by default). Standard error does not change.

| Attribute | Value |
|---|---|
| `service.name` | `legio-server`, unless `OTEL_SERVICE_NAME` is set |
| `service.namespace`, `legio.cluster` | name of the cluster |
| `service.instance.id` | identifier of the member |
| `service.version` | version of Legio |
| `legio.domain` | the part of Legio that speaks: `partition`, `cluster`, `stream`, `server`… |
| `thread.name` | thread |
| `exception.type`, `exception.message`, `exception.stacktrace` | attached error |

A line written during a map operation, or during an HTTP request that has a trace, carries the identifier of that trace.

The lines written before the member is ready are kept, then sent with its identity. A failed
startup is sent too.

## The metrics

The measurements of `GET /metrics`, read from the same place ([`NodeMetrics`](../legio-metrics/README.md)), once per minute.
`/metrics` and JMX do not change. No key, value or map name is sent.

| `/metrics` and Prometheus | OTLP |
|---|---|
| `legio_primary_entries` | `legio.primary_entries` |
| `legio_primary_bytes` | `legio.primary_bytes`, unit `By` |
| `legio_tcp_request_seconds_total` | `legio.tcp_request_seconds`, unit `s`, increasing sum |

Prometheus restores the names of the first column by itself. The counters are always cumulative since startup:
`OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` has no effect. Those of the JVM (`legio.jvm_…`) start with the
Java process, the others with the member. The cluster, the member and the version are described by the same
`service.*` and `legio.cluster` attributes as for the logs.

**You must ask for the metrics explicitly**, contrary to OpenTelemetry usage: `OTEL_EXPORTER_OTLP_ENDPOINT`
alone does not send them, because it often points to Loki, which would refuse them.

## The traces

One span `legio.map.<Operation>` per operation on a key started by this member, retries included
([`legio-otel`](../legio-otel/README.md)). It carries the same `service.*` and `legio.cluster` attributes as the logs. A
failure marks it `ERROR`. No key, value or map name is sent.

**You must ask for the traces explicitly**, like the metrics. By default, one operation in a hundred is sent.

An HTTP request received with a `traceparent` header attaches its operations to the trace of the caller and follows
the caller's decision: all are sent if it is sampled, none otherwise. When the API requires a token, the header is read
only once the caller is authorized.

### Cost of the traces

Time added to the caller, on the shortest operation there is: a value of 100 bytes in the memory of the same
member, a single thread, on a Mac.

| Traces | `get` | `set` |
|---|---|---|
| disabled | 249 ns | 349 ns |
| 1% (default) | 317 ns | 396 ns |
| all | 404 ns | 522 ns |

An operation that crosses the network takes much longer, for the same added time. With all the traces, this rate
exceeds what the queue accepts: some of them are lost, and the sending time, on another thread, is not counted.
To run the measurement again: `./gradlew :legio-bench:jmh --args="Tracing"`.

## Configuration

The [standard OpenTelemetry](https://opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/) variables, for example:

| Variable | Role |
|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | destination; `/v1/logs`, `/v1/metrics` or `/v1/traces` is appended to it |
| `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` | destination of the logs only, full address |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | destination of the metrics only, full address; enables sending them |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | destination of the traces only, full address; enables sending them |
| `OTEL_EXPORTER_OTLP_HEADERS` | headers, for example `Authorization=Bearer%20<token>` |
| `OTEL_EXPORTER_OTLP_CERTIFICATE` | trusted PEM certificate for HTTPS |
| `OTEL_LOGS_EXPORTER` | `none` disables sending the logs; `otlp` alone targets `http://localhost:4318` |
| `OTEL_METRICS_EXPORTER` | `otlp` enables sending the metrics, `none` disables it |
| `OTEL_TRACES_EXPORTER` | `otlp` enables sending the traces, `none` disables it |
| `OTEL_TRACES_SAMPLER` | choice of the operations sent, `parentbased_traceidratio` by default; `always_on` sends them all |
| `OTEL_TRACES_SAMPLER_ARG` | share sent, from 0 to 1; 0.01 by default if `OTEL_TRACES_SAMPLER` is not set, 1 otherwise |
| `OTEL_METRIC_EXPORT_INTERVAL` | milliseconds between two exports of the metrics, 60,000 by default |
| `OTEL_RESOURCE_ATTRIBUTES` | attributes to add or replace, `name=value,…` |
| `OTEL_BLRP_MAX_QUEUE_SIZE` | maximum number of lines waiting, 2,048 by default |
| `OTEL_BSP_MAX_QUEUE_SIZE` | maximum number of spans waiting, 2,048 by default |

Only the `http/protobuf` protocol is supported, not gRPC (port 4317).

## Limits

- **Sending does not slow the member down.** When the queue is full or the destination is down, the lines are lost.
  A warning reports it once, then a line gives the number of losses when sending resumes. Standard error keeps everything.
- A measurement that could not be sent is missing from the curve; the counters lose nothing.
- The spans lost because their queue is full are not counted. A destination that is down is reported once.
- The operations of the member's startup are not traced. A span stops at the calling member: the trace does not continue
  on the others. The dataset and streaming jobs have no trace.
- A hard stop (`kill -9`) loses the lines of the last second. A normal stop waits at most 5 seconds for the sending.
- A wrong setting does not prevent the member from starting: `Telemetry not started` gives the reason.
- Do not use the OpenTelemetry Java agent at the same time: the logs would arrive twice.
- The logs can quote map names or addresses. Use HTTPS outside a trusted network.


### Trial with the Java agent alone

In a trial before the public beta, with `legio-server` on JDK 25 and without the
`legio-otlp` module, the OpenTelemetry Java agent
2.34.0 passed the Logback startup line to a local HTTP receiver.
To reproduce this trial with a collector listening on port 4318, start the server
with `JAVA_TOOL_OPTIONS=-javaagent:/path/opentelemetry-javaagent.jar`,
`OTEL_LOGS_EXPORTER=otlp`, `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf`,
`OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318` and `OTEL_SERVICE_NAME=legio-server`.
The three exports received on `/v1/logs` contained the service attributes, including
`service.instance.id`, without `legio.cluster` or `legio.domain`. The native integration knows
the member after it joins the cluster and keeps the trace context of each event,
including for the lines waiting at startup. The `external` domain denotes the other libraries.
