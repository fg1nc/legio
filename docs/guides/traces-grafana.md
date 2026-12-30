[Legio guides](../README.md) · [Français](traces-grafana.fr.md)

<!-- Keep in sync with traces-grafana.fr.md. -->

# Follow the traces in Grafana

`legio-server` sends one span per map operation it starts, over OTLP. Grafana displays them from Tempo, next to the
[logs](logs-grafana.md) and the [metrics](metrics-grafana.md).

## Try it with Docker

Three members, Grafana, Loki, Prometheus and Tempo, with a ready-made dashboard:

```bash
./gradlew :legio-server:jibDockerBuild
export LEGIO_CLUSTER_SECRET="$(openssl rand -base64 32)"
docker compose -f docker/compose.yaml -f docker/observability.yaml up -d
```

Open the **Legio** dashboard at `http://localhost:3000` (`GRAFANA_PORT` changes this port). There is neither a
password nor a volume: this file is for a trial, not for production use. For an existing Grafana, import
[`legio.json`](../../docker/observability/grafana/dashboards/legio.json) and reuse the
[data sources](../../docker/observability/grafana/datasources/legio.yaml), whose identifiers it uses.

Run an operation in a trace of your choice:

```bash
NODE="localhost:$(docker compose -f docker/compose.yaml -f docker/observability.yaml port --index 1 node 8080 | cut -d: -f2)"
curl -X PUT --data world -H "traceparent: 00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" "$NODE/maps/demo/hello"
```

In **Explore**, Tempo source, search for `0af7651916cd43dd8448eb211c80319c`. A search by criteria shows a
trace only after about one minute.

## With an existing Tempo

```bash
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://tempo:4318/v1/traces
```

The Docker image already contains the module. For an installation without Docker, add the jars of
[`legio-otlp`](../../legio-otlp/README.md#utilisation) to the `drivers` folder.

## Choose how many operations to send

By default, one operation in a hundred. An HTTP request that carries a `traceparent` header follows the decision of its
caller: all its operations are sent if the caller is sampled, none otherwise.

```bash
export OTEL_TRACES_SAMPLER_ARG=0.001        # one in a thousand, the caller still decides for its requests
export OTEL_TRACES_SAMPLER=always_on        # all of them, for a trial
export OTEL_TRACES_SAMPLER=traceidratio OTEL_TRACES_SAMPLER_ARG=0.01     # without listening to the caller
```

The [measured cost](../../legio-otlp/README.md#coût-des-traces) stays under a tenth of a microsecond per operation with
the default setting.

## Search

```traceql
{resource.service.namespace="roma"}                           # operations of one cluster
{resource.service.namespace="roma" && status=error}           # failed operations
{name="legio.map.Get" && duration>50ms}                       # slow reads
```

From a trace, Grafana opens the logs of the same member at the same moment. A log line written during an
operation carries `trace_id` and leads to its trace.

## Nothing arrives

- `Telemetry not started` in the error output: the rest of the line gives the setting at fault.
- `Cannot send traces by OTLP`: `HTTP 404` means a wrong address, `ConnectException` an unreachable
  destination.
- Neither of the two: `OTEL_EXPORTER_OTLP_ENDPOINT` alone sends only the logs, add `OTEL_TRACES_EXPORTER=otlp`.
  With one operation in a hundred, you also need enough traffic.
