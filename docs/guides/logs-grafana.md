[Legio guides](../README.md) · [Français](logs-grafana.fr.md)

<!-- Keep in sync with logs-grafana.fr.md. -->

# Read the logs in Grafana

`legio-server` sends its logs over OTLP. Grafana displays them but does not store them: you need Loki 3 or
later, which receives OTLP directly. For the metrics, see [Follow the metrics](metrics-grafana.md).
The [full example](traces-grafana.md#try-it-with-docker) brings logs, metrics and traces together.

## Try it with Docker

Build the image with `./gradlew :legio-server:jibDockerBuild`, then save this file as `compose.yaml`:

```yaml
services:
  loki:
    image: grafana/loki:3.7.11
  grafana:
    image: grafana/grafana
    ports: ["127.0.0.1:3000:3000"]
  legio:
    image: legio-server
    environment:
      LEGIO_CLUSTER_NAME: roma
      OTEL_EXPORTER_OTLP_ENDPOINT: http://loki:3100/otlp
```

After `docker compose up`, open Grafana at `http://localhost:3000`, add a Loki data source at
the address `http://loki:3100`, then open **Explore**.

## With an existing Grafana

Give each `legio-server` the address of your Loki:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=https://loki.exemple.org/otlp
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer%20<jeton>"
```

The Docker image already contains the module. For an installation without Docker, add the jars of
[`legio-otlp`](../../legio-otlp/README.md#utilisation) to the `drivers` folder. With the
[Helm chart](../../charts/legio/README.md), pass these variables through `extraEnv`, and the token from a `Secret`.

## Search

Loki replaces the dots in attribute names with `_`.

```logql
{service_name="legio-server"}                                              # everything
{service_namespace="roma"} | severity_text=~"WARN|ERROR"                   # problems of one cluster
{service_name="legio-server"} | legio_domain="partition"                   # one domain
{service_name="legio-server"} | exception_type != ""                       # lines with an error
sum by (service_instance_id) (count_over_time({service_name="legio-server"} | severity_text="ERROR" [5m]))
```

## Nothing arrives

- `Telemetry not started` in the error output: the rest of the line gives the setting at fault.
- `Cannot send logs by OTLP`: `HTTP 401` means a refused token, `HTTP 404` an address without `/otlp`,
  `ConnectException` an unreachable destination.
- Neither of the two: `OTEL_EXPORTER_OTLP_ENDPOINT` is not read, or the jars are not in `drivers`.
