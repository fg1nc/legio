[Legio guides](../README.md) · [Français](metrics-grafana.fr.md)

<!-- Keep in sync with metrics-grafana.fr.md. -->

# Follow the metrics in Grafana

Two paths take the measurements of a `legio-server` to Prometheus, then to Grafana. **Choose only one**, otherwise
each value counts twice in the sums.

| Path | Choose it when |
|---|---|
| Prometheus reads `GET /metrics` on each node ([instructions](../reference/observability.md#metrics-and-traces)) | Prometheus can reach the nodes |
| Each node sends its measurements over OTLP, described here | the nodes are behind a firewall, or an OpenTelemetry collector already exists |

The names and the values are the same on both sides.
A collector that reads `GET /metrics` itself can also
[recognize the member and its restarts](../reference/observability.md#identify-the-process-that-answered) from the headers of the answer.

To try it with a ready-made dashboard, see [the full example](traces-grafana.md#try-it-with-docker).

## Allow Prometheus to read the metrics

Without a token, `GET /metrics` is open to the machine of the server only, unless
[`LEGIO_HTTP_BIND_ADDRESS`](../reference/configuration.md#configuration) opens the API.
Prometheus on another machine needs a token. With tokens, declare a client that
has the `metrics` right alone: it reads the metrics of each server and nothing else.

Put this line, with a token from `openssl rand -hex 32`, in a file read by every server:

```text
prometheus:<METRICS_TOKEN>:metrics
```

```bash
export LEGIO_HTTP_CLIENTS_FILE=/etc/legio/secrets/http-clients
```

Then write the same token, alone, in a file readable only by Prometheus. Configure one target per member, never a load balancer:

```yaml
scrape_configs:
  - job_name: legio
    scheme: https
    authorization:
      type: Bearer
      credentials_file: /etc/prometheus/secrets/legio-metrics-token
    tls_config:
      ca_file: /etc/prometheus/secrets/legio-ca.pem
    static_configs:
      - targets: ["node-1:8080", "node-2:8080", "node-3:8080"]
        labels:
          cluster: roma
```

Remove `scheme` and `tls_config` if the API is in HTTP, on a trusted network only: the token then travels in clear.

| Answer to `GET /metrics` | Meaning |
|---|---|
| 200 | The right is in place |
| 401 | Token missing, unknown, or added since the last start of this server |
| 403 | Known token, without the `metrics` right |

If this client is the only credential of the servers, the whole API now requires a token and nobody has the operator rights.
[The reference](../reference/security.md#security) describes this case, the rotation and the withdrawal of the token.

## Send over OTLP

Start Prometheus 3 with `--web.enable-otlp-receiver`, then give its address to each node:

```bash
export OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://prometheus:9090/api/v1/otlp/v1/metrics
```

This receiver accepts everything without a password: keep it on a trusted network.

The Docker image already contains the module. For an installation without Docker, add the jars of
[`legio-otlp`](../../legio-otlp/README.md#utilisation) to the `drivers` folder.

With a collector that receives both the logs and the metrics:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=http://collecteur:4318
export OTEL_METRICS_EXPORTER=otlp
```

`OTEL_EXPORTER_OTLP_ENDPOINT` alone sends only the [logs](logs-grafana.md): this address often points to Loki, which
does not receive metrics.

## Search

Prometheus puts the cluster in `job` and the member in `instance`.

```promql
legio_ready{job="roma/legio-server"}                                   # ready members of the roma cluster
sum by (job) (legio_primary_entries)                                   # entries of each cluster
rate(legio_tcp_request_seconds_total[5m]) / rate(legio_tcp_responses_total[5m])
rate(legio_jvm_cpu_seconds_total[5m])                                  # processors used by each member
```

The `legio_jvm_…` series cover a whole process: [do not add them up](../reference/observability.md#jvm-resources) when
several members share a JVM.

A stopped member sends nothing more and its series disappear after five minutes. With OTLP, there is no
`up` series: watch `legio_members_alive` on the other members instead.

## Monitor durable batches

Two situations deserve an alert: the [durable batches](../../legio-batch/README.md#suivre-un-lot-et-mesurer-le-risque)
have no margin left, or a batch no longer records anything. Copy these rules into a file listed in `rule_files` of Prometheus:

```yaml
groups:
  - name: legio-lots
    rules:
      - alert: LegioLotsSansMarge
        expr: min by (job) (legio_batch_spare_machines) <= 0
        for: 2m
        annotations:
          summary: "{{ $labels.job }} : une panne de plus mettrait les lots durables en attente"
      - alert: LegioLotBloque
        expr: max by (job) (legio_batch_idle_seconds) > 300
        annotations:
          summary: "{{ $labels.job }} : un lot n'a rien enregistré depuis cinq minutes"
```

| Alert | What to do |
|---|---|
| `LegioLotsSansMarge` | Open **Calculs → Lots** (Compute → Batches): the page names the missing machine. Restart it. A negative value means that the batches are already waiting |
| `LegioLotBloque` | Look at the protection first. If it is good, the computation function is slow or blocked: the **Tâches** (Tasks) tab shows on which member |

Recording takes place every 256 indexes at most. If your indexes take long to compute, replace 300 with a duration
longer than that of 256 indexes. Add the first rule only on a cluster that runs durable batches: it assumes
that the cluster meets their conditions, including one declared machine per member. With only two data machines, there is never
any margin and the alert stays on.

The batch name is not in the metrics, so as not to create one series per batch. You can read it in the console.

## Nothing arrives

- `Telemetry not started` in the error output: the rest of the line gives the setting at fault.
- `Cannot send metrics by OTLP`: `HTTP 404` means a wrong address or a Prometheus without an OTLP receiver,
  `ConnectException` an unreachable destination.
- Neither of the two: the first measurement leaves after one minute (`OTEL_METRIC_EXPORT_INTERVAL`).
