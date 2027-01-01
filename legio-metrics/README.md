<!-- Keep in sync with README.fr.md. -->

# legio-metrics

[Français](README.fr.md)

The local measurements of a node are available through JMX and in the Prometheus text format, with the JDK
alone. Each read stays local and exposes neither map names nor keys. The additional TCP measurements
are available in Java and in Prometheus.

- **Depends on**: [`legio-core`](../legio-core/README.md) (exposed as `api`) and `java.management`.
  No external library. Module `io.fginc.legio.metrics`.
- **Already plugged into [`legio-server`](../legio-server/README.md)**: `GET /metrics` (operator token
  or [`metrics` right](../docs/guides/metrics-grafana.md#allow-prometheus-to-read-the-metrics) if authentication is active) and, with `LEGIO_JMX=true`, the MXBean.

## JVM probe

To answer [`LegioNode.jvmInfo`](../docs/guides/observatory-jvm.md), add
`runtimeOnly("io.fginc.legio:legio-metrics:$legioVersion")` to the queried member.
The probe works without an HTTP server and without registering the MXBean.
The first call creates the probe. The following calls on the same member and the same
generation reuse its sample for one second.

## JVM resources

`measures()` and `prometheus()` also give the `jvm_…` series: heap, direct buffers, platform threads,
uptime, garbage collector, available processors and cumulative CPU time. The
[catalog](../docs/reference/observability.md#jvm-resources) gives their types, their units and how to compute the CPU rate.

- They cover the whole Java process. Two members in the same JVM publish the same resources: do not add
  them up.
- A measurement that the JVM does not provide is absent, never negative. A zero was measured.
- Each call reads the process again, without a thread or a cache. It touches neither the one-second sample of the probe above
  nor its CPU percentage.
- The MXBean and `NodeMetrics.Snapshot` do not contain them: the JVM already publishes its own through JMX.

## Usage

Use the [version of the cluster](../docs/REFERENCE.md#gradle-dependency-and-publishing).

```kotlin
dependencies { implementation("io.fginc.legio:legio-metrics:$legioVersion") }
```

```java
LegioNode legio = LegioNode.start();
var metrics = new NodeMetrics(legio);
String text = metrics.prometheus();                 // to serve on your own /metrics route
List<NodeMetrics.Measure> measures = metrics.measures(); // the same series, to send them another way
NodeMetrics.Snapshot s = metrics.snapshot();        // record: ready, aliveMembers, entries, bytes…

try (NodeMetrics.Registration jmx = metrics.register()) {   // MXBean io.fginc.legio:type=Node,id="<uuid>"
    // …
}                                                    // close it before you stop the node
```

`register()` registers the MXBean on the MBean server of the JVM (composite attribute `Snapshot`, readable
in JConsole) and opens no remote JMX port. `Registration.close()` is idempotent and throws
`JMException`.

The [catalog of the series](../docs/reference/observability.md#metrics-and-traces) describes each gauge of
`GET /metrics`. The sections below detail the series of the TCP exchanges and of the certificates.

An optional module adds its own measurements by providing a `MeasureSource`, found through `ServiceLoader`.

## Diagnose the TCP exchanges

`Legio.tcpStats()` gives an `Optional<TcpStats>` for the built-in TCP transport, with or without TLS.
The five series of `GET /metrics` aggregate all the connections of the member, with no peer label,
address or request content. With another transport, the Java result is empty and these series
are absent. The MXBean and `NodeMetrics.Snapshot` keep their existing attributes.

| Series | Local measurement |
| --- | --- |
| `legio_tcp_queued_bytes` | Gauge of the frame bytes waiting to be sent, requests and responses with their headers. Excludes the batch being written, the network buffers and the producers waiting for room. |
| `legio_tcp_stalled_write_closures_total` | Connections closed by the member after a write without progress for the configured delay. A closure counts once, whatever the number of failed requests. |
| `legio_tcp_reconnects_total` | Successful outgoing connections to an address among the last 1,024 distinct addresses already reached. A first connection, a failure or an address that left this history does not count. |
| `legio_tcp_responses_total` | Outgoing TCP requests that received a complete response, including the responses that contain an application error. Transport failures and late responses after expiry are excluded. |
| `legio_tcp_request_seconds_total` | Cumulative duration of these round trips in seconds (`requestNanos()` in nanoseconds in Java). Includes the wait for room, the queue, the network and the remote processing. Excludes the opening of the connection and the local processing after receipt. |

The counters start again from zero when the member restarts. To compute the average latency in
seconds over five minutes for each Prometheus target that received responses, use

```promql
rate(legio_tcp_request_seconds_total[5m]) / rate(legio_tcp_responses_total[5m])
```

A queue that grows at the same time as the latency means that the sends are falling behind.
Watch the closures and the reconnections too. An empty queue at collection time can hide
a write already blocked in the current batch. If the latency rises alone, check in particular
the processing times of the remote member. Without a response over the period, the ratio is undefined.

## Monitor the certificates

Present only if the member uses TLS, for its links or for the HTTPS API of `legio-server`. In Java,
`tlsStatus()` gives the same values and the reason for a refusal.

| Series | Local measurement |
| --- | --- |
| `legio_tls_certificate_expiry_timestamp_seconds` | Expiry date of the certificate in service, in seconds since 1970. With two stores, the nearest one |
| `legio_tls_reloads_total` | Replacements put into service since startup |
| `legio_tls_reload_failures_total` | Replacements refused. The same cause counts once for as long as it lasts |
| `legio_tls_reload_failing` | 1 as long as the files in place are refused and the old certificate is still in use |

Two useful alerts: `legio_tls_reload_failing == 1`, and
`legio_tls_certificate_expiry_timestamp_seconds - time() < 14 * 86400`.
[Renew the certificates](../docs/reference/security.md#renew-the-certificates) describes the procedure.

## Configuration

None: the module has neither variables nor properties. Only `legio-server` reads `LEGIO_JMX` (see its README).

## See also

[Reference](../docs/reference/observability.md#metrics-and-traces) · [ARCHITECTURE.md](../docs/ARCHITECTURE.md) (Modules) ·
`metrics` demo of [`legio-examples`](../legio-examples/README.md): `./gradlew demo -Pdemo=metrics`.
Traces of the operations: [`legio-otel`](../legio-otel/README.md).
