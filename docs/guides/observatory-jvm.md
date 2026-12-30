[Legio guides](../README.md) / Operations · [Français](observatory-jvm.fr.md)

<!-- Keep in sync with observatory-jvm.fr.md. -->

# Read the resources of a remote JVM

In **Membres** (Members), select a row. The **Ressources** (Resources) tab of the panel
shows the address of the member, the time of the sample according to its clock
and the time elapsed since the browser received it. The information
appears at the next refresh, normally within two seconds.
The chart of the home page still represents the node that serves the page.

| Measurement | How to read it |
| --- | --- |
| CPU | CPU time of the process between two samples, relative to the number of processors available to the JVM. The first sample and the first one after more than ten seconds without a measurement show a dash. |
| Tas JVM (JVM heap) | Bytes used and maximum size of the heap. |
| Tampons directs (Direct buffers) | Bytes of native memory of the NIO direct buffers. This value does not cover all the native memory of the process. |
| Maps hors tas (Off-heap maps) | Memory used and reserved by Legio for the off-heap maps. This row comes from the storage report, only when it reports some. |
| Threads plateforme (Platform threads) | Current number of platform threads. Virtual threads are excluded. |
| Cycles et temps GC (GC cycles and time) | Cumulative counters of all the collectors since startup, in cycles and in milliseconds. The cumulative time does not directly measure the pauses of the application. |
| Durée de marche et Java (Uptime and Java) | Time since the start of the process and version of the Java runtime. |

Two members embedded in the same process share the JVM. The process
counters also reflect the work of the other applications of this JVM.
A dash marks an unavailable value. Zero means that it was measured.
After a lost link, a generation change or a failed measurement,
wait for a new sample from the member before you conclude.

To follow these resources over time, use the [`legio_jvm_…` series](../reference/observability.md#jvm-resources)
of `GET /metrics`. They include the cumulative CPU time and do not change the measurements of this page.

## Collection and rights

The browser contacts only the service that gave it the page. The route
`GET /api/observatory/jvm?member=<uuid>&generation=<génération>` requires the operator
rights of the server or the session of the local console. It disappears from the
server with `LEGIO_UI=false`. The console asks the live member for the measurements
over the cluster transport, as for the storage statistics. It
uses no HTTP address announced by the peers. No HTTP token
travels between members for this diagnostic.

The Java API `LegioNode.jvmInfo(uuid, generation)` is available to the members
of the cluster, including the embedded applications without an HTTP server. The members
of the cluster must therefore be trusted. On the queried member, install
[`legio-metrics`](../../legio-metrics/README.md) and keep `java.management` in custom
Java images. The server and the console already include this provider.
A peer without a provider, or of an earlier version that ignores this request, appears
without a measurement. A Java request without a provider fails without affecting the map operations.

The core starts no periodic collection. Each open page
queries only the JVM of the selected member. Each member
reuses its sample for one second and a remote request expires after
one second. A server or a console handles at most eight requests per second
and eight at the same time on this route. An HTTP 429 code asks you to reduce the
number of tabs. A 503 code signals an unavailable JVM or a stale
generation. No map name, launch argument or data content
appears in the response.
