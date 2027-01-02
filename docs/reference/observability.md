[Legio guides](../README.md) / [Reference](../REFERENCE.md) · [Français](observability.fr.md)

<!-- Keep in sync with observability.fr.md. -->

# Metrics, traces and web console

What a member exposes to be observed.

## Metrics and traces

Each `legio-server` exposes `GET /metrics` on its HTTP port, in the Prometheus 0.0.4 text format.
For a local server without authentication, try `curl http://localhost:8080/metrics`.
From another machine, set a token or [`LEGIO_HTTP_BIND_ADDRESS`](configuration.md#configuration).
If tokens are enabled, give Prometheus a client [with the `metrics` right alone](../guides/metrics-grafana.md#allow-prometheus-to-read-the-metrics),
in the `Authorization: Bearer …` header over HTTPS. The operator token works too, tokens limited to maps do not. A node can also
[send these metrics over OTLP](../guides/metrics-grafana.md).

Configure one target per node. These metrics carry no map or batch name and no key.
To get the total number of primary entries, use `sum(legio_primary_entries)` over the
nodes of the same cluster. Backup copies are counted separately.

| Gauges | Scope |
|---|---|
| `legio_ready` | Node ready (1) or not (0) |
| `legio_members_alive`, `legio_members_suspect` | Members seen by this node |
| `legio_partitions_at_risk`, `legio_migrations` | Partitions at risk and migrations seen by this node |
| `legio_file_blocks_at_risk` | File blocks without all their copies, in the primary partitions of this node: to be summed over the nodes ([details](files.md#copies-of-a-file)) |
| `legio_primary_partitions`, `legio_backup_partitions` | Partitions held locally |
| `legio_primary_entries`, `legio_backup_entries` | Local entries |
| `legio_primary_bytes`, `legio_backup_bytes` | Bytes of the local serialized keys and values |
| `legio_expiry_lag_seconds` | Longest time an [expired entry](maps.md#expiration-maximum-size-and-statistics) may now keep its memory on this node before the purge frees it: a second per 10,000 entries on a small node, 30 to 60 seconds on a large one. Beyond, the purge lags behind: too many entries for one node, or a slow disk |
| `legio_anti_entropy_round_seconds` | Duration of the last [comparison of the copies](cluster.md#background-repair) with the backups, or of the current one once it has taken longer; 0 before the first. Grows with the data held by the node, hardly with the writes. Beyond `antiEntropyInterval`, rounds follow one another with little rest: lengthen the interval |
| `legio_placement_topology_aware` | 1 when the placement of the copies follows the [topology](cluster.md#topology) (zone, host) of all the data members |
| `legio_placement_degraded_partitions` | Partitions where two copies share a host, a rack or a zone: not enough zones or hosts |
| `legio_placement_undeclared_members` | Data members without a topology while others declare one: the topology is ignored |
| `legio_topology_zones`, `legio_topology_hosts` | Distinct zones and hosts of the data members |
| `legio_quorum_protected`, `legio_quorum_missing` | Map settings with `minClusterSize`, and those for which this node does not see the minimum: their protected operations are refused here ([split-brain protection](cluster.md#split-brain-protection)); alert on `legio_quorum_missing > 0` |
| `legio_offheap_used_bytes`, `legio_offheap_reserved_bytes`, `legio_offheap_max_bytes` | Native memory of the [off-heap maps](maps.md#off-heap-storage) of this node: used by the entries, reserved (what the process takes besides the heap), limit; absent without an off-heap map, the limit also without `LEGIO_OFFHEAP_MAX_BYTES` |
| `legio_file_blocks`, `legio_file_block_bytes` | Blocks of the files kept by this node (primary and backup copies, already counted above) and their bytes: on disk with `LEGIO_FILES_STORE=disk` ([statistics](files.md#block-statistics)) |
| `legio_jobs_registered`, `legio_jobs_finished` | Jobs, periodic tasks and services [registered](compute.md#replicated-jobs-and-services) in the primary partitions of this node, and those of them that are over: to be summed over the nodes. Finished jobs take memory until their [removal](compute.md#removing-finished-jobs). Absent without the compute service. After a partition moves, the count is right again within 30 s |
| `legio_batch_running` | Coordinated and durable batches that this node is computing right now |
| `legio_batch_unsaved_indices` | Indices computed for these batches and not yet saved |
| `legio_batch_idle_seconds` | Time since the last save of the slowest of these batches, 0 without a batch |
| `legio_batch_saved_indices_total`, `legio_batch_failed_indices_total`, `legio_batch_redone_indices_total` | Counters of this node: indices saved, saved as failed, recomputed after an interruption (at most) |
| `legio_batch_spare_machines` | Machines that can still stop without blocking the durable batches. 0: no margin left. Negative: the batches wait |
| `legio_voters_absent` | Fixed CP voters that this node does not see |

The `legio_batch_…` and `legio_voters_absent` lines exist only on the nodes that have the batch service: a
`legio-server` with `LEGIO_CP_VOTERS`, or a member with `Batch.COORDINATION`. [Alerts ready to copy](../guides/metrics-grafana.md#monitor-durable-batches).

Added to these are the `legio_tcp_…` series of the [TCP exchanges](../../legio-metrics/README.md#diagnose-the-tcp-exchanges)
and, with TLS, the `legio_tls_…` series of the [certificates](../../legio-metrics/README.md#monitor-the-certificates).
The `legio_jvm_…` series describe the [resources of the JVM](#jvm-resources).

With `LEGIO_JMX=true`, `legio-server` also registers a local MXBean, readable in JConsole, without opening
a remote JMX port. [`legio-metrics`](../../legio-metrics/README.md) describes this attribute and the registration
in an embedded application.

To trace the operations on a key in an embedded application, add
[`legio-otel`](../../legio-otel/README.md): each call produces a span, with no key or value exported.
`legio-server` can [send these traces over OTLP](../guides/traces-grafana.md) without code, one operation in a hundred by
default, and attach them to the trace of the HTTP caller.

### JVM resources

These series describe the whole Java process that hosts the node. Read at each collection, they need neither
a call to the other members nor a collection thread.

| Series | Type | Unit | Measurement |
|---|---|---|---|
| `legio_jvm_heap_used_bytes` | gauge | bytes | Java heap used |
| `legio_jvm_heap_max_bytes` | gauge | bytes | Maximum size of the heap; absent when the JVM sets no limit |
| `legio_jvm_direct_buffer_bytes` | gauge | bytes | Native memory of the NIO direct buffers, without the other native allocations |
| `legio_jvm_platform_threads` | gauge | threads | Live platform threads, without the virtual threads |
| `legio_jvm_uptime_seconds` | gauge | seconds | Time since the JVM started |
| `legio_jvm_gc_cycles_total` | counter | cycles | Garbage collections, summed over all the collectors the JVM declares |
| `legio_jvm_gc_seconds_total` | counter | seconds | Time of these collections; some run beside the application, so this is not its pause time |
| `legio_jvm_available_processors` | gauge | processors | Processors available to the JVM, container limit included |
| `legio_jvm_cpu_seconds_total` | counter | seconds | CPU time of the process, user and system, all processors together |

**Unavailable or zero.** A measurement that the JVM or the system does not provide is absent from the response.
A `0` was measured.

**Restart.** The three counters and the uptime start again from zero with the Java process. An embedded member
that restarts in the same JVM changes generation without resetting them.

**Two members in one JVM** share these resources and publish the same measurements. Do not add them up: keep only one
member per process. `sum(legio_jvm_heap_used_bytes)` is right when each member has its own process, as
with `legio-server`.

The CPU rate is calculated between two samples of the same generation of the member, whatever the time
between them: the difference in CPU time divided by the time elapsed. The result is the average number of
processors in use. Divide it by the available processors to get a share of the machine or of the container:

```promql
rate(legio_jvm_cpu_seconds_total[5m])                                                  # processors in use
rate(legio_jvm_cpu_seconds_total[5m]) / avg_over_time(legio_jvm_available_processors[5m])   # share, 1 = all
```

- The window must hold at least two samples: `[5m]` suits a collection every 15 or 60 seconds.
- When the generation changes between two samples, discard the interval if you do the calculation yourself. `rate` recognizes
  a counter that falls back, but the CPU time used between the last sample and the stop is lost.
- When the number of processors changes, for example with the limit of a container, the CPU time stays right
  but the share becomes approximate: each sample gives only the number at that instant, and
  the average ignores what happens between two samples. After a decrease, or with an
  `-XX:ActiveProcessorCount` lower than what the system grants, the share can exceed 1. The number of processors in use
  has none of these limits.

This rate is independent of the CPU percentage of [Observatory](../guides/observatory-jvm.md), which covers a few
seconds and shows a dash after ten seconds without a measurement. Collecting one does not change the other.

### Identify the process that answered

A member keeps its identity when it restarts, and its counters start again from zero. If they exceed their former
value before the next read, nothing in the body reveals the restart. Each successful answer of `GET /metrics`
therefore names, in its headers, the process that was measured. The case of the header names does not matter.

```sh
curl -sS -o /dev/null -D - http://localhost:8080/metrics
```

```text
HTTP/1.1 200 OK
X-legio-member: 0b6f3a52-7c1e-4d0a-9a55-2f7f1f6f9c10
X-legio-generation: 1798617600123
X-legio-sampled-at: 1798621200456
Content-type: text/plain; version=0.0.4; charset=utf-8
```

| Header | Meaning |
|---|---|
| `X-Legio-Member` | Identifier of the member that answered, a UUID or the fixed `nodeId`. It survives a restart |
| `X-Legio-Generation` | Generation of its process, the one of `MemberInfo.generation()` and of `GET /info`: a decimal integer drawn from its start time. It changes at each restart |
| `X-Legio-Sampled-At` | Time of the sample on the clock of this member, in milliseconds since 1 January 1970 UTC |

The time is taken on the server just before the first measure is read. Every value of the body was therefore read at that
time or later, before the answer was sent. The values are read one after the other: they do not form an atomic
snapshot. Compare the times of one process only, because two members may have clocks that differ.

The headers describe the member that produced the body, without any call to the others. They go with `GET` and `HEAD`,
with status 200 only: a refused request (401, 403), another path or another method does not carry them, nor
does any other route. They are not in the body, which gains no label. Prometheus ignores them; they serve the collectors
that read the HTTP answer.

This client gives a rate only between two samples of the same process. Otherwise, start a new series.

```python
import os
import urllib.request


def scrape(url):
    request = urllib.request.Request(url)
    token = os.environ.get("LEGIO_HTTP_TOKEN")
    if token:
        request.add_header("Authorization", "Bearer " + token)
    with urllib.request.urlopen(request, timeout=5) as answer:
        member = answer.headers["X-Legio-Member"]
        generation = answer.headers["X-Legio-Generation"]
        sampled_at = answer.headers["X-Legio-Sampled-At"]
        lines = answer.read().decode().splitlines()
    process = (member, generation) if member and generation else None
    values = dict(line.rsplit(" ", 1) for line in lines if not line.startswith("#"))
    return process, int(sampled_at) if sampled_at else None, values


def rate(before, after, counter):
    if before[0] is None or before[0] != after[0] or after[1] <= before[1]:
        return None
    return (float(after[2][counter]) - float(before[2][counter])) * 1000 / (after[1] - before[1])
```

Compare the generations for equality, not for order. If the clock of the machine went back between two starts, the member
may first show a lower generation, then take a higher one when it hears of the former one from the others. The collector then
sees one more change, without having confused two processes.

A server older than 0.10.0 answers with the same body without these headers, and a proxy may remove them. The values
remain valid, but the client no longer knows which process they come from: it must neither invent an identity
from the address nor claim that there was no restart. Here, `rate` returns `None`.

## Web console

**Legio Observatory** opens at `http://<node>:8080/` for each server. The page is
read-only. The jar also contains the styles, the scripts and the icons. With
`LEGIO_UI=false` (`legio.ui: false` in the Helm chart), the page and its local measurements are
disabled; `/metrics` remains available.

![Legio Observatory on a cluster of three servers](../images/observatory-clair.jpg)

The left menu has seven entries, identical on the server and on the console.

| Menu | Tabs |
|---|---|
| **Accueil** (Home) | State of the cluster in one sentence, curve, latest events, distribution of the data |
| **Membres** (Members) | Liste (List), Liaisons (Links), Flux (Flows), Consensus, and on the console Redémarrage (Restart) and Nœuds autorisés (Authorized nodes) |
| **Partitions** | Grille (Grid), Équilibre (Balance), Transferts (Transfers) |
| **Données** (Data) | Maps, Fichiers (Files), and on the console Structures |
| **Calculs** (Computations) | Exécutions (Runs), Tâches (Tasks), Lots (Batches), and on the console Lancer (Launch) and Applications |
| **Workflows** | Runs of each file, then the graph, the timeline and the file of one of them |
| **Journal** | Observed events, with search and export, and on the console Journaux des membres (Member logs) |

In **Membres**, click a member to open its panel: **Résumé** (Summary), **Ressources** (Resources),
**Copies** and, on the console, **Maintenance**. **Copies** shows where its backup copies are;
**Ses partitions** (Its partitions) limits the grid to those for which it hosts the primary or a copy.
Close the panel with the cross or Esc. **Ctrl K** or **⌘ K** lets you search for a page,
a member, an application map or a partition, for example `#270`.

The version at the foot of the menu opens **À propos** (About): the edition, the build date, the Java version, the system
and the cluster, with a button that copies them, for example for a support request. On a phone, open it from the search.

The **En direct** (Live) button pauses or resumes the refresh every two seconds.
The light or dark mode follows that of the system until the first choice at the bottom of the menu.
The chart shows up to 10 minutes, 1 hour or 24 hours of measurements collected
in this tab. On reopening, the page also retrieves the last 720 samples
of the web service (about one hour) and up to 500 events in **Journal**.
The [history guide](../guides/incidents.md) specifies the scope and the interruptions.

- **Lectures et écritures** (Reads and writes) gives the throughput, the errors per second and the
  p50, p95 and p99 latencies of the maps over 30 seconds. The link above the curve chooses
  **Java + HTTP**, **Java direct** (Direct Java) or **HTTP**, then the cluster or a calling member.
  The [measurement guide](../guides/observatory-http.md) explains the coverage,
  the latency estimates and the **HTTP du service** (Service HTTP) historical series.
- **Mémoire JVM** (JVM memory) gives the heap used. The CPU of the process is expressed relative to the number of
  available processors. The chart stays local. The panel of the member gives the
  [measurements of the selected JVM](../guides/observatory-jvm.md), even a remote one.
  A dash indicates an unavailable value.
- **Transferts en cours** (Transfers in progress) counts the copies being transferred as seen by the node.
  `SAFE` describes the redundancy of the data, independently of the latency of the reads.

In **Membres**, the type follows the address: it is the launcher announced by the `legio.type` attribute
(`Server` or `Console`). The default value `Embedded` denotes an embedded application
or an old member that does not publish this attribute. The type is indicative and confers
no right. The role, next to it, indicates whether the member hosts data (`données` or `lite`).
With four servers and one console without options, you see four data servers
and one lite console. Opening Observatory in a browser creates no member.

In **Membres**, **Ouvrir** (Open) displays the same page on another member. In **Liaisons**,
click its address. The server also offers a selector at the top of the menu.
The current node carries the mention “ce nœud” (this node). Dead or departed members have no link.

- `legio-server` publishes its web address in the `http.url` attribute once the HTTP port is bound.
  It uses its announced address (`LEGIO_PUBLIC_ADDRESS` or detected) and the port actually taken,
  or `LEGIO_HTTP_ADVERTISE` behind a proxy, a NAT or in Kubernetes.
  A server whose API listens on the loopback interface gives no address to the members of other machines: its name has no link.
- [`legio-console --ui`](../../legio-console/README.md#web-interface) publishes the address of its page
  in `legio.console.url`, without a token, even in lite mode. First open the session in the
  same browser with the launch link. Without `--ui`, the member has no web page.

- **Membres**: state, primary partitions, copies, entries and volume. **Toutes les colonnes** (All columns) adds
  the detail of the storage. Under the list: backup copies, quorum (maps protected by `minClusterSize`),
  placement and reserved members.
- **Partitions**: grid of the 271 partitions colored by primary, hatched when in transfer, missing
  copies framed in red. A click gives the primary and the copies. The **Numéros** (Numbers) checkbox displays
  the number of each partition. The **Équilibre** tab
  [compares the number of primaries, the volume and the activity](../guides/observatory-partitions.md)
  and gives access to the most loaded partitions.
- **Maps**: entries, size, statistics (reads, writes, expirations, evictions), entries
  sorted by key with a filter and pages of 50, read of a key (`string`, `long`, `int`, `uuid`).
  The values are rendered from their stored form, without the classes of the application:
  `Order[id=42, city="Lyon", lines=[Line[sku="A-1", quantity=2]]]`. A map encrypted on the client side is
  marked “chiffré” (encrypted): without its keys, the node shows neither the values nor the keys (HMACs).
- **Fichiers**: trees of `LegioFiles.on(legio, nom)`, directories, download.
- **Calculs**: the running jobs and those finished less than 10 minutes ago. Select
  a stage in the graph to see the retries and reach the slow partitions.
  The **Lots** tab shows, for each durable batch, [what is saved and what a stop would cost](../../legio-batch/README.md#follow-a-batch-and-measure-the-risk).
- **Workflows**: [the graph, the timeline and the waits of each workflow](../guides/workflows.md#see-the-run),
  and [the file](../guides/workflow-files.md#see-the-file-in-the-web-page) of those that have one.

In **Membres → Flux** (Members → Flows), enter the name of a map, the type and the key, then click
**Suivre** (Follow). The diagram shows the partition, the primary and the planned backups. Start a
read or a write from another console to see the counters change. If the
primary changes, the TCP diagram follows the new member. Its rates include all
the traffic measured between the members. [Try the tracking and interpret the measurements](../guides/observatory-flux.md).

In **Membres → Liaisons** (Members → Links), the node that serves the page sees the other members in
groups of eight. Each card gives the role, the SWIM state and, if declared, the zone, the rack and
the host. For each primary/backup pair, “ici” (here) counts the partitions for which the local node
hosts the backup and “chez ce pair” (on this peer) those for which it is the primary. This count describes the
planned placement. The **Partitions** tab indicates whether a copy is still being synchronized.

The gray dotted lines indicate that the node knows the peer. **Tester les liaisons** (Test the links) starts a
[direct ping per displayed peer](../../legio-server/README.md#network-diagnosis) in the `ALIVE` or
`SUSPECT` state. A green line indicates a response, a broken red line a failure of the test.
The duration measures the round trip from the node, processing included. The start time and the
results stay visible for one minute. The refresh restarts no test. To test
the opposite direction, open the console of the peer through its address and run the test again from that member.

Here, one of the servers is frozen: its ping fails while the other members answer.

![Successful pings and one failure from the same node](../images/console-network.png)

![Primary and copy of the selected partition](../images/observatory-partitions.jpg)

Demo: `./gradlew demo -Pdemo=web-console -Pserve=600` (three members, orders, an encrypted
map and files; the console stays open for 600 s, its address is displayed). For a local
tool or a demo, `HttpApi.local(legio)` (module `legio-server`) serves the same API and the same console
on the loopback interface, without authentication.

On `legio-server`, use `https://` when TLS is active. If the HTTP rights are active
(`LEGIO_HTTP_TOKEN` or `LEGIO_HTTP_CLIENTS`), the console (`/` and `/ui/`) and the global routes
(`/info`, `/members`, `/metrics`, `/cluster/state`, `/cluster/persistence`, `/api/files`, `/api/network`, `/api/observatory`, `/api/datasets`, `/applications`) require the operator
token in the `Authorization: Bearer <token>` header (for `/metrics`, the `metrics` right is enough); the `/health/…` probes stay open.
`/api/maps`, which the console calls for the **Données** page, follows the per-map rights of the identity: a
client of `LEGIO_HTTP_CLIENTS` sees its maps there, but the console itself answers it with 403.
The console offers no login form. So you must supply this header with each
request, for example through a proxy that authenticates the users itself.

JSON API (read-only, usable by tools; errors as `{"error":"..."}`):

| Route | Response |
|---|---|
| `GET /info` | State of the cluster: members, partitions, transfers, maps (see [Cluster state](cluster.md#cluster-state)). Asks every data member |
| `GET /info?shared=true` | For a page that polls: the same state without `maps`, compressed if the client accepts gzip, with `ageMillis` (see below) |
| `GET /api/maps` | `{"complete":true,"maps":[{"name":"orders","entries":1010,"bytes":96973,"system":false}]}`; `system` for the internal `__legio…` maps |
| `GET /api/maps/<map>` | `{"name":"orders","stats":{"entries":…,"backupEntries":…,"memoryBytes":…,"hits":…,"misses":…,"hitRatio":…,"puts":…,"removals":…,"expirations":…,"evictions":…}}` |
| `GET /api/maps/<map>/entries?offset=0&limit=50&q=texte&cursor=…` | Page of entries taken in the read order of the map (partition, then stored key) and sorted by key within the page, `q` filters the keys that contain it: `{"total":1010,"matched":1010,"offset":0,"limit":50,"encrypted":false,"next":"AAAAAwE…","entries":[{"key":"\"A-42\"","value":"Order[…]","keyBytes":6,"valueBytes":40,"encrypted":false,"error":null,"truncated":false}]}`; `matched` is `null` with `q` if the request uses a cursor or if the read does not reach the end of the map; `next`, to pass back as `cursor`, gives the next page (`null` at the end); `limit` ≤ 500, text cut at 2,000 characters |
| `GET /api/maps/<map>/entry?key=A-42&type=string` | One entry, read on its primary (counts as a read), or 404; `type`: `string`, `long`, `int`, `uuid` |
| `GET /api/files` | `{"trees":["docs"]}` |
| `GET /api/datasets/jobs` | `{"jobs":[{"id":"…","submitter":"<uuid>","coordinator":"<uuid>","status":"RUNNING","submitted":"2026-12-21T10:15:30.123Z","updated":"…","done":6,"tasks":10,"error":null,"stages":[{"id":0,"description":"6 slices → shuffle 0 (hash, 4 partitions)","partitions":6,"tasks":6,"done":6,"doneBy":[{"uuid":"…","host":"10.0.0.11","port":5701,"tasks":3}]}]}]}`; `datasets.jobs()`, the most recent first |
| `GET /api/files/<tree>?path=rapports/2026` | `{"tree":"docs","path":"rapports/2026","entries":[{"name":"q4.pdf","path":"rapports/2026/q4.pdf","directory":false,"size":18342,"modified":"2026-12-20T10:15:30Z"}]}` |
| `GET /api/files/<tree>/download?path=rapports/2026/q4.pdf` | The file, as a stream |
| `GET /api/files/<tree>/stats` | `{"tree":"docs","stats":{"fileBlocks":9,"storedBlocks":4,"sharedBlocks":3,"pendingGenerations":0,"deduplicationRatio":2.25}}` ([block statistics](files.md#block-statistics)) |

With `shared=true`, `/info` and `/api/maps` answer from one reading of the cluster that all these requests share:
the one under way, or the last one if it started at most 1.5 seconds ago. Ten open pages then cost the cluster no more than
one or two. `ageMillis` in `/info` tells how long ago the members were asked. Each caller still gets only the maps it may read. Without `shared=true`, the members are asked for
each request: use that form in a script that decides something from the answer, such as the next restart.

A page of entries reads the map page by page, never whole: it reads the entries it skips
(`offset`) and those it returns. To go far into a large map, pass `next` back as
`cursor` rather than a large `offset`; a filter that keeps few entries can read far.
