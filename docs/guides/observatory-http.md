[Legio guides](../README.md) · [Français](observatory-http.fr.md)

<!-- Keep in sync with observatory-http.fr.md. -->

# Compare Java and HTTP reads and writes in Observatory

Open the **Accueil** (Home) page of the server or the console. In the list above
the chart, choose **Lectures** (Reads) or **Écritures** (Writes), then the throughput, the errors or a percentile.
Keep this choice to follow the same series during a transfer. The dotted lines
mark the observed events, including primary changes. Hover over a
marker to read its time, or open the **Journal** (Event journal). The transitions between two
samples can escape the console. A coincidence in time does not prove
that a transfer caused a slowdown.

## Compare members and protocols

Click the **Java + HTTP, tout le cluster** (Java + HTTP, whole cluster) link, then choose **Java + HTTP**, **Java direct** (Direct Java) or **HTTP**,
then **Tout le cluster** (Whole cluster) or the member that made the calls. A lite member can
concentrate the traffic without holding a single partition. If the Java calls are
fast and the HTTP p99 rises, compare the entry servers over the same period.

`GET /api/observatory/traffic` gives operators the three series (`all`,
`java`, `http`) in `cluster` and in each measured element of `members`.
All of them expose `read` and `write` with the fields of the table below.
The requests go through the cluster transport, including to members without a
web interface. No HTTP address announced by another member is followed.

- The measurement wraps a call to the partitioned map on the calling member.
  It includes the type checks, the internal retries and the Legio network,
  and excludes the HTTP transport and the refusals before the call. An HTTP write that
  checks then replaces a value counts once in `http`.
- Reads cover `get`, `getChecked`, `containsKey` and `getAll`.
  Writes cover the variants of `put`, `set`, `putIfAbsent`, `replace`,
  `remove`, `delete`, `setTtl`, `evict`, `putTransient`, as well as `putAll`, `removeAll` and
  `loadAll(keys)`. A native batch call
  counts once, and so does `removeAll` with a predicate. The adapters that process a batch key by key and the
  compound operations of `ConcurrentMap` count their elementary calls. Scans, entry processors and
  replicated maps are out of scope.
- The window covers 30 one-second slices, the current slice included.
  The throughput includes the failures. Each success feeds a histogram.
  The cluster merges the counts per bucket, then computes the upper rank
  of the p50, p95 and p99. It displays the upper bound of the bucket, with at most
  3.125% overestimation for durations under 9 h. A missing key
  is a success. Without a success, the latencies are `null`.
- Check **membres mesurés** (members measured) before any comparison. `covered` counts the
  usable answers and `expected` the active or suspect members, including
  lite members. A clock difference of more than five seconds makes the sample
  unusable (`stale`). Unavailable, suspect or replaced members
  stay out of the calculation (`missing`). Without a usable answer, `cluster`
  is `null`. The samples of the different members are not simultaneous.
- Only the open tab keeps the consolidated series of the selected origin and
  member. A generation change starts a separate series.
  Interruptions of the collection leave gaps in the chart.

The cost is bounded. Each member gradually allocates at most 1.21 MiB of
latency counters, without storing any key or value. At most one sample per second
is computed, on demand. The tabs of one service share the
sample for two seconds while the membership is stable. A sample queries at most
64 members in parallel, in batches, with an overall wait budget of 1.2 s.
If this budget is used up, the next collection starts with the remaining members.

## Historical HTTP series of the service

On a server’s page, **HTTP du service** (Service HTTP) keeps the local measurements
used by the alerts and the history.

The server measures the map calls on `/maps/<map>/<clé>` and
`/v1/maps/<map>/entries/<clé>`. `read` groups the GETs. `write` groups the PUTs
and DELETEs. The source is the server that receives the HTTP request, even if the
primary is remote. This series excludes direct Java calls, network pings and the other
HTTP routes. It is reserved for the server.

The operator API `GET /api/observatory` returns a 30-second sliding window
per category, in 100 ms slices. The denominator stays at 30 seconds
during startup. No map name, key or content enters the measurements.

| Field of `read` or `write` | Unit | Meaning |
| --- | --- | --- |
| `count`, `rate` | calls, op/s | Completed calls, failures included. The throughput is `count / 30`. |
| `errors`, `errorRate` | failures, err/s | Exceptions thrown by the map. A missing key counts as a successful call. The refusals before the call are excluded. |
| `samples` | calls | At most the last 1,024 successes of the window, independently of the throughput counter. |
| `p50Ms`, `p95Ms`, `p99Ms` | ms | Duration of the map call, HTTP transport excluded. Rank rounded up in the sorted successes. |

Without a success, the percentiles are `null` and the chart breaks off. Without traffic,
throughput and errors are zero. A missing sample creates a gap. The automatic view
prefers the read p99, then the write p99, then the JVM heap. The old
fields `reads` and `p99Ms` correspond to `read.samples` and `read.p99Ms`.

## Measure the cost

With JDK 25, from the root of the repository, on an idle host, repeat this test
and keep the CSV files. The last argument is the duration of each pass in seconds.

```bash
./gradlew :legio-server:installDist
cp="legio-server/build/install/legio-server/lib/*"
mkdir -p build/bench
javac -cp "$cp" -d build/bench scripts/performance/ObservatoryProbe.java
java -cp "build/bench:$cp" io.fginc.legio.server.ObservatoryProbe 30
```

The probe uses a single local node, two loopback ports and 75% GETs
for 25% PUTs on one key. After warm-up, it alternates the console
turned off (`off`), the collection with no visitor (`closed`) and the collection with
a read of `/info?shared=true`, `/api/observatory` and `/api/observatory/traffic` every two seconds (`open`), then
reverses the order. The throughput and the CPU per operation include these reads. The p99
in microseconds covers only the HTTP map round trips, at most the
last million. The CPU includes the client in the same JVM. The probe measures
neither the rendering in the browser nor the opening of a remote member’s page.

## Prepare the 5 GB test

1. Prepare a cluster of three members, with one copy, 50,000 values of 100,000 bytes and a
   fourth member to add. Isolate the tests on disk and in memory.
2. Apply the same background HTTP traffic to the first server on each pass.
   Use a dedicated map and an identical rate. The Java load of the
   redistribution probe produces no HTTP measurements.
3. Let the traffic stabilize for at least 30 seconds before the addition. Note the time of
   the addition, of the primary changes and of the return to `SAFE` with no migration,
   then continue for 30 seconds. Keep the client-side measurements in
   the three modes. In open mode, also compare the HTTP series of the server.
4. Repeat in reverse order. Compare the throughputs, the errors, the client-side
   p99s, the CPU and the redistribution time. Do not add up the
   percentiles of several servers or the counters of windows that overlap.
