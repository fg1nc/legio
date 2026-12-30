[Legio guides](../README.md) · [Français](incidents.fr.md)

<!-- Keep in sync with incidents.fr.md. -->

# Find an incident in Observatory

Open **Journal** (event journal) on the service that was observing the cluster at the time of the incident.
After the browser has been closed, use the same running console or the
same server. The bottom of the page says how many samples it has retrieved. In **Accueil** (Home), select the period of the chart.

## Read and filter the journal

Each line gives the time, the level, the source and the event, from the most recent to the oldest.

| Level | Events |
|---|---|
| Erreur (Error) | `DEAD` member, no data member, alert triggered |
| Attention (Warning) | `SUSPECT` or absent member, `AT_RISK` redundancy, Raft group without a leader, collection interrupted |
| Rétabli (Recovered) | Return to `ALIVE` or `SAFE`, end of an alert, collection resumed |
| Info | The other changes |

- **Search**: the `/` key puts the cursor in the filter. All the words must be present,
  regardless of accents and upper case. The full identifier of a member works too.
- **Choose a range**: click a bar of the histogram or drag across several.
- **Open a line**: the detail leads to the partitions concerned or to the page of the member when it is still present.
  **Tout voir à ± 1 min** (Show everything within ± 1 min) removes the filters and shows what happened around it.
- **Share**: the filters are in the address of the page.
- **Exporter** (Export): saves the lines shown, with the addresses of the members.
  To send something to support, prefer the pseudonymized diagnostic below.

When you scroll down the list, it stops moving. A button announces the new events.

## What the service observes

Each web service keeps in memory 720 samples about five seconds apart
(about one hour) and, separately, the last 500 changes. Collection continues
without a browser. A **lite console** queries the cluster, a **server** or a
**data console** observes its local view to limit the traffic between members.
The JVM measurements and the HTTP operations remain those of the observer process.

The first sample is local. If the view is partial, a number of observed transfers
represents only part of the cluster. The chart leaves the total unknown.
The list reports appearances, absences, changes of state or of generation of the members,
changes of primary (up to eight partition numbers per event), variations
of the transfers and of the known redundancy. A brief operation or two transfers
that cancel each other out between two samples can go unnoticed.

Changes of term and of leader of the [Raft groups](observatory-cp.md)
are recorded too. For these CP observations, the console queries the data
members that announce CP, including when it is started with `--data`.
The page of the server keeps the local view.

## Download a diagnostic for support

In **Journal**, select **Archive (.zip)**. The browser
saves a local archive. No upload to a third-party service is triggered.
Check the content before you share it. Times and volumes can be enough to
recognize an incident even when the names are replaced.

| File | Content |
|---|---|
| `configuration.json` | Format version, date of the sample, interruption if any, numbers of partitions and of requested backups |
| `topology.json` | Counts per member, lite role, state, known primary bytes, observed transfers, and redundancy if the view is complete |
| `events.json` | Time, category and pseudonym, if any, of the last 500 events of the service |
| `observer.json` | Generation time, processors and JVM heap of the process that prepares the archive |

Dates are in milliseconds since the Unix epoch. The pseudonyms `n1`, `n2`, etc.
link the members to the events in this archive only. Free-form fields,
addresses, map names, keys, values, attributes, secrets and raw logs are excluded.
In case of a failure, the topology is that of the last available sample. Check its date
and the indicators `interrupted`, `complete` and `truncated`. An unknown volume is `null`.

The download `GET /api/observatory/diagnostic.zip` requires the session of the
console or the administration rights of the web server. Each service handles one
export at a time (429 if busy). The archive presents at most 256 members, with a generation
budget of two seconds and 256 KiB before and after compression. Before the first
sample or when a limit is exceeded, the service answers 503.

## Retention limits

An interruption of the collection or an interval longer than 6.5 seconds is reported when collection resumes.
Times are shown in the time zone of the browser, taking into account the offset
from the clock of the service. The tab completes this history with its own, more frequent
observations, up to 24 hours for the chart. These observations disappear when it is closed.

A restart of the service, a new local generation, a change of cluster or a
clock that goes backwards resets the collection. No sample is written to disk.
The read endpoint `GET /api/observatory/history` follows the same rights as the live view.
It contains the identifiers and addresses of the members. Reserve it for authorized people.

## Configure the alerts

Open **Alertes** (Alerts) at the bottom of the menu, adapt the thresholds and select **Appliquer** (Apply). The settings
stay in this browser for the cluster and the observer member, if local
storage is available. Monitoring runs in the live tab, and nothing is sent outside.

| Signal | Initial threshold, inclusive | Source |
|---|---:|---|
| JVM heap used | ≥ 85% of the maximum | Process that serves this page |
| Partitions and blocks at risk | ≥ 1 | Complete view of the cluster. The absence of a data member also triggers the rule |
| p99 read latency | ≥ 100 ms | Local HTTP reads over 30 s, unavailable on a console without a map API |
| Certificate expiry | ≤ 30 days | First expiry among the approved nodes, if the registry can be read from the console |

The common duration is 10 seconds by default. Zero triggers on the first sample.
An interruption of more than 6.5 seconds or a missing measurement interrupts the count.
An active alert stays open until a valid sample confirms the return to normal.
The **Journal** reports each trigger and each return to normal once in
the tab. Closing the page erases these local alerts. The service does not replay them.
