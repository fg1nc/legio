<!-- Keep in sync with README.fr.md. -->

# legio-console

[Français](README.fr.md)

`legio-console` starts a node (a lite member by default) and runs the commands of
[`legio`](../legio-cli/README.md) directly on this member. Two consoles on the same machine find
each other by multicast; on a network, give them the same `LEGIO_CLUSTER_SECRET`. To query a server without joining the cluster, use `legio`.

The launcher `io.fginc.legio.console.LegioConsole` uses the core through its public API, the commands and
the editor of `legio-cli`, the renderers of `legio-reports`, Picocli for the commands specific to the node
and slf4j with Logback for the logs. With `--ui`, it also serves a
[local web page](#web-interface) through the HTTP server of the JDK.

With `legio-console --trust-admin`, the console serves only the
[Trusted Nodes](../docs/guides/trusted-nodes.md) authority and its local administration page.
To start an approved member, run `legio-console --trust-dir=/path/to/the/profile`.
With `--ui`, **Membres → Nœuds autorisés** (Members → Authorized nodes) lets you [view the decisions and expiry dates](../docs/guides/trusted-nodes.md#check-the-expiry-dates-in-observatory)
if the authority designated this profile with `LEGIO_TRUST_OBSERVER`.

The common modules are included, except streaming and off-heap storage.
See [what the console contains](../docs/guides/modules.md#server-and-console).

## Start

```bash
./gradlew :legio-console:installDist
legio-console/build/install/legio-console/bin/legio-console   # or legio-console after ./gradlew devInstall
./gradlew console                                             # quick trial, without installation
legio-console shell                                           # like legio-console without an argument
legio-console --data                                          # can host the data, even alone
legio-console --data tui                                      # full screen in data mode
legio-console < commandes.txt                                 # script
legio-console info --json                                     # one command, then the node leaves
legio-console --ui                                            # shell and local web page
legio-console tui                                             # full screen, see below
legio-console --help                                          # the options, without starting a node
legio-console --seeds=10.8.0.11 --lite-member members         # member options, then the command
```

The shell, the full screen, the web page and the one-shot commands join the cluster as a
**lite** member by default. They can read and write through the data members and submit tasks
without running them. With `--data`, the console also takes part in the computation. To try the
commands below without a server, start `legio-console --data`. With Gradle, use
`./gradlew :legio-console:run --args=--data`.

`--data` is equivalent to `--lite-member=false`. Choose only one of these options and place it
before the command. The explicit option takes precedence over `LEGIO_LITE_MEMBER`. In Observatory, the
type stays `Console` whatever the role. The lite console has zero primaries and zero copies.

In one-shot mode, the node leaves the cluster after the command. Keep another data member
active to keep the values in memory between two invocations. In a terminal, the arrows
and Ctrl-R go through the history shared in `~/.legio_history`. Tab completes the commands,
the map names and the local paths. Ctrl-C clears the line. With `./gradlew console` or a
redirected input, the console reads raw lines, without a banner or a prompt. Only the results
go to standard output. The errors and warnings go to standard error.

```
legio> use cities
legio:cities> put FR Paris
legio:cities> put countries FR France
legio:cities> get FR
Paris
legio:cities> get countries FR
France
legio:cities> where FR
```

## Commands

`help` lists the commands and `help <command>` details the arguments. `use <map>` selects the
map of the session. An explicit name replaces it for a single command. Put double quotes
around the values that contain spaces, for example `put US "New York"`. In one-shot mode,
`put <map> <key> -` reads the value from standard input.

| Group | Commands |
|---|---|
| Maps | `use <map>`, `maps`, `stats`, `keys`, `list`, `size`, `contains`, `put`, `get`, `del`, `putIfAbsent`, `replace`, `clear` |
| Files (`use files <tree>`) | `upload <local> <path>`, `download <path> <local>`, `ls`, `cat`, `rm`, `mv`, `mkdir` |
| Computation | `fill [--seed=<n>] <count>`, `total`, `top <n>` on `orders`, `where [<map>] <key>`, `nodes [<map>]` |
| Structures | `counter get`, `counter add`, `set add`, `set remove`, `set list`, `queue offer`, `queue peek`, `queue poll`, `queue size`, `topic publish`, `id` |
| Events | `watch <map> [key]`, `subscribe <topic> [--capacity N]`, each with `--json` |
| Applications | `apps [--json]`, `undeploy <id>` |
| Cluster | `members`, `info [--json]`, `doctor [--json]`, `state [ACTIVE\|FROZEN\|PASSIVE]` |
| Persistent maps | `persistence` (stage of the restart and journal of this node), `backup [<name>]`, `restore <name>` (under `LEGIO_BACKUP_DIR`) |
| Console | `network [<uuid>]`, `log tail`, `logs [on\|off]`, `tui` (full screen), `quit` (alias `exit`) or Ctrl-D to hand over the data and leave the cluster |

In the shell or in full screen, try `watch cities FR`, then write from another member.
The web terminal waits for the end of each command and refuses continuous listening. Ctrl-C stops
the listening and keeps the member in the cluster. `legio-console subscribe actu --json` reads the topic
in one-shot mode. The [formats and loss warnings](../legio-cli/README.md#live-events)
are common to both launchers. The embedded member reads directly from the cluster.

The [map commands](../legio-cli/README.md#maps) accept the same options when embedded,
including `--json`, `--replicated`, `--consistency` and `put --ttl` in seconds. `list` and `keys` display
50 results by default. Example after `use cities` in the shell: `list --limit 10 --offset 10`.
The member is trusted and `clear` empties the whole selected map.

By default, `put`, `del`, `clear` and `undeploy` are silent. In one-shot mode, a `get`, `del` or `undeploy` without a result
returns code 1. With a redirected input, the last non-empty line determines the exit code
(0 for `quit` or `exit`). `info` queries all the members, including with the alias `info --cluster`.
`nodes` displays the local entries of `orders` and, if one is given or selected, of the
second map. `fill` replaces the content of `orders`.

To try a queue in the shell, type `queue offer jobs x`, then `queue poll jobs --wait 2`.
Each [structure command](../legio-cli/README.md#distributed-structures) accepts `--json`.
Use the same capacity on all the members and on each call, including for `peek` and `size`.

The computation commands send tasks to the data members, which do not need the
classes of the console. Before each command, the console stores its computation classes in the
cluster ([`applications()`](../docs/reference/compute.md#code-and-languages), identifier
`legio-console-<digest>`, once per version) and wraps its tasks in them. So a `legio-server`, or
any other application, can be a data member. The console that stores a new version
removes the old ones with `retain("legio-console-", 1)`. Two
consoles of different versions on the same cluster therefore remove each other's classes at each
command, and a command of the other one running at that moment can fail ("Application not
deployed"). In that case, run the command again. `apps` lists the deployed applications (classes, bytes, date),
`undeploy <id>` removes one. A member that cannot load a
class (mixed versions of Legio) gives a one-line error,
`total failed: a member cannot load class …`. Complete example in [Try it](../docs/REFERENCE.md#try-it).

## Web interface

```bash
legio-console --ui                                 # lite member, page opened in the browser
legio-console --ui --data                          # data member
legio-console --ui --ui-port 8090 --no-browser     # fixed port, the URL is only displayed
legio-console --ui --ui-bind 0.0.0.0               # reachable from the network, with a warning
./gradlew :legio-console:run --args=--ui           # quick trial, without installation
```

With `--ui`, the console starts the node as usual, serves a page on `127.0.0.1` (port chosen
by the system without `--ui-port`), displays its address (`Web console: http://127.0.0.1:…/?token=…`)
and opens it in the default browser. The shell stays available in the terminal. The page and the
shell each have their own session (`use` in one does not change the other).

By default, the node joins the cluster as a lite member. It holds no partition, so opening or closing
the console triggers no migration. The maps, structures and files are stored by the
data members, and the computation tasks run on them. To host them locally,
run `legio-console --ui --data`.

**From another member.** In **Membres** (Members), click **Ouvrir** (Open) on the row of type
`Console` to get the same view. The link reuses the session opened at launch
in this browser. If the page answers 401, first open the single-use link displayed
by the console. The `legio.console.url` attribute contains only the address of the page
and disappears when it closes. With the default local listening, the link is offered if the
member and the browser use loopback addresses. "Web indisponible" (Web unavailable)
means that no usable link is announced, in particular after a start without `--ui`.

![legio-console --ui: members](../docs/images/legio-console-ui.png)
![legio-console --ui: map](../docs/images/legio-console-ui-maps.png)

| Page | Tab | Content |
|---|---|---|
| **Accueil** (Home) | | [Legio Observatory](../docs/reference/observability.md#web-console): cluster state, curve, latest events, distribution of the data, diagnosis |
| **Membres** (Members) | Liste (List) | States, storage, copies; the panel of a member gives its JVM resources, its copies and its [maintenance](../docs/guides/maintenance.md#from-the-web-console) |
| | Liaisons (Links) | Direct tests from the embedded member and exchanges between two members |
| | Flux (Flows) | [Tracking of a key, replication and animated TCP traffic](../docs/guides/observatory-flux.md) |
| | Consensus | [Raft groups, elections and locks held](../docs/guides/observatory-cp.md) |
| | Redémarrage (Restart) | [Rolling restart](../docs/guides/rolling-restart.md) of all the servers |
| | Nœuds autorisés (Authorized nodes) | [Trusted Nodes registry](../docs/guides/trusted-nodes.md) |
| **Partitions** | Grille (Grid) | The 271 partitions colored by primary, detail of a partition |
| | Équilibre (Balance) | [Primaries, volume and activity](../docs/guides/observatory-partitions.md) of each member |
| | Transferts (Transfers) | Copies in progress |
| **Données** (Data) | Maps | [Compare the maps](../docs/guides/map-explorer.md), paginated and filtered entries; **Écrire une entrée** (Write an entry) opens `put` (TTL), `get`, `contains`, `del`, `putIfAbsent`, `replace`, with the consistency per operation; `clear`, replicated maps |
| | Fichiers (Files) | `legio:/demo/…`: browsing, upload from the browser, download, `cat`, `mv`, `rm`, `mkdir` |
| | Structures | Counters, sets, queues (capacity, `poll` wait), topics, identifiers |
| **Calculs** (Computations) | Exécutions (Runs) | [History and results](../docs/guides/compute-history.md), graph of the stages, explained plan, durations, redistributed bytes, slow partitions and retries |
| | Détachés (Detached) | [Detached](../docs/guides/compute.md#detach-a-computation-from-its-client) and scheduled computations, and services: state, stages, cancellation, deletion |
| | Tâches (Tasks) | [Distributed tasks, CPU and allocations](../docs/guides/compute-history.md#follow-the-tasks-and-measure-their-resources) |
| | Lots (Batches) | [Durable batches](../legio-batch/README.md#follow-a-batch-and-measure-the-risk): saved results, cost of a stop, protection |
| | SQL Studio | [Queries on Parquet files](#sql-studio) |
| | Lancer (Launch) | `fill`, `total`, `top`, `where`, `nodes`, with the tasks of the console |
| | Applications | Deployed applications (can be removed) |
| **Workflows** | | [Runs](../docs/guides/workflows.md#see-the-run): graph, timeline, what took time, comparison of two workflows, step-by-step replay |
| **Journal** | Journal | [History of the service](../docs/guides/incidents.md) and changes observed by the page |
| | Journaux des membres (Member logs) | Log entries by member, level and time range |

The **Terminal** button, at the bottom of the menu, opens the shell commands on any page with the
same output, quotes included, and the history with ↑ and ↓.

The command forms use the same shell and produce the same output. They send
the words of the command, which allows spaces and quotes
in a value. They treat each input as data: the name of the command and the options
that the page adds (`--ttl=120`, `--capacity=4`…) come first, then `--`, then what was
typed. A key `--help`, a value `-42` or a file `-f` are therefore written as they are, and the
result displays the command that ran, for example `put --ttl=120 -- cities --help -42`. In the
terminal, as in the shell, a word that starts with `-` stays an option: `put m k -42` answers
`unknown option -42`, and `put m k -- -42` writes `-42`. The value `-` alone for `put` denotes standard
input, even after `--`, and the page does not accept it.

An action that deletes or replaces data asks for a confirmation, then shows its result.
For an upload of several files, the page counts the successful ones and names the files that failed.

The file transfers and the network diagnosis each have their own route. In
**Membres → Liaisons** (Members → Links), **Tester les liaisons** (Test the links) starts the pings from the embedded member, even if it is lite.
**Observer la liaison** (Observe the link) shows the [TCP flows between two members](../docs/guides/observatory-network.md)
of your choice, even when the console is not part of this pair.
The page reads the CPU and the heap of the local JVM every two seconds on `GET /api/observatory`
with the session of the console. The panel of the member also queries the [resources of its JVM](../docs/guides/observatory-jvm.md)
through the cluster transport. The HTTP latency chart is reserved for `legio-server`.
The view of the cluster arrives through Server-Sent Events. The node reads `info --json` and `apps --json` every
second as long as a page listens, and sends only what has changed. Each page receives the latest state through its own
connection: a page that reads slowly skips the missed states without holding back the
others. At most 32 pages follow the view at a time. The JSON documents are those of the
commands. The style, the icon, the view of the cluster and the grid of partitions are shared with the web
console of `legio-server` (`legio-reports`, `io/fginc/legio/reports/ui/`), which stays read-only.

**Security.** Two random 256-bit tokens are drawn at each launch. The link token
appears only in the displayed URL, and it works only once: the first visit exchanges it
for a session cookie (`HttpOnly`, `SameSite=Strict`). An intermediate page immediately opens
the same address without the token. This navigation from the console lets Safari send the cookie
even when the launch starts from a local file. A second visit with the same link receives 401,
except in the browser that already holds the session. The browser is opened
on a small private file (directory in 0700, file in 0600, deleted as soon as the link has been used)
that leads to the URL: the token never appears in the arguments of a process, which any user
of the machine can read (`ps`, `/proc/<pid>/cmdline`). With `--no-browser`, open the displayed URL
yourself; for a new session, start the console again. The cookie opens the reads (page,
files, event stream, downloads); any other request must carry the session token
in the `X-Legio-Token` header, which a page of another site cannot add: the cookie alone
never writes, even if it goes out with the requests of another local site. Otherwise, the response is 401.
So the other pages of the browser and the other users of the machine have no access to the
console. The page forbids its display in a frame and sends no `Referer`. It listens on
`127.0.0.1` by default. With `--ui-bind`, the console warns that anyone who gets the URL can run
commands on the node. The traffic is not encrypted: keep this use for a trusted network.

**Quit.** The "Quitter" (Quit) button of the page, or `quit` typed in its terminal, makes the node leave the
cluster and stops the console, shell included. `quit` or Ctrl-D in the shell also stops the
page. Closing the terminal or killing the process (`SIGTERM`) also makes the node leave the cluster
cleanly. With a redirected input (`legio-console --ui < /dev/null`, start in the background),
the page stays served after the end of the input, until "Quitter".

| Route (session required) | Effect |
|---|---|
| `GET /?token=…` | Opens the session (cookie) and returns an HTML page that opens `/` |
| `GET /`, `GET /ui/<file>` | The page and its files |
| `GET /api/events` | SSE stream: `event: info` (document of `info --json`), `event: apps` (`apps --json`) |
| `GET /api/trusted-nodes` | Decisions and expiry dates, read-only, when the authority has designated this profile |
| `POST /api/network?peers=west,east` | [Direct diagnosis](../legio-server/README.md#network-diagnosis) on one to eight displayed peers |
| `POST /api/run` | Form `w=put&w=cities&w=FR&w=Paris` (words of a command, parsed like those of the shell: options before or after, `--` ends them) or `line=…` (terminal of the page): `{"code":0,"output":"…","errors":"","finished":false,"prompt":"legio> "}` |
| `GET /api/files?path=<dir>` | Directory of `legio:/demo/`, in the format of `/api/files/demo` of `legio-server` |
| `GET` or `PUT /api/files/content?path=<file>` | Download, or write of the request body (parent directories created) |
| `GET /api/jobs`, `POST /api/jobs/cancel`, `POST /api/jobs/remove` | Computations of `legio.jobs()` that this member can read. Form `id=<id>` to cancel or delete: 403 without the right, 503 if the cluster refuses, as during a network partition |
| `GET /api/sql/tables`, `GET /api/sql/table?path=<tree>/<dir>` | Tables of [SQL Studio](#sql-studio), and columns of one of them |
| `POST /api/sql/explain`, `POST /api/sql/run` | Form `sql=SELECT …`: plan of the query, or its run. 409 if another one is in progress |
| `GET /api/sql/run`, `POST /api/sql/cancel` | State and rows of the last query. Cancellation with `id=<id>` |
| `POST /api/quit` | Leaves the cluster and stops the console |

`WebConsoleTest` checks the API against a real cluster (lite console and two data members), the
refusal without a token, the event stream, and the page in a headless browser, each form
included with the inputs `--help`, `-x` and `-42`. Through the DevTools protocol, the test drives
the installed Chrome, Chromium or Edge, or the one of `LEGIO_TEST_BROWSER`. It is
skipped without a browser. `LEGIO_TEST_SCREENSHOTS=<folder>` saves the screenshots of each page there.

## Full screen

`legio-console tui`, or `tui` in the shell, takes up the whole terminal (alternate screen of JLine,
without any extra dependency). The panels refresh every second through the public API of the node:

- **Members**: each member, its SWIM state (`ALIVE`, `SUSPECT`, `DEAD`, `LEFT`), its role, its
  primary partitions and copies, its entries and its incarnation. `*` marks this node.
- **Partitions**: redundancy, partitions at risk, migrations in progress, then the primary and the
  copies of each partition, with the state of a copy that is not active yet.
- **Maps**: entries, bytes, read hits and misses, writes. Enter on a map displays
  its entries by page, like `list`.
- **Structures**: the number of queues and topics of the cluster, then the value of the counters, sets,
  queues and topics named by a command from this screen. The API does not list the structures of a
  cluster.
- **Applications**: the deployed applications, including the computation tasks of the console.
- **Output**: the result of the commands.
- **Logs**: the log of the node, all the messages from INFO up, as in `legio-console.log`.
  They no longer appear above the prompt during this time.

The bottom line runs the shell commands, with the same `~/.legio_history` history,
Ctrl-R, Tab and `use <map>`. It has the cursor at the start. Esc, or Tab on an empty line, moves
to the panels, `:` or Esc comes back.

| Keys | Command line | Panels |
|---|---|---|
| Tab, Shift-Tab | completes the line; when empty, moves to the panels | next, previous panel |
| Left, Right | move the cursor | neighboring panel; neighboring page of the entries of a map |
| Up, Down | history | scrolling; selection of a map |
| PgUp, PgDn | scroll the output | scroll the panel; page of the entries of a map |
| Home, End | start, end of line | first, last message (the end follows the new ones) |
| Enter | runs the command | entries of the selected map |
| Esc | panels (cancels a Ctrl-R search) | back to the list of maps, then to the command line |
| Ctrl-R, Ctrl-G | search in the history, cancel | |
| Ctrl-A, Ctrl-E, Ctrl-K, Ctrl-U, Ctrl-W, Ctrl-C | editing, Ctrl-C clears the line | |
| Ctrl-L | redraws the screen | redraws the screen |
| `q`, Ctrl-D | Ctrl-D on an empty line quits | quit |

`q`, Ctrl-D or `quit` close the screen. Started by `legio-console tui`, the node then hands over its
data and leaves the cluster. From the shell, you get the prompt back and `quit` leaves the cluster.
The screen follows the resizing of the terminal and needs at least 60 columns by 16 lines. The
colors follow `LEGIO_LOG_COLOR` and `NO_COLOR`. Without colors, the active panel keeps its double
border and the selected map its reverse video. With a redirected input or output, for example
`./gradlew console` or a script, `tui` refuses with a message and code 2.

A command runs as in the shell: a long command holds the keyboard, not the
panels. Example with a `legio-server` as the second member, after `fill 200`, `total` and
`queue offer jobs build --capacity 10`:

```
 legio  cluster 'demo'  node 127.0.0.1:27317  2 members  redundancy SAFE  ACTIVE                               17:05:21
┌─ Members (2, 2 data, * this node) ─────────────────────────────┐┌─ Partitions ───────────────────────────────────────┐
│MEMBER           STATE   ROLE PRIM BACK ENTRIES INC             ││271 partitions, 1 backup each, redundancy SAFE      │
│127.0.0.1:22750  ALIVE   data  131  140      83   1             ││0 at risk, 0 migrations                             │
│127.0.0.1:27317* ALIVE   data  140  131     119   0             ││PART  PRIMARY               BACKUPS                 │
│                                                                ││p0    127.0.0.1:22750       127.0.0.1:27317         │
│                                                                ││p1    127.0.0.1:27317       127.0.0.1:22750         │
│                                                                ││p2    127.0.0.1:22750       127.0.0.1:27317         │
│                                                                ││p3    127.0.0.1:22750       127.0.0.1:27317         │
└────────────────────────────────────────────────────────────────┘└─────────────────────────────────────────── 1-7/274 ┘
┌─ Maps (Enter: entries) ──────────────────────┐┌─ Structures ─────────────────────┐┌─ Applications ───────────────────┐
│MAP    ENTRIES    BYTES   HITS MISSES   PUTS  ││cluster: 1 queue, 0 topics        ││legio-console-85106f221fe6c3e3    │
│orders     200  23.2 KB    200      0    200  ││queue jobs: 1/10                  ││  8 classes, 24.4 KB, 2026-12-21 1│
│                                              ││                                  ││                                  │
│                                              ││                                  ││                                  │
│                                              ││                                  ││                                  │
│                                              ││                                  ││                                  │
│                                              ││                                  ││                                  │
└──────────────────────────────────────────────┘└──────────────────────────────────┘└──────────────────────────────────┘
┌─ Output ───────────────────────────────────────────────────────┐┌─ Logs ─────────────────────────────────────────────┐
│legio> fill 200                                                 ││                                                    │
│200 orders written to map orders in 58 ms (seed 2026), e.g. Orde││                                                    │
│legio> total                                                    ││                                                    │
│total: 200 orders, 31,600.56 EUR, average 158.00 EUR, in 93 ms: ││                                                    │
│  127.0.0.1:22750 (3c342079): 82 orders, 12,460.32 EUR (41.0 % o││                                                    │
│  127.0.0.1:27317 (084f561c): 118 orders, 19,140.24 EUR (59.0 % ││                                                    │
│legio> queue offer jobs build --capacity 10                     ││                                                    │
│true                                                            ││                                                    │
│                                                                ││                                                    │
│                                                                ││                                                    │
│                                                                ││                                                    │
│                                                                ││                                                    │
│                                                                ││                                                    │
└────────────────────────────────────────────────────────────────┘└────────────────────────────────────────────────────┘
Enter run  Tab complete  Up/Down history  Ctrl-R search  PgUp/PgDn output  Esc panels  Ctrl-D quit
legio>
```

## SQL Studio

**Calculs → SQL Studio** (Computations → SQL Studio) queries Parquet files in SQL, without declaring their columns: they are read from the
files. It also queries the maps of `Row` whose columns the application has declared.

```bash
legio-console --ui          # joins the legio-server members
legio-console --ui --data   # alone, on one machine
```

1. **Charger un fichier Parquet** (Upload a Parquet file) sends `ventes.parquet` from your machine to `legio:/demo/tables/ventes/`. It becomes the
   table `ventes` (sales), and the page prepares a query.
2. Complete the query, then **Exécuter** (Run) or Ctrl + Enter. **Expliquer** (Explain) shows, without computing anything, the steps
   in the terms of the query: reads, filters, joins, groupings. The technical plan can be unfolded below.
3. **Jointures** (Joins) chooses how to bring two tables together: see [Compare the joins](#compare-the-joins).
4. **Voir l’exécution** (See the run) opens the job, with its stages and the share of each member.

The editor is [Monaco](https://microsoft.github.io/monaco-editor/), that of VS Code, included in the console: it works without
the Internet. It colors the SQL and underlines the error of a refused query. Ctrl + Space suggests the tables, the columns of the
tables of the query and the words accepted by `legio-sql`. The columns of a URL are not suggested. F1 lists the
other commands: find, replace, multiple cursors…

```sql
SELECT ville, COUNT(*) AS nb, SUM(montant) AS total
FROM ventes
GROUP BY ville
```

`FROM` and `JOIN` accept:

| Syntax | Data read |
|---|---|
| `ventes` | Folder `ventes` or file `ventes.parquet` of a `legio:/` tree. If there are several, the query is refused |
| `"legio:/data/ventes"` | All the `.parquet` files of this folder, without its subfolders |
| `"legio:/data/ventes/2026.parquet"` | This file |
| `clients` or `"map:clients"` | `Row` values of the map `clients`, if its columns are declared |
| `clients` or `"jdbc:clients"` | Table `clients` of a database, if the console [declares](#tables-of-a-database) it |
| `"https://exemple.org/ventes.parquet"` | This file, at most 512 MiB |

In the **Fichiers** (Files) tab, **Interroger en SQL** (Query in SQL) prepares a query on the selected file.

- **Maps.** A map does not describe its columns: the application declares them once for the cluster, with
  [`SqlMaps`](../legio-sql/README.md#sources). The map then joins the list of tables. Its key is not a column. If a Parquet
  file has the same name, write `"map:clients"`.
- **URL.** The console downloads the file to `legio:/sql-studio/` so that the members can read it. It keeps it
  as long as the server says it is unchanged and deletes it when it stops. A killed console leaves its copies. The console opens the URL
  from its own network: so a session can read a Parquet file that only this machine reaches.
- **Limits.** One query at a time, 30 seconds of computation, 200 rows and 1 MiB displayed. A query without an
  aggregate stops as soon as each task has given enough rows. The preview does not reduce the cost of an aggregation.
- **Distributed read.** One task reads one row group. A file with a single group is read by a single member.
- **Columns.** A column of an [unsupported type](../legio-sql/README.md#sources), such as a timestamp or a list, is
  reported and absent from the queries, `SELECT *` included. The result names the columns ignored in this way. The result displays the type of each column, even without any row.
- **SQL.** Read-only, with the [syntax of `legio-sql`](../legio-sql/README.md#accepted-sql).
- **Rights.** The session sees all the trees, like the terminal of the page. Whoever prepares the query is a
  member of the cluster: they need the cluster secret and have access to all the data. There is no SQL access
  restricted to a few tables.
- **From a machine that does not reach the members.** Start the console on a machine in the network of the members with
  `--ui --ui-port 8090 --no-browser`. Open a tunnel (`ssh -L 8090:127.0.0.1:8090 machine`), then the displayed address.
- **From an application.** `LegioSql.on(DatasetClient.connect(node))`
  [prepares the query](../docs/guides/modules.md#example-sql-in-an-application) on its side and has the servers run it.
- **Several consoles.** Each one has its session and its query: another console can neither read its result nor cancel it. It
  sees the job in the list, without the text of the query.
- **Expired session.** A restarted console no longer recognizes the open page. The page says so and keeps your query: copy it,
  then open the new address displayed by `legio-console`. Nothing is run again.
- **Members.** Any member where Dataset is enabled can run a share of the queries, consoles included, even without
  hosting data: it needs `legio-sql`, otherwise they fail. `legio-server` and the console include it. Add it to the
  applications that enable Dataset, and update the older servers.

### Compare the joins

A small table can be copied to each member, or both tables redistributed by key. The result is the same. The
**Jointures** list offers three choices, valid for all the joins of the query:

| Choice | Effect |
|---|---|
| choix automatique (automatic choice, the default) | Copies a table estimated at 16 MiB at most, like [`legio-sql`](../legio-sql/README.md#joins) |
| copier la petite table (copy the small table) | Copies up to 64 MiB. Each member keeps the copy on its heap during the query |
| redistribuer les deux tables (redistribute both tables) | Never copies |

A map, a JDBC table or the result of another join are never copied: the page then says that the copy is impossible.

After the run, the page displays for each join the planned strategy and the one used. They differ when a table that was
read exceeds the limit: the copy is abandoned and the query starts again, redistributing all the tables.

Run the same query with another choice: the table keeps the last run of each one, until the text changes.

- **Durée du calcul** (Computation time). From the launch of the job to its last row, without the preparation, with the abandoned attempt if there is one. A
  first run is often slower: run it again before you draw a conclusion.
- **Écrit pour l’échange** (Written for the exchange). Bytes prepared to be copied or redistributed. A copy counts only once here.
- **Reçu d’autres membres** (Received from other members). Bytes that changed member: a copy counts for each member that received it. `0 o` (0 bytes) is a
  measurement, normal on a single member. `non mesuré` (not measured) means that the measurement is missing.

### Tables of a database

A properties file gives the connection. The console finds the tables and the views by itself, with their columns:

```properties
database.boutique.url=jdbc:postgresql://db/boutique
database.boutique.user=lecteur
database.boutique.password-variable=BOUTIQUE_PASSWORD
```

```bash
legio-console --ui --sql-databases=databases.properties      # or LEGIO_SQL_DATABASES
```

- **Tables.** "Actualiser les tables" (Refresh the tables) reads the list again, limited to 1,000 tables per database. A query names a table `clients`, or
  `"jdbc:boutique.public.clients"` if another one has the same name. A database that does not answer within 5 seconds is reported, without blocking
  the other tables.
- **Password.** The file gives the name of an environment variable, never the password. Each server and the console
  read this variable on their own side. A URL that contains a password is refused at startup. The page receives only the names of the
  tables and the databases; however, an error from the database can quote its address or the user.
- **Rights.** Any session of the console reads what the database user can read. Give this user read access, limited to the
  tables to offer. PostgreSQL also lists the forbidden tables, except with `?hideUnprivilegedObjects=true` in the URL.
- **JDBC driver.** It is not provided. Copy its `.jar` file into a `drivers` folder of the console and of each `legio-server`,
  then restart them. An installation through Gradle expects it next to `lib`. With the Docker image of `legio-server`, mount a folder that contains it in `/app/drivers`. With the
  archives of the published versions, create the `drivers` folder: `legio-server/lib/app/drivers` on Linux,
  `legio-server.app/Contents/app/drivers` on macOS, `legio-server\app\drivers` on Windows, and the same for `legio-console`.
  Any application where Dataset is enabled and that contains `legio-sql` needs it too.
- **Network.** The console and all these members connect to the database. Add the connection timeout of your driver to the URL, such as
  `?connectTimeout=5` for PostgreSQL: otherwise an unreachable database can make you wait a long time.
- **Read.** A single task reads a table. The database sends only the useful columns and applies part of the `WHERE`. Canceling the
  query, or exceeding 30 seconds, also stops that of the database.
- **Columns.** The types come from the database. Those that SQL Studio does not read, such as a timestamp, a `UUID` or a `NUMERIC` without
  precision, are reported and absent from the queries.

### Change this screen

SQL Studio is a React module in TypeScript, in [`src/main/web`](src/main/web). The rest of the page is in plain JavaScript.
Gradle downloads Node.js, installs the packages of `package-lock.json`, then compiles: `./gradlew :legio-console:installDist`
is enough. Node.js is used only for the build; at run time, the console sends files to the browser.

## Configuration

The console reads the [variables of the core](../docs/reference/configuration.md#configuration), in particular
`LEGIO_CLUSTER_NAME`, `LEGIO_SEEDS` if multicast is blocked, `LEGIO_LITE_MEMBER=false` for a
data member, `LEGIO_BANNER`…

| Variable | Default | Effect |
|---|---|---|
| `LEGIO_CONSOLE_LOG` | `legio-console.log` in the current folder | Log file of the node (appended at the end, all the levels from INFO up) |
| `LEGIO_LOG_COLOR` | `auto` | Colors of the screen: `auto` (terminal, without `NO_COLOR`), `always`, `never` |
| `LEGIO_UPDATE_CHECK` | `true` | Reports a [new version](../docs/reference/configuration.md#new-version-available) of Legio in an interactive terminal |
| `LEGIO_UI_THEME` | `neutre` | Colors, fonts and icon of the `--ui` page. An unknown name stops the console |

The launcher passes `--enable-native-access=ALL-UNNAMED` to the JVM, for the FFM terminal provider of
JLine (otherwise Java displays a warning).

## See also

[Reference](../docs/REFERENCE.md#try-it) · [ARCHITECTURE.md](../docs/ARCHITECTURE.md) · the demos of
[`legio-examples`](../legio-examples/README.md) show the same functions in code (`map`, `files`,
`compute`, `lite`); the console has no demo of its own.

## Commands shared with `legio`

The console and the `legio` command line share these commands. They are described once,
in the README of [`legio-cli`](../legio-cli/README.md). In the console, remove the `legio` prefix.

| To | Commands | Description |
| --- | --- | --- |
| query a map and manage its indexes | `query`, `index` | [Queries and indexes](../legio-cli/README.md#queries-and-indexes) |
| browse and transfer files | `trees`, `ls`, `stat`, `upload`, `download` | [Trees and transfers](../legio-cli/README.md#trees-and-transfers) |
| read the cluster state | `members`, `partitions`, `migrations`, `quorum`, `metrics`, `attribute`, `state` | [Cluster administration](../legio-cli/README.md#cluster-administration) |
| follow the computations and the applications | `task`, `job`, `cron`, `service`, `apps` | [Jobs and applications](../legio-cli/README.md#jobs-and-applications) |
| back up and restore | `backup`, `restore`, `persistence` | [State, backup and restore](../legio-cli/README.md#state-backup-and-restore) |
| run and follow a Dataset job | `dataset` | [Dataset jobs](../legio-cli/README.md#dataset-jobs-and-stage-tracking) |

## Cluster administration

In the panel of the server, **Mettre en maintenance** (Put into maintenance) and **Réintégrer le nœud** (Bring the node back)
work directly between local processes of the same account with the default
settings. With Trusted Nodes, the authority designates the maintenance profile through
`LEGIO_MAINTENANCE_ADMIN`. The deployments with a token keep
`LEGIO_MAINTENANCE_SERVERS` and `LEGIO_TOKEN_FILE` in the console. The [maintenance guide](../docs/guides/maintenance.md)
describes the configuration and the follow-up. When the last check says `READY`,
the **Arrêter** (Stop) and **Redémarrer** (Restart) buttons appear. Each action asks for
confirmation. The restart needs `legio-server --supervise` and keeps
the server in maintenance until it is brought back.

[`doctor [--json]`](../legio-cli/README.md#diagnostics-with-doctor) checks the network, the copies,
the storage, the off-heap memory and the configuration, read-only. The collection lasts at most
five seconds on the node that is already started. The `legio-console` launcher joins the cluster at startup.
In Observatory, find these checks with [**Accueil → Diagnostic** (Home → Diagnosis)](../docs/guides/doctor.md).
To run a diagnosis without adding a member, use `legio doctor` over HTTP.

### Check the links from this member

In the Java console, `network` directly tests each of the other members known as
`ALIVE` or `SUSPECT`, lite members included. To limit the test to one target, pass
its full identifier displayed by `members --json`. The command accepts no free-form
address. In this example, the members `west` and `east` discover each other through `hub`.
To test only the link from `west` to `east`, use `network east`.

```text
legio> network
west@10.1.0.2:5701 local SYNCING copies: 1 partitions [2]
2026-12-23T09:30:01.123Z west@10.1.0.2:5701 -> hub@10.1.0.1:5701 ALIVE REACHABLE
2026-12-23T09:30:01.124Z west@10.1.0.2:5701 -> east@10.2.0.2:5701 ALIVE TIMEOUT
network failed: LegioException: 1 of 2 direct probes failed
```

Here, `west` knows `east` but received no direct response in time. Each line gives
the start time in UTC, the direction of the request, the state known at the start of the diagnosis and the
result. The console sends a single Legio ping per target, without a relay or a retry, with
the secret and TLS if they are configured. Up to 16 requests can be in progress at the same time.

- `REACHABLE` confirms the response of the target. To check the opposite direction, run
  `network west` from the console of `east`.
- `TIMEOUT` means that the `LEGIO_PROBE_TIMEOUT_MS` timeout has expired. `NO_ACK` means
  a response without confirmation. `FAILED` gives the type of error of the request.
- `MEMBER_CHANGED` reports that the target changed or left the local view before the send.

The first line counts the local copies being synchronized and gives up to
16 partitions concerned. A lite member such as `hub` always displays zero local copies.
The exit code is 3 if a test fails, 2 for an invalid target and 0 on success
or when there is no other member to test.

#### Check the return to normal between two networks

1. Run `network` on each of the data members. If both reach `hub` but
   `west → east` and `east → west` fail, check the announced addresses, the routes and the
   TCP ports between the two networks. The common member allows the discovery without relaying the
   requests or the copies of partitions.
2. On `hub`, run `migrations` to identify the partitions and the recipients that are waiting.
   The command queries the data members. An incomplete view can hide transfers.
3. Once the direct link is restored, check `REACHABLE` in both directions.
   A response can arrive before the end of the copies. Wait until `migrations` displays `(none)`
   and `info --json` confirms `"complete":true` and `"redundancy":"SAFE"` on `hub`.

## Dataset jobs and stage tracking

The commands `dataset run`, `jobs`, `status`, `watch` and `outcome` are described with
[`legio`](../legio-cli/README.md#dataset-jobs-and-stage-tracking).

### Find a slow stage

In **Calculs** (Computations), on the **Exécutions** (Runs) tab, open a job and click a stage
of the graph to reach the matching row of the explained plan. The arrows follow the
redistributions. So a join can receive the outputs of two stages. The
**Durée** (Duration) column highlights the longest stage and **Relances** (Retries) reports the tasks that were started again.
To try it on a single node, run `legio-console --ui --data`, type `put cities a Paris`,
`put cities b Paris` then `dataset run cities distinct` and open **Calculs**.

The commands `dataset jobs`, `status` and `watch` display the same measurements. The JSON keeps
the progress fields and adds in particular the following fields for each stage.

| Field | Interpretation |
|---|---|
| `parents`, `explanation` | Identifiers of the upstream stages and text of the plan that ran, numbered as in `explain()`. The descriptions of external sources and the values of the filters stay private. The text is limited to 2,048 characters. |
| `durationMicros` | Time elapsed during the computation rounds of this stage on the coordinator, in microseconds. Parallel tasks overlap. The pauses between rounds are excluded. |
| `shuffleBytes` | Bytes of the blocks written for redistribution by the retained tasks, recomputed outputs included. The blocks read locally count too. |
| `receivedBytes` | Bytes of these blocks that the retained tasks read from another member. |
| `slowest` | Up to three retained tasks, ranked by duration on the executing member, reads and writes included. `P7 + 2 autres` (P7 + 2 others) denotes a group of three partitions. A fragment indicates a split partition. The JSON indexes start at zero. |
| `retries` | Additional launches per task, speculative copies included, even if the first attempt wins in the end. |

In Java, `datasets.jobDiagnostics(id)` returns an `Optional<DatasetDiagnostics>`.
A single call provides the usual progress with `job()` and the measurements of each stage
with `stages().get(stage.id())`. To go through all the jobs, use `datasets.jobDiagnostics()`.
To follow only the progress, use `datasets.job(id)` or `datasets.jobs()`.

The measurements are saved at each end of a round and when the lease is renewed. After a
takeover, the new coordinator starts again from the last saved state. A dash indicates a measurement
that is not available yet, for example for a waiting stage or an old job. The matching measurement
fields are then absent from the JSON.

### Published result

For an action whose Java client enabled publication with `Datasets.on(node).publishing(...)`,
use `dataset outcome <id>`. This command displays the state of the complete action after any
new attempts and the commit of the output. It distinguishes `CANCELLED`,
`FAILED`, `SUCCEEDED` and `EXPIRED`. `status` and `watch` follow the stages of one attempt.
The member of the console, or that of the server in HTTP mode, must be authorized to read
the publication. The command neither loads nor displays the value of the result. After the retention
time and one minute of grace, the identifier becomes unknown.

## Recent logs of the members

Set `LEGIO_MAINTENANCE_SERVERS` on the console to the published URLs of the trusted servers,
separated by commas (HTTPS, or HTTP on the loopback interface). Provide in `LEGIO_TOKEN_FILE`
the operator token configured on these servers with `LEGIO_HTTP_TOKEN_FILE`.

```text
log tail
log tail --level warn
log tail --member 442f0720 partition --once
log tail --history --level warn
log tail --before 1798761600000 --member 442f0720 partition
```

Enter ends the interactive tracking. With `--once` or in non-interactive mode, the command reads only once.
The member prefix must be unique. Every second, each server filters by domain and minimum level,
then returns at most the last 100 matching lines since the previous read
(`GET /cluster/logs/recent`). So a burst can leave gaps. The `~` sign marks a truncated line
(8 KiB maximum). The sort by time depends on the clocks of the members.
The console gives the dates of the oldest ordinary and WARN/ERROR lines available,
as well as the members that are unavailable, without a buffer or without authorized access. The buffer disappears
on restart. This command works without an OTLP collector.

In **Journal → Journaux des membres** (Journal → Member logs) of `legio-console --ui`, choose the minimum level, the member prefix
and the domain. The refresh every three seconds is optional and stops while
the page is hidden. The console uses the same trusted servers and the same token as the CLI.

**Historique des alertes** (Alert history) (`--history`) reads once the last 100 matching lines
per member in `legio-errors.log` and its rotation, if `LEGIO_LOG_DIR` is configured.
To go further back, choose a local date in **Avant** (Before) or pass `--before` in milliseconds
since the Unix epoch (exclusive bound, implies the history). The lines of the same millisecond
as the bound are therefore all excluded. A rotation during the read can leave gaps.

### Optional views in Observatory

The page accepts [trusted local modules](../docs/guides/observatory-views.md) through `LEGIO_OBSERVATORY_VIEWS`. No additional module is enabled by default.

## Docker image

From the root of the repository, with Java 25 and Docker, build the two Community images.

```sh
./gradlew jibDockerBuild
docker run --rm -it -p 127.0.0.1:18080:18080 legio-console:latest
```

Open the page on port 18080 of localhost with the link given in the logs.
To build without Docker, replace `jibDockerBuild` with `jibBuildTar`.
Each module produces its file `build/jib-image.tar`.

Use the same version of `ghcr.io/fg1nc/legio` and of
`ghcr.io/fg1nc/legio-console`. Both images are published for Linux amd64 and
arm64 and start with UID and GID 1000. For the public beta, pin
the `0.11.0` tag on both images.
