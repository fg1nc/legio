<!-- Keep in sync with README.fr.md. -->

# legio-cli

[Français](README.fr.md)

To create an authority, invite a member or remove its access, see
[Trusted Nodes](../docs/guides/trusted-nodes.md) and `legio cluster --help`.
These commands run outside the shell. Administration uses the local registry
of the authority. Only `join` talks to the HTTPS admission service.

The `legio` command queries a [server](../legio-server/README.md) over HTTP, without joining
the cluster. Give a command to run it once, or start `legio` to open a shell.
The [`legio-console`](../legio-console/README.md) launcher joins the cluster and runs the same
commands on its own node.

The `io.fginc.legio.cli` module contains the shared commands. It depends on
[`legio-nuntius`](../legio-nuntius/README.md) for HTTP, on Gson for the JSON diagnostics,
on [`legio-render`](../legio-render/README.md) at run time for the output,
on Picocli for the arguments and on JLine for the terminal. The JLine jar
provides the GraalVM metadata of its terminal providers. The module is published with
`legio-console` so that applications can resolve this dependency. To use the
command alone, install the script or the native binary below.

## Install

```bash
./gradlew devInstall                    # JVM: links build/install/legio/bin/legio into ~/.local/bin
./gradlew :legio-cli:installDist        # JVM only: legio-cli/build/install/legio/bin/legio
```

For the native binary, you need a GraalVM that has `native-image` (25 or later). Gradle runs on
any JDK 25+, and only `GRAALVM_HOME` points to the GraalVM. To install it with
[sdkman](https://sdkman.io) without making it the default JDK:

```bash
sdk list java | grep -i graalce          # available GraalVM CE versions
sdk install java 25.2.4-graalce          # a 25.x or later; answer n to "set as default"
export GRAALVM_HOME=~/.sdkman/candidates/java/25.2.4-graalce   # in ~/.zshrc to keep it
```

Then (about 1 min 20 s, 2 GB of memory):

```bash
./gradlew devInstall -Pnative           # compiles the native binary and links it as the legio command,
                                        # and legio-server and legio-console with their own Java
./gradlew :legio-cli:nativeCompile      # or only compiles: legio-cli/build/native/nativeCompile/legio
```

Without `-Pnative`, `devInstall` puts the JVM scripts back. On Linux, `native-image` also needs a
C compiler (`gcc`, packages `build-essential` and `zlib1g-dev` on Debian/Ubuntu); on macOS,
it needs the Xcode command line tools (`xcode-select --install`).

Without `GRAALVM_HOME`, the plugin takes the `native-image` of `JAVA_HOME`. The ordinary build
(`./gradlew build`) never runs `native-image` and needs no GraalVM. The binary targets
any machine of its architecture (`-march=compatibility`); it compiles only for the platform
where it is built. The GitHub releases include `legio-<version>-<os>-<arch>[.exe]` for macOS
arm64, Linux x64 and arm64, and Windows x64.

## Shell

Run `legio` or `legio shell`. To reach another node, use for example
`legio --server http://localhost:8081 shell`. The server and the token are set at launch.

```text
legio> use cities
legio:cities> put FR Paris
legio:cities> put US "New York"
legio:cities> put countries FR France
legio:cities> get FR
Paris
legio:cities> get countries FR
France
legio:cities> quit
```

- Without a selection, name the map in each `put`, `get` or `del`. After `use`, an explicit map
  applies to that command only. Put values of several words in double quotes.
- Tab completes the commands and the names of the readable maps that the server returns. Start with
  a quote for a name that contains spaces. You can type a new map directly.
- The arrow keys and Ctrl-R go through the history shared in `~/.legio_history`. Lines that contain
  `--token` are left out. Values typed in `put` can appear in it. On POSIX, JLine creates this
  file with the permissions `0600`. If the group or others can access the file, or if the
  path is a symbolic link, the session history stays in memory and a warning
  says so once on standard error (`History not saved: ~/.legio_history is readable or
  writable by others (chmod 600 to save it again).`). The existing file and its permissions do not
  change.
- `help` lists the commands and `help get` gives the syntax of `get`. Ctrl-C clears the line.
  Ctrl-D, `exit` or `quit` ends the session.
- With redirected input, the commands follow each other without a prompt or history. Errors
  do not stop the reading. The last non-empty command sets the exit code, including
  `quit`, which returns 0. The `put … -` shortcut is reserved for one-shot mode.

```bash
printf 'use cities\nput FR Paris\nget FR\n' | legio shell
```

## Distributed structures

These commands always use the name you give, even after `use`. They accept `--json`
and run the same way on the embedded member and over HTTP.

```bash
legio counter add ventes 8
legio counter add ventes -2       # 6
legio counter get ventes
legio set add tags blue
legio set list tags --json        # ["blue"]
legio set remove tags blue
legio queue offer jobs "batch 42" # true
legio queue peek jobs             # batch 42
legio queue size jobs             # 1
legio queue poll jobs --wait 5    # removes batch 42, waits at most 5 s if needed
legio topic publish actu "open" --capacity 128
legio id
```

| Command | Result |
|---|---|
| `counter add <name> <delta>`, `counter get <name>` | New value after adding a signed 64-bit integer, or current local value |
| `set add <name> <text>`, `set remove <name> <text>` | `true` if the local set changed |
| `set list <name>` | Sorted items, one per line or as a JSON array |
| `queue offer <name> <text>` | `true` if the item enters the queue, `false` if the queue is full |
| `queue peek <name>`, `queue poll <name> [--wait <seconds>]` | First item, kept by `peek` and removed by `poll`. Wait of 0 to 300 seconds, zero by default |
| `queue size <name>` | Number of items |
| `topic publish <name> <text>` | Number of the message, starting from zero |
| `id` | Sortable identifier, strictly increasing on one member |

Use the queues, sets and topics of the console for strings only.
The counter and the set converge between members after a network partition. The capacity of the queue
(2147483647 by default, like `Legio.queue(name)`) or of the topic (128) is set at the first access,
even if that access only reads the queue. To change it at creation, add `--capacity 32`
to each command on that structure. The core refuses a different capacity.
Each modification transfers the whole content. Use small volumes.

On an empty queue, `peek` and `poll` return code 1, with empty output or `null` in JSON.
An empty string in the queue gives code 0. The network delay adds to that of `poll`.
If the connection drops during a write or a removal, the operation may have succeeded.
The server requires the `rw` right for `poll`, `offer`, modifications and publishing.
For the details, see the [HTTP routes](../legio-server/README.md#distributed-structures).

## Live events

Start listening in one terminal and write from another. Ctrl-C stops listening.
In the interactive shell, you get back the prompt and the map selection.

```bash
legio watch cities FR --json
# In another terminal
legio put cities FR Paris
legio put cities FR Lyon
legio del cities FR
```

```json
{"type":"ADDED","key":"FR","oldValue":null,"newValue":"Paris"}
{"type":"UPDATED","key":"FR","oldValue":"Paris","newValue":"Lyon"}
{"type":"REMOVED","key":"FR","oldValue":"Lyon","newValue":null}
```

- `watch <map> [key]` follows the future changes of a partitioned map, including expirations
  and evictions. After `use cities`, `watch` alone follows the whole map. With one argument, that argument
  is always a map. Keys and values must be strings.
- `subscribe <topic> [--capacity N]` reads the messages still available, then the next ones.
  Try `legio subscribe actu` and `legio topic publish actu "open"`. Use the capacity
  of the topic (128 by default). Each new command starts again at the oldest retained message.
- `--json` produces one object per line. Message number 0 gives for example
  `{"type":"MESSAGE","sequence":0,"message":"open"}`. Line breaks are escaped.

During one command, the HTTP client reconnects after a disconnection. A topic resumes at the next message. If
messages were overwritten, `EventsLost` says how many, then the reading continues. For a map, each reconnection
reports a possible loss because the events cannot be replayed. Read the key again with `get` or the map with `list`
to refresh your state. The value -1 means an unknown partition or number. See the [SSE
protocol](../legio-server/README.md#live-events).

## One-shot mode

```bash
export LEGIO_SERVER=http://192.168.0.10:8080
legio put cities FR Paris
legio get cities FR                     # Paris
echo Zürich | legio put cities CH -     # value read from standard input
legio del cities FR
legio info                              # cluster state as a table; --json for the JSON of /info
legio apps                              # deployed applications; --json for JSON
legio undeploy billing-v1               # removes an application (code 1 if unknown)
legio backup nightly                    # backs up the persistent maps under LEGIO_BACKUP_DIR of the server
legio restore nightly                   # restores this backup
legio get cities XX || echo "missing ($?)"
```

| Command | Effect | Standard output |
|---|---|---|
| `put <map> <key> <value>` | writes the value; `-` reads it from standard input | nothing |
| `get <map> <key>` | reads the value | the value and a line break |
| `del <map> <key>` | deletes the entry | nothing |
| `info [--json]` | cluster state (`GET /info`, operator token if authentication is on) | text table, or JSON |
| `apps [--json]` | deployed applications (`GET /applications`, operator token if authentication is on) | `ID CLASSES BYTES DEPLOYED` table, nothing without an application; or JSON |
| `undeploy <id>` | removes an application (`DELETE /applications/<id>`, operator token) | nothing |
| `backup [name]` | backs up the persistent maps under `LEGIO_BACKUP_DIR` of the queried server (`POST /cluster/persistence/backup`, operator token); default name `backup-<UTC time>` | summary, or JSON with `--json` |
| `restore <name>` | restores a backup from this directory (`POST /cluster/persistence/restore`, operator token) | summary, or JSON with `--json` |
| `help`, `-h`, `--help` | help | the help |
| `--version`, `-V` | edition, version, build date, JVM or native executable, system | `legio <version>`, then the banner |

`legio help put` or `legio put --help` lists the arguments and the options of a command.

Options go before or after the command; `--option value` or `--option=value`. `--` ends the
options: `legio put m k -- -5` writes `-5`. Only the result goes to standard output; an error
is a `legio: …` line on standard error.

**Values.** UTF-8 text, whatever the locale. `get` adds a final line break (like
the HTTP API); `put -` reads standard input to the end and removes a single final line break
(`\n` or `\r\n`). So `echo Paris | legio put m k -` writes `Paris`, and `legio get a k | legio put b
k -` copies a value as is, including its final line break. To write a value that ends with
a line break from standard input, add a second one.

When the output goes to a terminal, the control characters of the values are shown in
visible form, for example `\u001b` for Escape: in `get` (line breaks included), and also in `list`,
`keys`, `query`, `queue poll` and `peek`, `set list`, `cat`, `watch` and `subscribe` (line breaks
and tabs kept). So a stored value cannot move the cursor, rename the
window or write to the clipboard. This protection also applies if the input is redirected.
Output to a file or a pipe keeps the original text.

## Maps

The same commands work over HTTP and on an embedded member. In this example,
the second insertion leaves the initial value in place. The replacement that follows succeeds.

```bash
legio put cities FR Paris --ttl 60 --consistency ONE
legio putIfAbsent cities FR Lyon          # false
legio replace cities FR Lyon              # true
legio contains cities FR                  # true
legio size cities
legio keys cities fr --limit 20 --offset 0
legio list cities --json
legio maps
legio stats cities --json
legio put cities FR Tours --replicated
legio get cities FR --replicated          # Tours
legio get cities FR                       # Lyon
```

- After `use cities`, you can type `stats`, `size`, `list`, `keys`, `contains FR` or `replace FR Lille`.
  To filter `keys` or `list`, give the name then the pattern, even after `use`. A single
  argument is always the map. The pattern is a substring of the key, case-insensitive.
- Pages are sorted by key and start at `--offset 0`. The default limit is 50,
  and you can set it from 1 to 500. Each page rereads the whole map. If the map changes between two
  calls, a key can be missing or appear again. Partitioned maps show a description
  of the objects and flag the encrypted values. Use strings for the operations by key.
- `maps` gives the statistics of the visible partitioned maps that the cluster knows.
  An empty map can be absent from it. `stats` details the counters added up over the members.
- `put --ttl` takes a whole number of seconds from 0 to 2147483647. Zero turns
  expiration off. Without the option, the duration of the map applies, including for `replace`.
  `putIfAbsent` inserts if the key is absent, `replace` writes if it is present.
  Each one prints `true` if the write took place and `false` otherwise, with code 0 in both cases.
- `--consistency ONE|QUORUM|ALL|AVAILABLE` applies to a single command among `put`, `get`, `del`,
  `contains`, `putIfAbsent` and `replace`. After a replication error, check the state
  before you retry, because some copies may already have accepted the write.
- `--replicated` targets the local copy of a replicated map, separate from the partitioned map
  of the same name. Propagation is asynchronous. Use strings and the commands
  `put`, `get`, `del`, `contains`, `size`, `keys`, `list` or `clear`, without a duration or a consistency level.
- **`clear cities` deletes all the entries** of the named map. Over HTTP with
  authentication, only the operator can do it. The `__legio` prefix is reserved.
- `--json` produces one document per command. For pages, `matched`, `offset` and `limit`
  come with `keys` or `entries`. For `get`, the value is a JSON string. `put`, `del`
  and `clear` return `true` on success. An absent key for `get` or `del` gives
  `null` and code 1.

## Exit codes

| Code | Meaning |
|---|---|
| `0` | done |
| `1` | absent key (`get`, `del`) or unknown application (`undeploy`); empty output by default |
| `2` | invalid command line, or standard input that is unreadable or not UTF-8; the server is not contacted |
| `3` | unreachable server, server error or incomplete diagnostic, apart from a refused token |
| `4` | token refused: absent or unknown (401), or without the right (403) |
| `5` | `doctor` finished its checks and found at least one anomaly |
| `6` | `job result`: the computation failed or was canceled and has no result; its error goes to standard error |
| `7` | `workflow check` and `workflow submit`: the file or a value must be corrected; nothing is started |

## Configuration

| Option | Variable | Default | Role |
|---|---|---|---|
| `--server <url>` | `LEGIO_SERVER` | `http://localhost:8080` | HTTP API of a node, `http://` or `https://` |
| `--token-file <file>` | `LEGIO_TOKEN`, otherwise the file `LEGIO_TOKEN_FILE` | none | file of the token sent as `Authorization: Bearer`. To another machine over `http://`, the CLI warns that the token travels in clear text: use HTTPS |
| `--token <token>` | | | the token itself, visible to other users (`ps`): prefer `--token-file` or the variables |

The option wins over the variable; an empty variable counts as absent. Nuntius timeouts:
5 s to connect, 30 s per request, 2 s for completion. Over HTTPS, the server certificate must be recognized by the
authorities of the JDK (or of the native binary, which embeds those of the GraalVM that built it).

## See also

[Reference](../docs/REFERENCE.md#command-line) · [`legio-nuntius`](../legio-nuntius/README.md) ·
[`legio-server`](../legio-server/README.md) (HTTP API, tokens and rights)

## Queries and indexes

```sh
legio query cities "this='Paris' or __key=DE" --select __key,this --json
legio query orders "cost>=5 and town.id='Paris'" --aggregate sum:cost --group-by town.id
legio query orders "*" --aggregate count
legio index add orders cost sorted
legio index list orders
legio index drop orders cost
```

In the shell, `use orders` lets you omit the map for `query`. The comparisons
`=`, `!=`, `<`, `<=`, `>`, `>=` accept numbers, booleans and strings (single quotes for
spaces or numeric strings). A decimal literal (`1.10`) keeps its exact value: it
matches a `BigDecimal("1.10")`, and `9007199254740993.0` matches only the `long` 9007199254740993. Against
a `double` (or a `float`, widened to `double`), it is first rounded to the nearest `double`, like
`Double.parseDouble`: `amount=0.1` finds the `double` 0.1, and `this<0.3` excludes the `double` 0.3, like
`==` and `<` in Java. A `long` is still compared exactly, even with a `double`. `and` takes precedence
over `or`, without parentheses, 32 conditions maximum.
`__key` and `this` are the key and the value. Paths go through the keys of a Map and the components
of records. The classes must be available on the nodes. A JSON string stays text.
The projection takes place on the node that receives the entries, in memory. Complex objects are rendered with
`toString`. For large volumes, prefer the distributed aggregations `count`, `sum:field` (double),
`avg:field`, `min:field`, `max:field`. Without an aggregate, `--group-by` counts per group.

The operator can add a `hash` (default) or `sorted` index, or remove it. These changes affect
the data members present and the contacted node. Repeat them after an arrival, a restart or a partial failure.
The list is local. The nested paths of the console use data indexes that are separate from the
Java indexes, which also accept methods. The Java indexes are shown with the prefix
`java:`. Use this prefix again to remove them, for example `index drop orders java:cost`.

## Trees and transfers

```sh
legio upload ./rapport.pdf 2026/rapport.pdf --tree docs
legio download 2026/rapport.pdf ./copie.pdf --tree docs
legio trees --json
```

Spaces in the path are part of the name, even at the start or at the end. Put the path in
quotes to keep them, for example `legio download "rapport " ./copie --tree docs`.

In the shell, `use files docs` selects the tree independently of the map.
`--tree` takes precedence for one command. By default, `LEGIO_FILE_TREE` is `demo`.
`ls [dir]`, `stat path`, `cat path` (64 KiB), `mkdir dir`, `mv source target` and
`rm path` also accept `--json`. Files are streamed. If the connection drops,
start again from the beginning. A download goes through a temporary file next to its destination,
which replaces the destination only once it is complete, with an atomic move when the system
allows it. Over HTTP, the size received is compared with `Content-Length`. If an older server does not
send it, the download is refused: update the server before the client.
The upload uses Legio's all-or-nothing write. Over HTTP, use the operator token.
In the web page, use the file picker for local transfers.

## Cluster administration

To [drain a server](../docs/guides/maintenance.md), target its URL with
`--server` and give the operator token with `--token-file`. Read the UUID and
the generation with `legio maintenance status`. To [simulate the removal](../docs/guides/maintenance-simulation.md)
without interrupting the writes, run `legio maintenance preview <uuid> <generation>`.
To drain the server, run `legio maintenance start <uuid> <generation>`.
Once ready, it can restart with [another Java memory size](../docs/guides/maintenance.md#change-the-java-heap):
`legio maintenance restart <uuid> <generation> --heap=8g`.
Once it is `READY`, choose between `stop`, `restart` with supervision, or `resume`
with the same arguments. After a restart, use the new generation for `resume`.

`members` shows the roles and the attributes, `partitions` the primaries and their copies,
`migrations` the transfers, `quorum` the policies and their availability. `info` brings them together.
`metrics` gives the Prometheus metrics of the contacted node. Add `--json` for scripts.
As in `info --json`, `offHeap` is `null` if the member stores no off-heap map.
Otherwise, this object exposes `usedBytes`, `reservedBytes` and `maxBytes` in bytes. Without a configured limit,
`maxBytes` is `null`.

`attribute set zone west` publishes on the contacted member, `attribute get zone` reads its value.
Attributes are public and volatile. Never put a secret in them. The names `legio.*`
and `http.url` are reserved. `state` reads the policy. `state FROZEN` suspends the migrations,
`state PASSIVE` also suspends the writes, `state ACTIVE` restores normal operation.
The broadcast is asynchronous. Check the convergence before maintenance.

### Diagnostics with doctor

```sh
legio doctor
legio --server https://node.example.org doctor --json
./gradlew demo -Pdemo=doctor  # one copy is missing, then a second node receives it
```

`legio doctor` makes two reads in parallel with a total timeout of five seconds for
the collection. It needs an operator token if authentication is on. Use `LEGIO_TOKEN_FILE`.
The report leaves out the names of the cluster and of the maps, the member attributes, the URLs,
the tokens and the content of the server errors.

| Check | What the command verifies |
|---|---|
| `network` | Node ready, number of alive and suspect members in its local view |
| `copies` | Requested redundancy, partitions and file blocks at risk, no data member |
| `storage` | Bytes of the local copies, recovery phase and lost persistent partitions on the node |
| `memory` | Off-heap memory of the maps of each member. Alert as soon as the entries use 90% of the limit of a member. Without a limit, the consumption counts in the total without triggering this alert |
| `configuration` | Missing quorums, degraded placement and partially declared topology |

The copies and the memory come from `GET /info`. If some members do not answer,
these two checks stay unavailable. The three others use `GET /cluster/metrics?format=json`.
The two views can change between the reads. The diagnostic does not measure the links
between all the pairs of members, the JVM heap or the free disk space.

In a script, read the exit code and the `status` field of the document produced on standard
output with `--json`. The `checks` object contains the five checks, each with its own
`status` (`OK`, `DEGRADED` or `UNAVAILABLE`) and a `message` meant for people to read.

- `0` / `OK` means that all the checks succeeded.
- `5` / `DEGRADED` means a complete collection with at least one anomaly.
- `3` / `INCOMPLETE` means that information is missing, invalid or late. An HTTP 401 or 403
  refusal gives `4` / `INCOMPLETE`. Even in these two cases, look for example at
  `checks.copies.status` to find the anomalies detected by the available checks.
- `2` reports a usage error before the collection, without a report.

## Jobs and applications

```sh
legio apps deploy ./tools.jar tools-v1
legio apps list
legio task tools-v1 tools.Report all
legio task tools-v1 tools.Report key orders A
legio job submit nightly tools-v1 tools.Report
legio job status nightly --json
legio cron add noon "0 12 * * *" tools-v1 tools.Report
legio cron list
legio jobs
legio job remove noon
legio apps remove tools-v1
```

Each task is a public class of the JAR that implements `Mandatum` with a public no-argument
constructor. The file name without its extension is the default identifier. Only the classes
are loaded (16 MiB uncompressed, 4,096 entries maximum). An existing application does not change.
Deploy only JARs you trust: the code runs with the rights of the process.
Over HTTP, configure an explicit operator token for submissions and deployments.

The `member <uuid>` target names a data member. Read the full UUID with `members --json`.
The immediate results of tasks are converted to text, including in the JSON envelope.
Schedules are in UTC. `service start <id> <app> <class>` runs the task again each time it returns,
`service list` lists the services. `job remove <id>` also removes recurring tasks and
services. Interruption is cooperative. Stop the registrations before you remove the JAR.
All these commands accept `--json`.

### Find a computation again from another member

```sh
legio job detach cloture-42 tools-v1 tools.Report read=matin control=exploitation retain-ms=21600000 --json
legio --server "$LEGIO_MORNING_URL" job status cloture-42 --json
legio --server "$LEGIO_MORNING_URL" job result cloture-42 --json
```

The receipt confirms that the client can leave. `read` and `control` accept
member identifiers separated by commas. The three options are optional.
Read the result after `SUCCEEDED`. It can expire between two reads.
For a `FAILED` or `CANCELLED` computation, `job result` writes its error and exits with code 6.
If a response is lost, repeat the `detach` command exactly as it was.
`job cancel <id>` tries to stop the computation and reserves its identifier.
`job remove <id>` releases the identifier and allows a new run.
See [the shared contract](../legio-api/README.md#detached-computation).

### Start a durable batch

A durable batch applies a class of your JAR to each index of a range. It survives the shutdown of
all the servers. You have no Java application to write or to keep open, apart from the computation class.

```sh
legio batch freeze positions as=positions/2026-12-24
legio batch submit cloture-42 exemple.Scenario 0 100000 resultats-42 \
  jar=./calcul.jar jar=./taux.jar param.graine=42 source=positions/2026-12-24
legio batch status cloture-42
legio batch result cloture-42
legio batch remove cloture-42
```

`batch freeze` copies the `positions` map under a permanent name. Stop its writes during the
copy. Repeating the command returns the same copy. If the map has changed since, the name is refused.

`batch submit` sends the JARs, then the request. The indexes go from 0 inclusive to 100,000 exclusive and the
results arrive in the persistent map `resultats-42`, empty and reserved for this batch.

| Option | Default | Role |
|---|---|---|
| `jar=<file>` | required | The JAR of the application, then one `jar=` per dependency, without Legio |
| `param.<name>=<text>` | none | Value of a component of the class |
| `source=<copy>` | none | A copy made by `batch freeze`, read under the name of its original map. Repeatable |
| `read=B,C` and `control=A` | the contacted server | Members allowed to read or control the batch |
| `retain-ms=<duration>` | 24 hours | Retention of the result after the end |
| `packets=n` | 4 | Packets in progress at the same time |
| `bytes=n` | 4,000,000 | Bytes reserved for these packets |
| `packet-bytes=n` | 500,000 | Maximum size of a response |

The class is a `record` whose components are the parameters. See
[how to write it and how to configure the servers](../legio-batch/README.md#run-without-a-java-application).

**If the whole cluster stops**, you only need to restart the servers: the computation continues on its own after the
last validated segment. If the response to `batch submit` is lost, run the same command again. The original receipt
comes back with `already accepted`. A different command under the same identifier is refused.

After [`legio restore`](#state-backup-and-restore) on blank machines, run the command of
each unfinished batch again. It resumes at the last segment of the backup. Stop the old cluster first.

`batch status` shows what is saved on disk and [what a stop would
cost](../legio-batch/README.md#follow-a-batch-and-measure-the-risk). `batch result` and `batch remove` are the
same commands as `job result` and `job remove`. Send them to the server that accepted the batch, or to a member
named in `read` or `control`. `batch freeze` and `batch submit` require the operator token. All of them accept
`--json`.

### Run a workflow described in a file

```sh
legio workflow check ventes.yaml day=2026-12-31
legio workflow submit ventes.yaml day=2026-12-31
legio workflow status ventes-2026-12-31
```

The file is read on your machine, then checked and started by the server. After its name come the values of its
parameters, as `name=value`. If there are mistakes, the command gives them all, one per line, with code 7:

```
legio: line 20, step 'grosses': in 'montnat > ${seuil}', unknown column 'montnat': did you mean 'montant'?
```

`submit` returns as soon as the cluster has taken charge of the workflow. Running the same command again returns the
same receipt, with `already accepted`, without doing the computation again. You need the operator token or the
`workflow` right. The three commands accept `--json`.

See [how to write the file and prepare the servers](../docs/guides/workflow-files.md).

## State, backup and restore

```sh
legio persistence
legio backup nightly --json
legio restore nightly
```

`persistence` shows the recovery phase, the expected members, the losses and the journal of the contacted node. The
three commands accept `--json`. Backup and restore scripts that read the implicit JSON must add this option. The
name is relative to `LEGIO_BACKUP_DIR` on that node. Use an empty directory for each backup. Without a name,
`backup` chooses one in UTC. Only the persistent maps are included. The restore merges the versions. A more recent
deletion stays effective as long as its tombstone is kept (`tombstoneTtl`, 10 min by default). Over HTTP, use the
operator token.

## Dataset jobs and stage tracking

```sh
legio dataset run cities count --json
legio dataset run cities distinct
legio dataset jobs
legio dataset status <id> --json
legio dataset watch <id>
legio dataset outcome <id> --json
```

`run` starts a real distributed computation on an unencrypted partitioned map, waits for the end and prints the job
identifier and the number of values. `distinct` counts the distinct values with a shuffle. Concurrent writes can be
taken into account. During the computation, use `dataset jobs` in another session to find the identifier, then
`dataset watch` to see the tasks of each stage every second. Ctrl-C interrupts the tracking. `status` reads the
state once. Finished jobs stay visible for about ten minutes. With `--json`, the tracking writes one document per
line. The data and the actions are those of Legio: there is no Java code to send. `outcome` reads the [published
result](../legio-console/README.md#published-result) of a job, and `status --json` gives the fields that help you
[spot a slow stage](../legio-console/README.md#find-a-slow-stage).
