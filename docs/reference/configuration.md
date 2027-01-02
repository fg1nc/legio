[Legio guides](../README.md) / [Reference](../REFERENCE.md) · [Français](configuration.fr.md)

<!-- Keep in sync with configuration.fr.md. -->

# Configuration

Everything has a default value. `legio-server` and `legio-console` accept every member setting as an
option named after its variable: `LEGIO_PUBLIC_ADDRESS` becomes `--public-address`. The option
wins over the variable, which wins over the default value.

```bash
legio-server --seeds=198.51.100.20:5701 --public-address=203.0.113.10 --cluster-secret-file=cluster.secret
legio-console --cluster-name=demo --lite-member members   # options first, then the command
legio-server --help        # the common options; --help-all shows them all
legio-server --version     # edition, version, build date, JVM or native; same for legio-console and legio
```

- A boolean is written `--insecure` or `--multicast=false`. An unknown option, a repeated one or one
  without a value stops the launch before the member starts.
- Do not type a secret in the command, where the other users of the machine can see it: give its
  file (`--cluster-secret-file`, `--tls-keystore-password-file`, `--http-token-file`…). An encryption
  key is written `--key-file <id>=<file>`, once per key.

Environment variables read by `LegioNode.start()`; a boolean
variable is `true` or `false` (case ignored), and any other value (`1`, `yes`, `on`…), like an
unreadable number or an impossible setting (zero delay, multicast port outside 1–65535, group that
is not a multicast address), makes the node refuse to start and name the variable:

| Variable | Default | Purpose |
|---|---|---|
| `LEGIO_CLUSTER_NAME` | `legio` | Only nodes with the same name form a cluster |
| `LEGIO_PORT` | `5701` | First port tried (+1 if taken, up to +100) |
| `LEGIO_PUBLIC_ADDRESS` | detected; `127.0.0.1` if the node listens on the loopback interface | ASCII host name or IP address announced to the other nodes, without a port, 253 characters at most. IPv6 accepts brackets and the zone identifier |
| `LEGIO_BIND_ADDRESS` | `127.0.0.1` without a secret or TLS, otherwise `0.0.0.0` | Listening address of the TCP transport; `LEGIO_PUBLIC_ADDRESS` remains the announced address. Without a secret or TLS, an address outside the loopback interface makes the node refuse to start (see [Security](security.md#security)) |
| `LEGIO_INSECURE` | `false` | `true`: a node without a secret or TLS can listen, announce itself and look for its seeds outside the loopback interface. **Any host that reaches the cluster port can then join the cluster, read and modify the maps and run code on the node.** Warning at startup. Only `true` or `false` |
| `LEGIO_SEEDS` | none | `hôte[:port]` separated by commas; turns multicast off, except with `LEGIO_MULTICAST=true` |
| `LEGIO_MULTICAST` | `true` without seeds | Multicast discovery |
| `LEGIO_MULTICAST_GROUP` | `239.255.76.73` | Group of the multicast discovery; no effect if multicast is off; the same on all nodes |
| `LEGIO_MULTICAST_PORT` | `54327` | UDP port of the multicast discovery; no effect if multicast is off; the same on all nodes |
| `LEGIO_BACKUP_COUNT` | `1` | Backup copies of each entry |
| `LEGIO_PARTITION_COUNT` | `271` | Identical on all nodes |
| `LEGIO_LITE_MEMBER` | `true` for `legio-console`, `false` elsewhere | `true`: “lite” member, stores no data |
| `LEGIO_CP_MEMBERS` | `0` | CP members of the [CP mode](cluster.md#cp-mode-raft): 0 (off) or at least 3, preferably odd; the same on all members |
| `LEGIO_CP_VOTERS` | none | Fixed CP voters, instead of `LEGIO_CP_MEMBERS`: at least three `LEGIO_NODE_ID` separated by commas (`legio-0,legio-1,legio-2`), the same list on all members. On `legio-server`, also allows [batches to resume](../../legio-batch/README.md#resume-a-batch-on-another-coordinator) |
| `LEGIO_CP_SESSION_TTL_MS` | `30000` | Lifetime of a member’s CP session after its last sign of life; when it ends, its CP locks and permits are released |
| `LEGIO_CP_SNAPSHOT_ENTRIES` | `10000` | Applied Raft entry threshold for a [snapshot](cluster.md#cp-mode-raft). The byte threshold can trigger one earlier |
| `LEGIO_ZONE`, `LEGIO_RACK`, `LEGIO_HOST` | none | Where the node runs: zone, rack, machine. The copies of a partition go to different hosts, then racks and zones (see [Topology](cluster.md#topology)); taken into account when all data members declare one |
| `LEGIO_PROBE_INTERVAL_MS` | `1000` | Probe period: each node pings one member per period |
| `LEGIO_PROBE_TIMEOUT_MS` | `500` | Wait for a reply to the ping before asking others; shorter than the period |
| `LEGIO_INDIRECT_PROBES` | `3` | Members that ping on behalf of a node that got no direct reply |
| `LEGIO_SUSPICION_TIMEOUT_MS` | `5000` | Time given to a suspected member to show it is alive before it is declared dead |
| `LEGIO_ANTI_ENTROPY_INTERVAL_MS` | `30000` | Pause between two rounds of partition repair in milliseconds, `0` disables the task |
| `LEGIO_SYNC_INTERVAL_MS` | `5000` | Full exchange of the member lists; time to find each other again after a network partition |
| `LEGIO_COMPUTE_POLICY` | none | On `legio-server`, [share compute slots between applications](../guides/compute.md#share-the-slots-between-applications). Format: `grantsPerBoost;application:priority:slots:member[,member]...` |
| `LEGIO_TASK_CONCURRENCY` | number of processors | Tasks of the `ClusterExecutor` run at the same time on this node |
| `LEGIO_JOB_RETENTION_MS` | `0` | How long a finished job stays registered, from one minute to 3,650 days in milliseconds: `604800000` for 7 days. `0`: until `remove`. Same value on every data member (see [Removing finished jobs](compute.md#removing-finished-jobs)) |
| `LEGIO_BANNER` | `true` | ASCII banner at startup (edition, version, build date, cluster, member; in the node’s log; `legio-console` also shows it on the screen) |
| `LEGIO_LOG_COLOR` | `auto` | `never`: logs of `legio-server` and of the demos without colors (the Docker image sets it). Banner and console screen: `auto` (terminal only, without `NO_COLOR`), `always`, `never` |
| `LEGIO_JAVA_SERIALIZATION` | `true` | `false`: refuses Java serialization of values (see [Serializers](serialization.md#serializers)) |
| `LEGIO_JAVA_SERIALIZATION_ALLOW` | none | Classes accepted by Java deserialization in addition to the JDK (`java.base`), Legio, the deployed applications and the registered types, separated by commas: `com.acme.Order`, `com.acme.*` (the package), `com.acme.**` (and its subpackages), `com.acme.Order*`. The same list on all nodes (see [Security](security.md#security)) |
| `LEGIO_PROTOCOL_VERSION` | 2 | Format of the TCP frames between members. 2 negotiates with 1 or 2. 1 forces the previous format. It does not let two versions of Legio mix: [they refuse each other](../guides/upgrade.md). Custom SPI transports handle their own format. |
| `LEGIO_BASELINE_DELAY_MS` | 0 | Reservation time after a departure or a failure. Avoids moving the data of a killed node that its supervisor restarts right away. Use the same delay and a stable identity per node. The absent UUIDs appear in `info().reservedMembers()`, `/info` and the console. |
| `LEGIO_DATA_DIR` | `~/.legio/<cluster>/node-<n>` | Folder where the node keeps its identity (`node.id`), locked while it runs. By default, the first free `node-<n>`: several nodes on one machine each have their own |
| `LEGIO_NODE_ID` | none | Fixed identifier of the node, for example a StatefulSet pod name. From 1 to 253 characters among ASCII letters, digits and `.`, `_`, `-`. Nothing is written to disk. Two nodes must never share an identifier |
| `LEGIO_PERSIST_IDENTITY` | `true` | `false`: new identifier at each start, nothing on disk (tests); a restarted process is then a new member |
| `LEGIO_PERSISTENT_MAPS` | none | Maps kept on disk from one restart to the next, names or `*` patterns separated by commas (`orders,audit-*`); see [Persistent maps](maps.md#persistent-maps) |
| `LEGIO_OFFHEAP_MAPS` | none | Maps kept outside the Java heap, in native memory, names or `*` patterns separated by commas (`sessions,cache-*`); requires the `legio-offheap` module; see [Off-heap storage](maps.md#off-heap-storage) |
| `LEGIO_OFFHEAP_MAX_BYTES` | **no limit** | Maximum native memory of these maps per member, primary and backup copies (`2g`, `512m`…). Outside the heap: plan for it next to `-Xmx` and the container limit. Without a limit, maps that grow get the process killed by the system (OOM): set it |
| `LEGIO_PERSISTENCE_DIR` | `<data dir>/maps` | Folder of the journals and snapshots of the persistent maps, locked while the node runs; required with `LEGIO_NODE_ID` or `LEGIO_PERSIST_IDENTITY=false` without `LEGIO_DATA_DIR` |
| `LEGIO_PERSISTENCE_SYNC` | `interval` | `always`: a write returns once it is on disk (`fsync`); `interval`: the system receives it right away, `fsync` every `LEGIO_PERSISTENCE_SYNC_INTERVAL_MS`; `none`: never any `fsync` |
| `LEGIO_PERSISTENCE_SYNC_INTERVAL_MS` | `100` | Period of the `fsync` calls in `interval` mode |
| `LEGIO_PERSISTENCE_RECOVERY_TIMEOUT_MS` | `300000` | Wait for the data members when the whole cluster restarts; after that, the partitions without a copy wait for an operator’s approval (see [Persistent maps](maps.md#persistent-maps)) |
| `LEGIO_PERSISTENCE_LOG_BYTES` | `8m` | Journal bytes of a partition beyond which a snapshot replaces it |
| `LEGIO_MAX_MESSAGE_BYTES` | `64m` | Maximum size of a message between members, from `16m` to `1g`, the same on all nodes. Copies, batches, events, queries and shuffles travel in chunks; a map entry is limited to a little less than half of it, a task, its result and a CP command to a little less than all of it |
| `LEGIO_SHUFFLE_MEMORY` | `64m` | Shuffle outputs kept in memory before they go to disk |
| `LEGIO_SHUFFLE_DIR` | temporary directory | Folder of the shuffle outputs that went to disk |
| `LEGIO_DATASET_ADAPTIVE` | `true` | Adapts the stages of a Dataset job to the size of their shuffles |
| `LEGIO_DATASET_TARGET_PARTITION_BYTES` | `64m` | Bytes of small partitions grouped into one task |
| `LEGIO_DATASET_SKEW_FACTOR`, `LEGIO_DATASET_SKEW_MIN_BYTES` | `5`, `64m` | A partition is split beyond this multiple of the median size and beyond this size |
| `LEGIO_DATASET_SPECULATION` | `true` | Allows a second copy of the late tasks if the job declares its functions pure |
| `LEGIO_DATASET_MAX_SPECULATIVE_COPIES` | `LEGIO_TASK_CONCURRENCY` | Maximum number of simultaneous speculative copies per execution round of a job. The default value allows copying the tasks of a stuck member all at once. The value `0` disables the copies. |
| `LEGIO_DATASET_SPECULATION_MULTIPLIER`, `LEGIO_DATASET_SPECULATION_QUANTILE`, `LEGIO_DATASET_SPECULATION_MIN_DELAY_MS` | `1.5`, `0.75`, `1000` | A task is late beyond this multiple of the median duration, once this share of the stage is finished, and never before this delay |
| `LEGIO_STREAM_CHECKPOINT_INTERVAL_MS` | `0` | Time between two checkpoints of a stream, `0` for none |
| `LEGIO_STREAM_CHECKPOINT_TIMEOUT_MS` | `60000` | Maximum duration of a checkpoint |
| `LEGIO_BACKUP_DIR` | none | Folder of the backups of the persistent maps taken or restored by name (HTTP, `legio backup`); without it, they are refused (see [Persistent maps](maps.md#persistent-maps)) |
| `LEGIO_FILES_STORE` | `memory` | Where a data node keeps the blocks of the files: `memory` (Java heap) or `disk` (`<data dir>/blocks`, kept across a restart, see [Blocks on disk](files.md#blocks-on-disk)) |
| `LEGIO_FILES_DIR` | `<data dir>/blocks` | Folder of the blocks on disk, locked while the node runs; required with `LEGIO_NODE_ID` or `LEGIO_PERSIST_IDENTITY=false` without `LEGIO_DATA_DIR` |
| `LEGIO_FILES_MAX_BYTES` | in memory: half of the maximum heap; on disk: no limit | Maximum bytes of blocks on this node, primary and backup copies (`500g`, `2t`…, powers of 1024); beyond that, writing the file fails and nothing is published |
| `LEGIO_FILES_MIN_COPIES` | all possible copies | Copies written, primary included, before an upload is confirmed ([guarantee](files.md#copies-of-a-file)). `1`: an upload goes through even if its backup copy fails. At most `LEGIO_BACKUP_COUNT + 1`; the same value on all nodes |
| `LEGIO_FILES_SYNC` | `true` | `false`: a block write returns without waiting for `fsync` (faster; a power cut loses the last writes of this node, its other copies keep them) |
| `LEGIO_FILES_SCRUB_RATE` | `8m` | Bytes of blocks on disk reread per second in the background to find damaged blocks, `0` disables it (1 TiB reread in about 36 h) |
| `LEGIO_KEY_CURRENT` | none | Identifier of the key for the new writes of the encrypted maps; when set, enables the keys read from the environment (see [Encryption](security.md#encryption)) |
| `LEGIO_KEY_<id>` | none | AES-256 key `<id>`, 32 bytes in base64 (`openssl rand -base64 32`) |
| `LEGIO_HMAC_KEY` | none | HMAC key of the encrypted map keys, 32 bytes or more in base64; never changes |
| `LEGIO_TRUST_DIR` | none | `legio-trust` module and individual [Trusted Nodes](../guides/trusted-nodes.md) profile with mandatory mTLS and a check of the approved members |
| `LEGIO_TLS_KEYSTORE` | none | PKCS12 store of the node’s key and certificate; when set, enables mTLS between nodes (see [Security](security.md#security)) |
| `LEGIO_TLS_KEYSTORE_PASSWORD` | empty | Password of the keystore (and of the key) |
| `LEGIO_TLS_TRUSTSTORE` | the keystore | PKCS12 store of the cluster’s authority (CA) |
| `LEGIO_TLS_TRUSTSTORE_PASSWORD` | empty | Password of the truststore |
| `LEGIO_TLS_PEER_VERIFICATION` | `ca` | `ca`: any certificate signed by the authority; `hostname`: it must also name the announced address of the node being called |
| `LEGIO_TLS_CERTIFICATE`, `LEGIO_TLS_PRIVATE_KEY`, `LEGIO_TLS_CA` | none | The `legio-pem` module reads the three PEM files of the node’s certificate and its chain, of the unencrypted private key and of the cluster’s authorities. All three together, never with a store |
| `LEGIO_TLS_RELOAD_INTERVAL_MS` | `60000` | Period at which the TLS files are reread, including those of `LEGIO_HTTP_TLS_…`; `0`: only on request (see [Renew the certificates](security.md#renew-the-certificates)) |
| `LEGIO_CLUSTER_SECRET` | none | Secret that each node must hold to join the cluster, at least 16 characters (`openssl rand -base64 32`) |
| `LEGIO_HTTP_PORT` | `8080`, or the next free one (100 tries) | `legio-server` only: port of the HTTP API. When not set, a busy port is skipped; when set, exactly this port or the server stops |
| `LEGIO_HTTP_BIND_ADDRESS` | `127.0.0.1` without HTTP access control, otherwise every interface | `legio-server` only: IP address or host name of this machine where the HTTP API listens, IPv6 included (`::1`), without a port. Access control is a token, `LEGIO_HTTP_CLIENTS` or an [extension that signs users in](../../legio-server/README.md#extensions). `0.0.0.0` opens every interface, IPv4 and IPv6. Without access control, any address outside the loopback interface is accepted with a warning at startup. An address that this machine does not have stops the startup. The Docker image and the Helm chart set `0.0.0.0` |
| `LEGIO_HTTP_PROBE_PORT` | none | `legio-server` only: another port, at the same address, that serves the `/health` probes alone, in plain HTTP and without a token. It has connections of its own: the probes get an answer even when the API has reached `LEGIO_HTTP_MAX_CONNECTIONS`. The API keeps serving `/health` too. Exactly this port or the server stops. The Helm chart sets `8081` |
| `LEGIO_JDBC` | `false` | Enable the [JDBC service](../../legio-server/README.md#jdbc) in legio-server |
| `LEGIO_JDBC_BIND_ADDRESS` | `127.0.0.1` | Remote access requires HTTPS, with named JDBC readers or an [extension](../../legio-server/README.md#jdbc-and-extensions) that signs users in |
| `LEGIO_JDBC_PORT` | `8765` | Exact port, 0 for an available port |
| `LEGIO_JDBC_MAX_ROWS` | `100000` | Maximum rows per result |
| `LEGIO_JDBC_TABLES` | `none` | Local anonymous SQL maps, comma-separated |
| `LEGIO_JDBC_READERS` | `none` | One `user:password:map,other` line per account, minimum 16 password characters. Replaces JDBC_TABLES. Prefer `LEGIO_JDBC_READERS_FILE` |
| `LEGIO_JDBC_WRITABLE_TABLES` | `none` | Local names granted for creation, adding nullable columns and single-key writes. For an account append `:write=map,other` in JDBC_READERS |
| `LEGIO_JDBC_DESTRUCTIVE_TABLES` | `none` | Subset of JDBC_WRITABLE_TABLES allowed to DROP and TRUNCATE. For an account append `:destroy=map` after `:write=map` in JDBC_READERS |
| `LEGIO_JDBC_DISCOVER` | `false` | Detect compatible maps within grants. Without a local list, all compatible application maps become readable |
| `LEGIO_JDBC_PERSISTENT_CATALOG` | `false` | Retain SQL definitions on disk. Set on all members. Row persistence depends on LEGIO_PERSISTENT_MAPS |
| `LEGIO_JMX` | `false` | `legio-server` only. `true` registers the local MXBean (without a remote JMX port); `/metrics` stays in all cases |
| `LEGIO_<NAME>_FILE` | none | `legio-server` and `legio-console`: reads `LEGIO_<NAME>` from this file, without its final line break. A secret mounted as a file (`LEGIO_CLUSTER_SECRET_FILE`, `LEGIO_HTTP_TOKEN_FILE`, `LEGIO_HTTP_CLIENTS_FILE`, `LEGIO_TLS_KEYSTORE_PASSWORD_FILE`…) stays out of the environment of the process. Setting both forms stops the server |
| `LEGIO_HTTP_ADVERTISE` | announced address and bound port; nothing if the API listens on the loopback interface and the member is announced elsewhere | `legio-server` only: URL of the console published to the other members, for the links between consoles, behind a proxy or a NAT. A URL (`https://legio-0.example.com/`) kept as it is, or `hôte[:port]` (scheme of the API, `https` with `LEGIO_HTTP_TLS`; bound port by default) |
| `LEGIO_UI` | `true` | `legio-server` only: `false` turns off the web console: `/`, `/ui/` and `/api/observatory` answer 404. The other APIs remain available |
| `LEGIO_UI_THEME` | `neutre` | `legio-server` and `legio-console --ui`: colors, fonts and icon of the web console. An unknown name stops the startup |
| `LEGIO_HTTP_TLS` | `true` with `LEGIO_TLS_KEYSTORE`, `LEGIO_TLS_CERTIFICATE` or `LEGIO_TRUST_DIR` | `legio-server` only: API over HTTPS (TLS 1.3) |
| `LEGIO_HTTP_TLS_KEYSTORE`, `LEGIO_HTTP_TLS_KEYSTORE_PASSWORD` | the node’s certificate, empty password | `legio-server` only: HTTPS certificate presented to the clients of the API, [reread without a restart](security.md#renew-the-certificates) |
| `LEGIO_HTTP_TLS_CERTIFICATE`, `LEGIO_HTTP_TLS_PRIVATE_KEY` | the node’s certificate | `legio-server` only: the same as two PEM files (certificate and its chain, unencrypted key), instead of the store |
| `LEGIO_HTTP_TOKEN` | none | `legio-server` only, operator token with full access, at least 16 characters |
| `LEGIO_HTTP_CLIENTS` | absent | `legio-server` only, one line `nom:jeton:read=map,rw=autre` per client, without wildcards (tokens of at least 16 characters). `batch-read=id` and `batch-control=id` open a detached batch, `workflow` opens the [workflow files](../guides/workflow-files.md#7-run-it-on-your-cluster), `metrics` opens `GET /metrics` [and nothing else](security.md#security) |
| `LEGIO_EXTENSIONS` | absent | `legio-server` only. [Installed extensions](../../legio-server/README.md#extensions) to start, by their name, separated by commas. A JAR that is installed but not named stays inactive |
| `LEGIO_BATCH_OBJECTS` | `durable-objects` | `legio-server` only: prefix of the maps that keep the JARs and the copies of the [durable batches](../../legio-batch/README.md#run-without-a-java-application), and the step results of the workflows submitted to the server, to declare in `LEGIO_PERSISTENT_MAPS`. Same value on all servers |
| `LEGIO_HTTP_ALLOWED_HOSTS` | none | `legio-server` without a token only: host names accepted in addition to IP addresses, `localhost` and the names of the server; `*` for all ([without a token](../../legio-server/README.md#without-a-token)) |
| `LEGIO_HTTP_MAX_CONNECTIONS` | 512 | `legio-server` and `legio-console --ui`: HTTP connections open at the same time; one more is closed right away |
| `LEGIO_HTTP_MAX_KEY_BYTES` | 389,120 | `legio-server` accepts at most this number of UTF-8 bytes per map key in the path after decoding. Beyond that, HTTP 414 |
| `LEGIO_HTTP_REQUEST_TIMEOUT` | 60 | `legio-server` and `legio-console --ui`: seconds to receive a whole request (headers and body, upload included); beyond that, the connection is closed. The response is not limited (event stream) |
| `LEGIO_LOG_LEVEL` | `INFO` | `legio-server` only: initial level of the logs. `--log-level` takes precedence |
| `LEGIO_LOG_OPERATIONS` | `false` | `legio-server` only. [Log HTTP and JDBC data access and compute requests](../guides/audit.md) at INFO, including refusals |
| `LEGIO_LOG_BUFFER` | 5,242,880 | `legio-server` only: bytes of recent logs kept in memory, 20% of them for WARN and ERROR. `0` disables the buffer |
| `LEGIO_LOG_DIR` | none | `legio-server` only: private directory dedicated to this member. Without this setting, no log file ([files and temporary levels](../../legio-server/README.md#local-log-history)) |
| `LEGIO_LOG_FILE_BYTES` | 104,857,600 | `legio-server` only: total budget of the log files in bytes, minimum 100,000. Independent of the memory buffer |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | none | `legio-server` with [`legio-otlp`](../../legio-otlp/README.md) (included in the Docker image): destination of the logs over OTLP |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | none | With the same module: destination of the metrics over OTLP ([guide](../guides/metrics-grafana.md)) |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | none | With the same module: destination of the traces over OTLP ([guide](../guides/traces-grafana.md)) |
| `LEGIO_FILE_TREE` | `demo` | Default tree of the file commands |
| `LEGIO_CONSOLE_LOG` | `legio-console.log` in the current folder | `legio-console` only: file of the node’s logs (the screen shows only the warnings, `logs on` for everything) |
| `LEGIO_UPDATE_CHECK` | `true` for `legio-console`, `false` for `legio-server` | Reports a [new version](#new-version-available) of Legio |

In code: `LegioNode.start(LegioConfig.builder().clusterName("prod").seeds("10.0.0.5").build())`.

## New version available

In an interactive terminal, `legio-console` prints one line when a newer final version is
published:

```
A new version of Legio is available: 0.11.0 (you have 0.10.0). https://github.com/fg1nc/legio/releases/tag/v0.11.0
```

- `legio-server` does not check by default. With `LEGIO_UPDATE_CHECK=true`, it writes the same line to its
  logs (INFO) at startup.
- `LEGIO_UPDATE_CHECK=false` turns the check off in the console. It never runs in a script, for a
  single command, in full screen (`tui`), or in an application that embeds Legio.
- The request reads the public index of `maven.getlegio.dev` over HTTPS, in the background and for two seconds at most.
  It sends neither your version, nor the cluster name, nor any identifier. The host of the repository, Cloudflare, sees
  the IP address, as for any request.
- The answer is kept for a day in `~/.legio_update_check`. If that file cannot be written, each start
  sends the request again.
- Without Internet access, nothing is printed. Legio never installs the new version.

## Logs

`legio-server` writes its logs to standard error, one line per message (the console writes them
to a file, see [Try it](../REFERENCE.md#try-it)):
`2026-12-20 19:59:00.123 INFO  [main] io.fginc.legio.server.LegioServer - …`. They go through slf4j and
Logback, configured by `legio-server/src/main/resources/logback.xml`: dimmed timestamp, colored
level (`%highlight`: ERROR bold red, WARN red, INFO blue) and logger name in cyan.
`LEGIO_LOG_COLOR=never` removes the colors; the Docker image sets it, so that `docker logs` and
Kubernetes keep plain text. Another configuration:
`JAVA_OPTS=-Dlogback.configurationFile=mon-logback.xml`.

An application that embeds Legio keeps its own logging system: the core logs through
`System.Logger`. The minimal member writes one line at startup. With `legio-reports`, the banner
can be colored (`LEGIO_LOG_COLOR=auto` in a terminal without `NO_COLOR`). `legio-server`, the console and the demos connect it to slf4j through
`slf4j-jdk-platform-logging`.

The banner uses at least 114 columns. The first row pairs the edition with its version, and the second
pairs the operating system with the Java runtime. Long paths wrap under the first value.
At startup and with `legio-server --version`, the server banner shows the launcher path or, for a
direct Java launch, the JAR or classes directory. The `memory` row reports free space in the Java heap,
the allocated heap and its maximum. The `profiles` row distinguishes ordinary configuration (`default`)
from a `--trust-dir` profile (`managed`) and indicates supervision. The `options` row summarizes
configured settings after command-line overrides. It omits secrets and hides free-form values.
The `jvm` row lists recognized memory and garbage collection flags when explicitly set.
