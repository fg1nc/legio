[Legio guides](../README.md) / Operations · [Français](maintenance.fr.md)

<!-- Keep in sync with maintenance.fr.md. -->

# Put a server into maintenance

With four servers and a lite console, you can drain a server before you
change its disk, update Java or restart its JVM. The three other
servers take over its partitions. The console lets you follow the transfer.
**The drain alone leaves the server running.** The shutdown requires a second command.

## Prepare the server

Use the same Legio version for the server and the console. The identity of the
target must be persistent. A lite member, an ephemeral identity or a plain
`--node-id` without a Trusted Nodes profile cannot be drained.

### Local trial without configuration

On the same computer and under the same account, open four terminals.
In each of the first three, run the same command.

```bash
legio-server
```

In the fourth, open the console.

```bash
legio-console --ui
```

Wait for **SAFE**, then [select a server](#from-the-web-console).
To try the restart too, use `legio-server --supervise` from the start.
A server started without this option can be stopped.

Each local server reserves a random secret under `~/.legio-maintenance/`.
The console finds it from the cluster, the identity, the generation and the exact
address of the server. The secret stays out of the browser and out of the cluster announcements.
It authorizes only the maintenance of this JVM. It is deleted on a normal
shutdown and becomes unusable after a crash. Any process of the same account
that can read this folder can control the server. Use a private account.

This mode requires the default local settings, including the cluster transport on
`127.0.0.1`, a web console on the loopback interface and private files. An API
configured with a token, named clients or TLS keeps its own protection.
Automatic administration is disabled on an unsecured network. If the
console inherits `LEGIO_MAINTENANCE_SERVERS`, the explicit list takes priority.
To go back to local discovery, remove this variable and restart the console.

### Trusted Nodes cluster

On the authority, designate an [approved profile](trusted-nodes.md) reserved for
maintenance. Here its identifier is `exploitation`. Keep the same authority
directory and, if you have one, your `LEGIO_TRUST_OBSERVER` setting.

```bash
LEGIO_MAINTENANCE_ADMIN=exploitation legio-console --trust-admin
```

On the operator machine, open the console with this profile and the usual
discovery parameters of the cluster. The folder name can differ from the identifier.

```bash
LEGIO_TRUST_DIR="$HOME/exploitation" legio-console --ui
```

Each [managed server](trusted-nodes.md) keeps its own HTTP credentials.
The console needs neither these tokens nor a list of URLs. Use the HTTPS certificate
of the profile and the approved host name for each server. Both ends
consult the authority on every command. The console checks the expected certificate
of the server. The server compares the TLS client certificate with that of the designated profile.
An unreachable authority, an expired certificate, a quarantine or a revocation
blocks the command. The observation right alone grants no removal right.

The maintenance of managed data members keeps its marker and its lock
in `trusted-<id>` under `LEGIO_DATA_DIR` or, by default, `~/.legio/<cluster>/`.
Keep this directory across the restart. The paths of existing data stay
unchanged. The console profile must never be copied to the servers.

### Explicit access by token

For direct access with `legio`, an API protected by a token or a deployment
with a custom HTTPS certificate, configure the server as in this example.
The file contains the operator token, at least 16 characters. For a remote
machine, use [HTTPS](trusted-nodes.md) with an approved certificate.

```bash
legio-server --supervise --data-dir="$HOME/.legio/demo/serveur-2" \
  --port=5702 --http-port=8081 --http-token-file="$HOME/.legio/operateur" \
  --bind-address=127.0.0.1 --public-address=127.0.0.1 --seeds=127.0.0.1:5701
```

`--supervise` is optional. It starts a parent JVM that watches the server
process. The parent does not join the cluster. An unexpected exit of the server
triggers a relaunch after 1, 2, 4, 8, then 16 seconds. After five relaunches
close together, the parent gives up. One minute of operation resets the counter
to zero. A frozen JVM must be handled from the host. A process supervisor
does not detect a hang when the process does not exit.

In the Gradle distribution, the parent launches Java directly for the server.
Use `JAVA_TOOL_OPTIONS` for the JVM settings to pass to both processes.
The server also takes the memory options of the parent (`-Xmx`, `-XX:MaxRAMPercentage`, choice of the
garbage collector). The other options of the launch script alone, such as an agent in `JAVA_OPTS`,
stay on the parent.

With systemd, Docker or Kubernetes, keep a single supervisor. Use the drain,
then your usual replacement procedure. Depending on its policy, the external
manager may also restart a process that was stopped on purpose.

## Start the drain and watch the copies

The direct `legio` commands of this section use the explicit access by token.

Before any intervention, you can [simulate the removal](maintenance-simulation.md)
with **Simuler le retrait** (Simulate the removal) or `legio maintenance preview <uuid> <génération>`.
Writes stay open during this estimate.

```bash
export LEGIO_TOKEN_FILE="$HOME/.legio/operateur"
export LEGIO_SERVER=http://127.0.0.1:8081
legio maintenance status
```

Copy the first two fields of the output. The UUID designates an identity and
the generation designates the process that currently holds it. Check that
the address and the identity match the intended machine.

```bash
id='<UUID du serveur>'
generation='<génération affichée>'
legio maintenance start "$id" "$generation"
legio maintenance status --json
```

| State | What the server does |
| --- | --- |
| `ACTIVE` | The server takes part in placement normally. |
| `PREPARING` | As soon as the operator request is validated for this process, it closes local admission and queries the peers. A refusal restores the service. |
| `DRAINING` | The other members learn of the removal through SWIM. The server transfers its copies and keeps the source data until the confirmations. |
| `BLOCKED` | The last check failed or the server restarted in maintenance. See `reason`. |
| `READY` | The last checks passed. The operator can request the shutdown or the restart. |

During maintenance, direct clients to another server. The data routes
and `/health/ready` return HTTP 503. Status tracking, `/info` and
`/health/live` stay available. Messages in transit can still
arrive. The node refuses new writes and new copies,
finishes the operations already under way and continues the internal exchanges needed
for the transfer and for the end of the computations.

The status command reports the remaining local copies, the blocks and their size,
the time of the check in Unix milliseconds and the reason, if any. The drain continues
if the terminal disconnects. From another server, read the last
observation received through SWIM with `legio --server http://127.0.0.1:8080 maintenance status "$id"`.
The `OBSERVED_` prefix marks a result that may be out of date.

## From the web console

Use the page opened by `legio-console --ui`. The page provided by the server
stays read-only. The local and Trusted Nodes modes above need
no administration URL to be entered.

In **Membres** (Members), select the server and open the **Maintenance** tab of its panel. Click
**Mettre en maintenance** (Put into maintenance), check the address, the UUID and the generation, then confirm.
The panel shows the remaining copies and the last check. **Réintégrer le nœud** (Bring the node back)
cancels the removal.

When the server shows **Prêt à arrêter** (Ready to stop) (`READY`), two buttons appear.

- **Arrêter** (Stop) ends the JVM of the server and its Legio supervisor, if any.
- **Redémarrer** (Restart) relaunches the JVM in maintenance, with [another Java heap](#change-the-java-heap) if you
  give one. This button is grayed out if the server
  started without `--supervise`. After the relaunch, select the server again
  and click **Réintégrer le nœud** to give it partitions back.

Check the address, the UUID and the generation in the confirmation. If the connection
is interrupted or the check is ten seconds old or more, the buttons
disappear. If you left the confirmation open, a new request
may be needed. The server checks the copies and the quorums again
before it exits.

The console shell also accepts `maintenance status <uuid>` and the commands
`maintenance start|resume|stop|restart <uuid> <génération>`. The web page served
by `legio-server` stays read-only.

### Console configured for an explicit token

In the environment of the console, declare the approved administration URLs,
separated by commas. They must match the HTTP URLs published by
the servers. Only HTTPS origins, or HTTP origins on the loopback interface, are accepted.
The token is read by the local console and stays out of the browser.

```bash
export LEGIO_TOKEN_FILE="$HOME/.legio/operateur"
export LEGIO_MAINTENANCE_SERVERS=http://127.0.0.1:8080,http://127.0.0.1:8081
legio-console --ui --seeds=127.0.0.1:5701
```

## Stop, restart or cancel

From the `legio` client connected to the target server, choose **one** command.

```bash
legio maintenance stop "$id" "$generation"      # deliberate shutdown, supervisor included
legio maintenance restart "$id" "$generation"   # new JVM with --supervise
legio maintenance resume "$id" "$generation"    # cancel, or bring the node back
```

`stop` and `restart` require `READY` and ask for live confirmations again.
An old observation is never enough. After a restart, the new JVM
finds the maintenance marker in its directory before it joins the
cluster. Read `maintenance status` again, use the **new generation** with
`resume`, then check the redundancy and the rebalancing in Observatory.

### Change the Java heap

The size of the heap is set when the JVM starts. A server launched with `--supervise` and ready to stop
(`READY`) can restart with another size, in megabytes (`512m`) or in gigabytes (`8g`).

```bash
legio maintenance restart "$id" "$generation" --heap=8g
```

In the web console, fill in **Mémoire Java** (Java heap) before you click **Redémarrer**. Leave the field empty
to keep the current size. Then bring the server back, as after any restart.

- Before it stops, the server refuses a size below `128m`, or one that does not fit in the memory of the
  machine or of the container together with `LEGIO_OFFHEAP_MAX_BYTES`. It does not check that its data will fit in the
  new heap: keep a margin.
- If the server stops before it is ready with the new size, the supervisor starts it again with the previous one.
  The console and the logs say so.
- With `--data-dir` or a Trusted Nodes profile, the size is kept in `server.heap`, next to the identity of the
  server. It also applies when you start the supervisor again, and comes before an `-Xmx` given at launch.
  Delete this file to go back to the launch options. Without a given directory, the size lasts as long as the
  supervisor.
- An `-Xmx` written in the `legio-server.cfg` file of the archive, or in `_JAVA_OPTIONS`, would come before the
  new size. The server then refuses the request: remove it first.

With Docker or Kubernetes, use neither `--supervise` nor `--heap`. The image gives the heap 70 % of the memory limit
of the container. Change this limit, then restart the container and leave it time to hand its data over.

```bash
docker update --memory 8g --memory-swap 8g <conteneur>
docker restart -t 60 <conteneur>
```

With the [Helm chart](../../charts/legio/README.md), change `resources.requests.memory` and `resources.limits.memory`.

## Understand a refusal

- The cluster must be `ACTIVE`. Only one removal is allowed in a given view.
  All copies must be active. The remaining servers must satisfy
  the number of copies, the topology constraints and the quorums of the maps.
- A Raft voting member is refused, to preserve its log. There is no
  automatic change of the membership of CP groups.
- A computation or a coordinator that is still active can delay the shutdown. Finish or
  cancel long-running work before the intervention.
- An unreachable or full destination prevents the confirmation. The initial
  check estimates the needs in blocks and native memory. It reserves no
  space and does not predict the memory available for Java objects.
- If the set of servers or a generation changes, stabilize the cluster,
  bring the member back, then make a new request. A lite console can
  reconnect between two checks.
- The checks cover the members known to the cluster. They do not protect
  against a simultaneous loss of all copies or a shutdown forced by the host.
  `SIGTERM` and `LegioNode.shutdown()` keep their usual departure procedure.
