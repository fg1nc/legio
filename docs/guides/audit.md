[Legio guides](../README.md) / Operations · [Français](audit.fr.md)

<!-- Keep in sync with audit.fr.md. -->

# Find an intervention

Each server keeps the last 256 requests to change the cluster in its
JVM. A restart empties this list. Each entry is also sent to the logger
`io.fginc.legio.server.AdminAudit` at INFO level. Collect the server output to
find an intervention after a shutdown. The retention of this copy depends on
your logging tool.

To query the target server from an authorized machine, use its HTTPS URL
and its operator token. This example reads the token from a file.

```bash
printf 'Authorization: Bearer %s\n' "$(cat "$LEGIO_TOKEN_FILE")" |
  curl -fsS -H @- "$LEGIO_SERVER/cluster/audit" |
  jq '.[] | select(.action == "maintenance.restart")'
```

The JSON array goes from the oldest to the most recent, in the order in which the requests ended.
Each line gives the UTC start time, the UUID of the server, its generation,
the address of the TCP peer, the available HTTP identity, the action, the result and the HTTP status.
A 2xx response means that the server accepted the command. After a restart,
check the new generation and the state of the node. 4xx responses are refusals.
Status -1 means that no HTTP response was observed.

Over JDBC, the status is 500 for every statement that fails. Read `result`, which is `accepted`,
`refused` or `error`. The `target` field gives the table, unless the refused request is about a table
that the cluster does not declare.

- `local-owner` identifies a local command authenticated with the private secret
  of the JVM. `trusted:<id>` identifies the maintenance profile verified by the authority.
- `operator` stands for the shared token. With the web console, the address is that of
  the console. Behind a proxy, it can be that of the proxy. To attribute an
  action to a person, match the event against the individual access logs.
- A client authenticated by a map token appears under its name if its action is
  refused. `unauthenticated` means missing or invalid authentication,
  `anonymous` a server without authentication. Reading the journal always
  requires an operator token.
- State changes, attribute changes, the reload of TLS certificates, maintenance, backup,
  restore, the acceptance of a loss and, over JDBC, `table.create`, `table.alter` and `table.drop`
  are recorded. Reads, business
  operations, direct Java calls and connection failures before HTTP are not.
  Free-form arguments and secrets are excluded. Protect the logs that contain
  the addresses and identifiers.
- An extension can also receive the reads and the writes, over HTTP and JDBC. See the
  [actions and their limits](../../legio-server/README.md#jdbc-and-extensions).
- The embedded console writes its local state and attribute changes, backups
  and restores to `LEGIO_CONSOLE_LOG` (`legio-console.log` by default), under
  `io.fginc.legio.console.AdminAudit` with the identity `local-console`. Maintenance
  requests received by a server are recorded on that server.

## Track data access and compute requests

To enable logging on a member, start `legio-server` with `--log-operations` or
`LEGIO_LOG_OPERATIONS=true`. It is off by default. The
`io.fginc.legio.server.OperationAudit` logger writes one JSON line at INFO per HTTP or
JDBC data operation and per HTTP compute request covered by `operationAudit()`,
including refusals. An accepted submission does not guarantee successful execution.

Each line includes the time, member and generation, source address, actor, action
(such as `data.map.read`), outcome and HTTP status. It omits tokens, URLs, SQL,
table names, keys, values and arguments. Extensions keep their own settings.
The 256-entry administration history remains separate.

Protect the logs and set retention in your collection tool. Volume and latency can increase.
Log levels can filter these lines. Local logging guarantees neither integrity nor retention.
