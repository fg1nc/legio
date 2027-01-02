[Legio guides](../README.md) / Upgrade · [Français](upgrade.fr.md)

<!-- Keep in sync with upgrade.fr.md. -->

# Upgrade from 0.10.0 to 0.11.0

Stop every member, then start them all on 0.11.0 with the same data directories. The persistent maps and the CP state
open without conversion. The members cannot be replaced one by one: a member of 0.10.0 and a member of 0.11.0 refuse each
other, and never exchange data.

A member is any process that joins the cluster: a server, an application that embeds Legio, a console, a lite member.

If you start from 0.9.0, see [the upgrade to 0.10.0](upgrade-0.10.md) first.

## What the upgrade keeps

| Data | After the stop of every member |
| --- | --- |
| Persistent maps, encrypted and off-heap ones included, with their expirations and indexes | Kept |
| CP locks, semaphores, atomic longs and CP maps, with their sessions and fencing tokens | Kept. A lock held by a stopped member is released when its session expires |
| Output map of a finished durable batch, if it is persistent | Kept |
| Durable batch still running | Refused by 0.11.0. See [before you stop](#before-you-stop-the-cluster) |
| Other maps, queues, topics, sets, counters, replicated maps, file names, schedules, deployed applications | Lost, as with any stop of every member. The content of the files stays on the disks, but nothing names it any more |

## Check HTTP and JDBC access

- If another host connects without a token, check the [HTTP bind address](#the-http-api-without-access-control) before the upgrade. Include probes and Prometheus.
- Review HTTP client and JDBC reader names, including those you configured with RC1.
  The audit log reserves `operator`, `anonymous`, `unauthenticated` and `audit`. Rename any affected accounts and update their clients.
- Use passwords of at least 16 characters for embedded JDBC readers.
  For JDBC over HTTPS, check that the client supports TLS 1.3. See the [security reference](../reference/security.md).

## Before you stop the cluster

1. **Let workflows and durable batches finish.** A batch ends with the version that accepted it. After the upgrade, its status is
   `FAILED` and the same request is refused with the reason. Its saved results stay on the disks: it goes on if you start
   0.10.0 again, or you submit it to 0.11.0 under another identifier.
2. **Empty what lives in memory only.** Consume the queues, and export what you cannot rebuild. Keep the list of the
   schedules and the JARs of the applications to register them again.
3. **Stop the writes**, then back up the persistent maps and copy the backup away from the volumes of the members.

    ```bash
    legio backup before-0.11.0
    ```

The backup does not hold the CP state. To be able to go back to it, also copy the data directory of each member once
the member has stopped.

## Upgrade

1. Stop every member, consoles included, and check that no process is left.
2. Install 0.11.0. Keep the settings, the member identities and the data directories. A server without an HTTP token
   may need [one more setting](#the-http-api-without-access-control).
3. Start every member. The persistent maps are served once all of them are back.
4. Check the version, the redundancy and the number of members. The redundancy must be `SAFE`.

    ```bash
    legio info
    legio doctor
    ```

5. Deploy the applications and register the schedules again, then let the writes in.
6. Upgrade the clients, at the pace that suits you.

On Kubernetes, a plain `helm upgrade` replaces the pods one by one: the first new pod does not start, and the others stay
on 0.10.0 and keep serving. Delete the StatefulSet first: its pods stop, the volumes stay, and Helm creates it again. The same
commands get out of an upgrade that waits on its first pod.

```bash
kubectl delete statefulset <release>-legio --cascade=foreground
helm upgrade <release> charts/legio --reset-then-reuse-values --set-string image.tag=0.11.0
```

## The HTTP API without access control

In 0.10.0, the HTTP API of `legio-server` listened on every interface, even without a token. In 0.11.0, a server without a token,
without `LEGIO_HTTP_CLIENTS` and without an extension that signs users in listens on `127.0.0.1` only.

| Your server | After the upgrade |
| --- | --- |
| With a token, `LEGIO_HTTP_CLIENTS` or an extension that signs users in | No change |
| Docker image, `docker/compose.yaml`, `docker/quickstart.yaml` or Helm chart, without a token | The API stays reachable. A warning at startup says that it is open |
| Archive, `legio-server` command, Gradle or your own image without a token, called from the same machine | No change through `127.0.0.1` or `localhost`. The machine’s own network address no longer answers |
| The same, called from another machine or a container (client, browser, Prometheus, load balancer, probe) | Connection refused until you choose a setting below |

To keep the calls of other machines, set a token on every server. Clients then send it, and the probes of `/health` need none.

```bash
export LEGIO_HTTP_TOKEN_FILE=/etc/legio/http.token
```

On a network where every host is trusted, you can open the API without access control instead, as in 0.10.0.

```bash
export LEGIO_HTTP_BIND_ADDRESS=0.0.0.0
```

Version 0.10.0 ignores this variable, but refuses the `--http-bind-address` option. Without this setting, a member announced on
the network no longer publishes its address in Observatory, so the other members show no link to its page.

## The probes and the NetworkPolicy of the Helm chart

- The probes of the chart use a port of their own, `legio.probePort` (8081), that version 0.10.0 does not open. With an image older
  than 0.11.0, set `legio.probePort: 0`.
- A list in `networkPolicy.httpFrom` now creates the NetworkPolicy, even with `networkPolicy.enabled: false`. If you already
  set this list, check that it names every client of the API, Prometheus included, and that `networkPolicy.clusterFrom`
  names the applications that join the cluster.

## Clients of the other version

| Client | Servers | Result |
| --- | --- | --- |
| Java or Python 0.10.0 | 0.11.0 | The operations of 0.10.0 work |
| Java or Python 0.11.0 | 0.10.0 | Shared operations work. In Java, submitting a durable task throws `UnsupportedCapabilityException` |

The [JDBC driver](../../legio-jdbc/README.md) requires the JDBC service on a 0.11.0 member.
Java and Python HTTP clients do not join the cluster.

## When the two versions meet

| Situation | What happens |
| --- | --- |
| A member of 0.11.0 starts next to members of 0.10.0 | It stops with an error that names both versions. The members of 0.10.0 keep their data and go on |
| A member of 0.10.0 starts next to members of 0.11.0 | It stops. Its message identifies protocol 4 on the remote peer and links to this guide |
| Two clusters of different versions find each other after a network cut | They stay apart, each with its own data |

The refusal is logged as a warning on both sides. The error of the member that stops looks like this:

```text
Cannot join the cluster: 10.0.0.4:5701 runs Legio 0.10.0 (cluster protocol 3) and this member runs Legio 0.11.0 (cluster protocol 4): they cannot share a cluster.
```

The [restart one by one](rolling-restart.md) of the console is for servers that keep their version.

## Go back to 0.10.0

Stop writes and all members. Before creating objects specific to 0.11.0, reverting on the same
disks preserved persistent maps and CP state in [the upgrade tests](../../scripts/qualification/upgrade/README.md).
A batch started on 0.10.0 resumed there.

After using new write operations, restore all the data directories together from the copies
taken before upgrading, then restart all members on 0.10.0. Any writes made since those copies
will be lost. Plan to export or replay them before rolling back.
Version 0.10.0 lacks the 0.11.0 JDBC catalog and CDC subscriptions.
