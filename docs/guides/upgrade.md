[Legio guides](../README.md) / Upgrade · [Français](upgrade.fr.md)

<!-- Keep in sync with upgrade.fr.md. -->

# Upgrade from 0.9.0 to 0.10.0

Stop every member, then start them all on 0.10.0 with the same data directories. The persistent maps and the CP state
open without conversion. Do not replace the members one by one: a member of 0.9.0 and a member of 0.10.0 accept each
other in the same cluster, but writes between them fail or are lost.

A member is any process that joins the cluster: a server, an application that embeds Legio, a console, a lite member.

## What the upgrade keeps

| Data | After the stop of every member |
| --- | --- |
| Persistent maps, encrypted and off-heap ones included, with their expirations and indexes | Kept |
| CP locks, semaphores, atomic longs and CP maps, with their sessions and fencing tokens | Kept. A lock held by a stopped member is released when its session expires |
| Output map of a finished durable batch, if it is persistent | Kept |
| Durable batch still running | Refused by 0.10.0. See [before you stop](#before-you-stop-the-cluster) |
| Other maps, queues, topics, sets, counters, replicated maps, file names, schedules, deployed applications | Lost, as with any stop of every member. The content of the files stays on the disks, but nothing names it any more |

## Before you stop the cluster

1. **Let the durable batches finish.** A batch ends with the version that accepted it. After the upgrade, its status is
   `FAILED` and the same request is refused with the reason. Its saved results stay on the disks: it goes on if you start
   0.9.0 again, or you submit it to 0.10.0 under another identifier.
2. **Empty what lives in memory only.** Consume the queues, and export what you cannot rebuild. Keep the list of the
   schedules and the JARs of the applications to register them again.
3. **Stop the writes**, then back up the persistent maps and copy the backup away from the volumes of the members.

    ```bash
    legio backup before-0.10.0
    ```

The backup does not hold the CP state. To be able to go back to it, also copy the data directory of each member once
the member has stopped.

## Upgrade

1. Stop every member, consoles included, and check that no process is left.
2. Install 0.10.0. Keep the settings, the member identities and the data directories.
3. Start every member. The persistent maps are served once all of them are back.
4. Check the version, the redundancy and the number of members. The redundancy must be `SAFE`.

    ```bash
    legio info
    legio doctor
    ```

5. Deploy the applications and register the schedules again, then let the writes in.
6. Upgrade the clients, at the pace that suits you.

On Kubernetes, a plain `helm upgrade` replaces the pods one by one. Delete the StatefulSet first: its pods
stop, the volumes stay, and Helm creates it again.

```bash
kubectl delete statefulset <release>-legio --cascade=foreground
helm upgrade <release> charts/legio --reset-then-reuse-values --set-string image.tag=0.10.0
```

## Clients of the other version

| Client | Servers | Result |
| --- | --- | --- |
| Java or Python 0.9.0 | 0.10.0 | The operations of 0.9.0 work |
| Java or Python 0.10.0 | 0.9.0 | The operations of 0.9.0 work. A new one throws `UnsupportedCapabilityException` (`UnsupportedCapability` in Python) and changes nothing |

Use the new operations once **every** member runs 0.10.0. [The capabilities of a server](../reference/maps.md#capabilities-of-a-server)
tell what it offers, not what the other members offer.

## Why not one member at a time

With both versions in one cluster:

- `putAll` from a member of 0.9.0 can return without an error although **entries are missing**.
- `put`, `set`, `putIfAbsent`, and `putAll` from a member of 0.10.0, fail with `UnknownOutcomeException` when a key
  belongs to a member of the other version. So do jobs, schedules and files, which rely on them.
- The sets, the counters and the replicated maps are not copied to the member that joins. It answers 0 or empty,
  with no error.
- A CP member of 0.9.0 skips the new commands on semaphores and atomic references. It then holds another value than the
  other CP members, and answers with it if it becomes the leader.

The [restart one by one](rolling-restart.md) of the console is for servers that keep their version.

## Go back to 0.9.0

Stop every member, then start them all on 0.9.0 with the same data directories.

| Written with 0.10.0 | Result on 0.9.0 |
| --- | --- |
| Only what 0.9.0 can do | The persistent maps and the CP state are read back. A durable batch started with 0.9.0 goes on from its saved results |
| Entries with a maximum idle time or a changed time to live | Read back |
| Changed semaphore permits | The changes that are still in the CP log are ignored, with a warning. The number of permits can be wrong |
| An atomic reference | Ignored, with a warning. Once a CP snapshot holds it, the members do not start: `Unknown CP snapshot version 2` |

After the first atomic reference or change of permits, go back with the directories you copied before the upgrade.
A backup of the maps taken with 0.10.0 can be restored on 0.9.0.
