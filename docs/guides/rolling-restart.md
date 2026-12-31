[Legio guides](../README.md) / [Maintenance](maintenance.md) · [Français](rolling-restart.fr.md)

<!-- Keep in sync with rolling-restart.fr.md. -->

# Restart the servers one by one

The lite console lets you renew the JVMs of a cluster without running each
command by hand. It waits until each server has taken its place again and
the data has all its copies back before it moves on to the next one.
The procedure reuses the installed binary. It installs no new version: to change version, [stop every member first](upgrade.md).

## Prepare the cluster

- Use servers of the same version started with `--supervise`, one persistent
  identity directory per member and stable addresses. Configure several
  peers in `--seeds` so that the first server can rejoin the cluster.
- Follow the [drain prerequisites](maintenance.md#prepare-the-server).
  The cluster must be active, with complete copies and enough members
  for a removal. With one backup copy, plan at least three servers.
- The sequence covers **all data members** in the order shown. A
  lite console is never one of the targets. A server without a supervisor,
  an embedded data member or the presence of Raft voters prevents
  the operation. Use individual maintenance for the eligible servers
  if the rest of the cluster cannot be restarted this way.
- The console uses the same [maintenance access](maintenance.md#prepare-the-server)
  for each step, including after a generation change. Locally under
  the same account, simply run `legio-console --ui`. On a managed cluster,
  use the profile authorized by `LEGIO_MAINTENANCE_ADMIN`.
  The following example only concerns four servers with an explicit token.

```bash
export LEGIO_TOKEN_FILE="$HOME/.legio/operateur"
export LEGIO_MAINTENANCE_SERVERS=http://127.0.0.1:8080,http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083
legio-console --ui --seeds=127.0.0.1:5701,127.0.0.1:5702
```

## Drive it from the browser

1. Open **Membres → Redémarrage** (Members → Restart) in the console. The interface
   served by each server stays read-only.
2. Click **Préparer le plan** (Prepare the plan). This check reads each operator state without
   changing the placement. Check the addresses, the identities and the generations.
   The plan stays valid for one minute.
3. Click **Redémarrer progressivement** (Restart progressively), read the list again and confirm.
   Keep this tab open in the foreground. The progress shows the number
   of servers back in service and the current step.
4. Wait for the confirmation that the last server is back in service. Check the redundancy
   and the transfers in **Accueil** (Home).

For each server, the console requests the drain, waits for a recent `READY`
state and confirms this state directly with the target. The server
checks the conditions again at the time of the restart. The console waits for
the same identity to come back at the same address with a higher generation and the
maintenance marker. It then asks to bring the server back into service. It checks the
active copies, the quorums, the transfers and the `SAFE` redundancy on
samples at least two seconds apart. An incomplete sample is never enough.

## Pause and take back control

**Suspendre après la commande en cours** (Pause after the current command) prevents the following commands.
A command already sent can finish. For example, a drain can continue
until `READY` without the server shutting down.

An uncertain response, the loss of a peer, an unexpected generation or five
minutes on one step interrupts the sequence. Closing or reloading
the driving tab stops the sending of commands. After fifteen seconds without
progress from the page, the plan is considered paused. A reopened page
shows the progress without resuming the operations. The plan is held in memory in the
console and disappears if its process exits. Only one sequence is possible per
console. Do not use several consoles to drive the cluster at the same time.

Before any new attempt, check the target and its generation in
**Membres**. If it is still in maintenance,
[finish or cancel the intervention](maintenance.md#stop-restart-or-cancel). If in doubt
about a command, check the server directly before you repeat it.
A new plan starts again from the first server, even if some JVMs
have already restarted. To handle only the remaining members, use the
individual commands.
