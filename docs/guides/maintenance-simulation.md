[Legio guides](../README.md) / [Maintenance](maintenance.md) · [Français](maintenance-simulation.fr.md)

<!-- Keep in sync with maintenance-simulation.fr.md. -->

# Simulate the removal of a server

Before you remove a server, check which members will take over its primaries and
on which ones the cluster will have to create copies. The simulation leaves writes
open. It changes neither the placement nor the maintenance marker.

## From the web console

Open the [maintenance console](maintenance.md#prepare-the-server) locally, with Trusted Nodes or with an explicit token.
In **Membres** (Members), select an active server, open the **Maintenance** tab of its panel
and click **Simuler le retrait** (Simulate the removal). The panel gives the time of the simulation, the first
reason for refusal, if any, and, if the placement could be computed, the destinations.
The page served by `legio-server` stays read-only.

To act after the simulation, use **Mettre en maintenance** (Put into maintenance) separately.
A successful simulation never gives the right to stop the server.

## From the client

Target the server to drain. Note its UUID and its generation with the first
command and replace the two parameters below.

```bash
export LEGIO_SERVER=http://127.0.0.1:8081
export LEGIO_TOKEN_FILE="$HOME/.legio/operateur"
legio maintenance status
id='<UUID du serveur>'
generation='<génération affichée>'
legio maintenance preview "$id" "$generation"
legio maintenance preview "$id" "$generation" --json
```

The console shell also accepts `maintenance preview <uuid> <generation>`.
The Java API offers `LegioNode.previewMaintenance(uuid, generation)`. Over HTTP, send
an authenticated GET request to `/cluster/maintenance?key=<uuid>%40<generation>&value=preview`.

## Read the result

A simulation that ran returns a report even when it is refused. To automate
the check, test the JSON field `feasible` and read `reason` if its value
is false. An outdated UUID or generation causes an HTTP 409 error.
A full destination can be shown with its estimate and a refusal.
A failed local check can leave the list empty.

| Field per destination | Meaning |
| --- | --- |
| `copies` | Number of new physical copies, primary or backup |
| `primaries` | Number of primary roles taken over, including promotions of copies already present |
| `liveBytes` | Bytes of the live entries of the new copies, keys and blocks included |
| `blockBytes` | Estimate for file blocks |
| `nativeBytes` | Estimate for off-heap memory |

These volumes overlap. Do not add them up. A promotion may need
no new copy. The real traffic also depends on synchronization,
metadata and writes in progress.

The simulation uses the placement and the checks of the real drain, including the
quorums, the topology, the state of the copies and the budgets of the destinations. It
reserves no capacity and does not predict the memory available in the Java
heap. If the state of the cluster changes, run it again. The `start` command closes
local admission, then redoes the checks before it publishes the removal.
