<!-- Keep in sync with README.fr.md. -->

# legio-chaos

[Français](README.fr.md)

A bench of real failures: five `legio-server` containers under Docker Compose, clients that
write and read while we break the cluster, then a history checker. It is used to
verify, on the real network and with real processes, that no acknowledged write is lost.

- **Depends on**: nothing but the JDK (`java.net.http`); it talks to the HTTP API of
  [`legio-server`](../legio-server/README.md) and drives the `docker` command line. It is neither a
  library nor a published artifact.
- **Prerequisites**: the Docker engine and Docker Compose. `./gradlew :legio-chaos:run` first builds
  the `legio-server` image (`jibDockerBuild`), then a local image that adds `iptables` and
  `libfaketime` to it ([`Dockerfile`](Dockerfile)). The five containers have `NET_ADMIN` in their network
  namespace. The test image installs its tools as root, then runs the server with
  UID and GID 1000. Only the `iptables` commands of the partition scenario are run
  as root in these containers. The HTTP ports are assigned on the loopback (see [`compose.yaml`](compose.yaml)).
- The normal build runs only the tests of the checker (`HistoryTest`).

## Run

```bash
./gradlew :legio-chaos:run -Pscenario=partition -Pduration=45 -Pseed=42
legio-chaos partition 45 42       # after ./gradlew devInstall; the legio-server image must already exist
```

The installed launcher does not build the image: first run `./gradlew :legio-server:jibDockerBuild`.
The Compose project is named `legio-chaos` and serves only one trial at a time. After a forced
interruption: `docker compose -p legio-chaos -f legio-chaos/compose.yaml down`.

Output of a successful trial (the command fails otherwise):

```
scenario=crash duration=10 seed=1
client0 Report[acknowledged=26, reads=25, errors=4, lost=0, unverified=0, invented=0, regressions=0]
…
```

## Parameters

| Gradle parameter | Default | Effect |
|---|---|---|
| `scenario` | `crash` | `crash`: a node killed (`docker kill`) then started again; `pause`: frozen then resumed; `restart`: three restarts; `partition`: a 2 against 3 cut (`iptables`); `clock`: the clock of a node moved forward by 60 s (`libfaketime`) |
| `duration` | `30` | Seconds of load (minimum 3), excluding startup, Docker commands and verification. The failure lasts half of it, in the middle |
| `seed` | `1` | Choice of the victim nodes, with no guarantee of reproducing the network delays |

| Environment variable | Default | Effect |
|---|---|---|
| `LEGIO_CHAOS_BACKUPS` | `1` | Backup copies of the nodes (`LEGIO_BACKUP_COUNT`) |
| `LEGIO_CHAOS_CONSISTENCY` | none | Level requested by the `X-Legio-Consistency` header in each request (for example `QUORUM`); the bench checks that the server confirms it |

For example, a 2 against 3 cut with a majority of three copies out of five:

```bash
LEGIO_CHAOS_BACKUPS=4 LEGIO_CHAOS_CONSISTENCY=QUORUM \
  ./gradlew :legio-chaos:run -Pscenario=partition -Pduration=36 -Pseed=51
```

During the cut, the minority cannot gather three replies. The requests that are refused or
timed out appear in `errors`.

## What is verified

Each client writes on its node, reads from the five in turn and keeps a witness key per
write. After the return to five members, it rereads from the first node the acknowledged witnesses and
its last register. The report counts the errors (transport or HTTP), the **lost** writes, the
**unverified** ones, the **invented** values and the **regressions**; an anomaly, or an
incomplete final verification, makes the command fail. A request that timed out may have been applied, and
a stale read can be transient: a green trial does not prove the consistency of all the
replicas. Without variables, the default policy allows older reads on the other side
of a cut; the checker reports these regressions in both modes.

## See also

[Reference](../docs/REFERENCE.md#real-failure-bench) · [ARCHITECTURE.md](../docs/ARCHITECTURE.md) (§10, tests) ·
the equivalent deterministic test, without Docker: `./gradlew :legio-core:simTest`, and the
`split-heal` demo of [`legio-examples`](../legio-examples/README.md) (2 | 3 cut in memory).

## Endurance

This run keeps the same cluster for the whole requested duration. Run the failure scenarios
separately. First check that no other trial uses the Compose project `legio-chaos`.

```bash
./gradlew :legio-server:jibDockerBuild :legio-chaos:classes
cd legio-chaos
LEGIO_CHAOS_BACKUPS=4 LEGIO_CHAOS_CONSISTENCY=QUORUM \
  java -cp build/classes/java/main io.fginc.legio.chaos.Endurance 86400 /tmp/legio-endurance-24h
```

The first argument sets the load duration in seconds, excluding preparation and the final reread.
The results directory must be new. Each client writes to a unique key, reads from
another member on success, then waits two seconds. The five clients keep their
acknowledgments in the `.acked` files. After convergence, each one rereads all its witnesses
from the first member. The TSV logs record the UTC instant, the number of the member
(starting from zero), the command, the key, the success and the value. The Docker JSONL records cover
the startup, the load about every minute, the convergence and the end of the verifications.

The `SUCCESS` file appears only after a complete verification and the stop of the bench.
A read that is impossible, absent or different makes the verification fail. Writes without
confirmation are counted separately, because their effect is unknown. Also check how often they occur
to assess availability. The witnesses accumulate in the cluster on purpose, with
about 216,000 keys in 24 hours at this rate. A short exercise uses the same verifications,
for example with `10` instead of `86400` and another folder.

The partition and restart scenarios described above are run separately.
