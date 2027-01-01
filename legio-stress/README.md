<!-- Keep in sync with README.fr.md. -->

# legio-stress

[Français](README.fr.md)

The load test bench for release candidates: a real cluster of virtual machines, an increasing HTTP
load, failures, then a report compared with that of the previous version. Neither a library
nor a published artifact.

- **Machines**: 3 Debian VMs created by Vagrant ([`vagrant/`](vagrant/Vagrantfile)), 4 `legio-server`
  per VM, started by systemd from the Docker image of the tested version. The cluster secret and the
  HTTP token are drawn at each trial. `LEGIO_HOST` names the VM: the copies of a partition are
  on different VMs.
- **Client**: the host machine, outside the cluster. It sends the load and causes the failures.
- **Providers**: Hyper-V (Windows, by default), VirtualBox, Parallels.

## On a Mac or on Linux

You need Java 25, Vagrant, and VirtualBox 7.1 or later (Apple silicon included), or Parallels Desktop with
`vagrant plugin install vagrant-parallels`. At least 16 GiB of memory.

```bash
brew install --cask vagrant virtualbox
scripts/stress/local.sh                                  # 30 minutes, all the failures
scripts/stress/local.sh --duration 10m --faults none     # shorter, without failures
```

The script builds the image for the processor of the machine, chooses the size of the VMs from the total
memory, runs the trial and destroys the VMs. The report is in `build/stress/<date>/report.md`.

| Total memory | Per VM | Servers per VM |
|---|---|---:|
| 48 GiB or more | 4 vCPU, 6 GiB | 4 |
| 24 GiB or more | 2 vCPU, 4 GiB | 3 |
| 16 GiB or more | 2 vCPU, 3 GiB | 2 |

| Variable | Effect |
|---|---|
| `VAGRANT_DEFAULT_PROVIDER` | `virtualbox` or `parallels`, otherwise the first one found |
| `LEGIO_STRESS_MEMORY_MB`, `LEGIO_STRESS_CPUS`, `LEGIO_STRESS_SERVERS` | Size of the VMs and number of servers |
| `LEGIO_STRESS_KEEP=1` | Keeps the VMs after the trial |

Compare only trials from the same machine and of the same size: a laptop does not give the
throughput of a machine reserved for trials.

## With Docker, lighter

The same load, the same network failures and the same report, in containers. You need Java 25 and
Docker, with about 5 GiB of memory instead of 9 to 18 for the VMs.

```bash
scripts/stress/docker.sh                                      # 10 minutes, three failures
scripts/stress/docker.sh --faults partition --duration 5m     # the network partition alone
```

By default: three "machines" of two servers, 768 MiB per container (`--container-memory-mb`).
Differences with the VMs:

- network: real TCP connections, one interface and one address per container, but a single kernel for
  all, without a virtual network card. Neither this mode nor the VMs of a single PC test a physical network;
- `partition`: same iptables rules, in each container;
- `vm-crash`: the containers of a machine are killed together, but the kernel and its disk cache
  survive: this is not a power cut;
- `clock-skew`: on request (`--faults clock-skew`), with `libfaketime`, which slows down the reading of the time:
  do not compare the throughput of this trial with the others;
- `disk-full`: ignored, the containers share the disk of the host.

Only the trial on VMs authorizes a release. [`stress-docker.yml`](../.github/workflows/stress-docker.yml)
runs a short trial on the PRs that change the bench.

## Without a virtual machine or Docker

To develop the bench itself: local processes, with `vm-crash` and `rolling-restart` only. On
Windows, a restart is an abrupt stop, and the CPU and the memory are not measured.

```bash
./gradlew :legio-server:installDist :legio-stress:installDist
legio-stress/build/install/legio-stress/bin/legio-stress run --version dev --provider local \
  --distribution legio-server/build/install/legio-server --servers 1 --duration 150s \
  --steps 2,4 --step-length 15s --fault-length 10s --faults vm-crash,rolling-restart
```

## Course of a trial

1. Steps of concurrent clients, without failures: the highest throughput gives the saturation.
2. Plateau at this level. The failures follow one another: order, moments and victims come from the seed.
3. Stop of the load, return of all the members and of the `SAFE` state, then reread of each confirmed
   write with the checker of [`legio-chaos`](../legio-chaos/README.md). At most 32
   rereads at a time.

| Failure | Effect |
|---|---|
| `vm-crash` | A VM is cut off without a clean stop, then started again |
| `partition` | No more traffic between two VMs (iptables) |
| `rolling-restart` | Each server restarts in turn, once the cluster is `SAFE` |
| `disk-full` | The bench checks the copies before it fills the data disk of a VM. After the space is freed, it repairs the servers of this VM one by one and checks the return to `SAFE`. |
| `clock-skew` | The clock of a VM moves forward (90 s by default), NTP off |

**Recovery after the disk was full.** A journal that has failed refuses writes until the server restarts. The cluster can therefore stay `AT_RISK` until the last journal is repaired. For this scenario, the bench requires at least one backup copy and a `SAFE` cluster before it fills the disk.

Between the restarts, the bench checks the local metrics of each server. All of them must be ready, see all the members, have a placement on distinct hosts and serve the persistent maps without a declared loss. Only the servers of the affected VM that are still waiting for their restart may report missing copies. If a server already restarted does not recover its copies, the bench stops before the next one. The `rolling-restart` scenario still requires `SAFE` before each stop.

## Options of `run`

| Option | Default | Effect |
|---|---|---|
| `--version` | required | Version written in the report |
| `--duration` | `30m` | Total load, steps included |
| `--steps`, `--step-length` | `8,16,32,64,128`, `60s` | Clients of each step and duration of a step |
| `--faults` | all five | List, or `none` |
| `--fault-length`, `--clock-skew` | `60s`, `90` | Duration of a failure, offset in seconds |
| `--shuffle`, `--seed` | `true`, drawn | Order drawn from the seed |
| `--servers`, `--backups` | `4`, `2` | Servers per VM, backup copies |
| `--consistency` | `QUORUM` | Level of the verified writes |
| `--witness-writers`, `--witness-pause-ms` | one per server, `50` | Verified writers |
| `--keys`, `--value-bytes`, `--file-bytes` | `10000`, `1024`, `65536` | Size of the data |
| `--mix` | see `Workload.Op` | Weight of the operations, for example `map.put=50,file.rw=0` |
| `--recovery-timeout`, `--sample-every` | `5m`, `30s` | Wait for `SAFE`, sampling of the CPU and the memory |
| `--baseline` | none | Reference `stress.properties` |
| `--max-drop`, `--max-rise`, `--floor-us` | `15`, `30`, `2000` | Accepted throughput drop and p99 rise (%), ignored rise (µs) |
| `--out` | `build/stress` | Folder of the report |

Exit codes: `0` success, `1` lost write, failure scenario that did not succeed, or error, `2` performance regression
only, `64` invalid arguments.

## On Windows

Prepare the machine once:

1. Hyper-V turned on, with the "Default Switch", Java 25 and Vagrant: `winget install Hashicorp.Vagrant`.
2. An administrator account: the bench creates VMs and cuts their power.
3. Optional variables: `VAGRANT_HOME` and `VAGRANT_DOTFILE_PATH`, to put the images and the state
   of the VMs on another disk.

Then, in PowerShell, at the repository root:

```powershell
$env:VAGRANT_CWD = "$PWD\legio-stress\vagrant"
$env:VAGRANT_DEFAULT_PROVIDER = "hyperv"
$banc = ".\legio-stress\build\install\legio-stress\bin\legio-stress.bat"

.\gradlew.bat :legio-server:jibBuildTar :legio-stress:installDist
& $banc plan --shrink true --env plan.env
Get-Content plan.env | ForEach-Object { $nom, $valeur = $_ -split '=', 2; Set-Item "env:$nom" $valeur }

vagrant up
& $banc run --version X.Y.Z-RCn --servers $env:LEGIO_STRESS_SERVERS
vagrant destroy --force
```

`plan` compares the requested size with the free memory, minus a reserve of 4 GiB. With `--shrink true`, it
reduces the VMs and their number of servers if memory is short; without this option, it refuses. In both
cases, it refuses below 3 GiB per VM: you need at least 13 GiB free, and 22 GiB for the planned
size.
