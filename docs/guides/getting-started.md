[Legio guides](../README.md) / Getting started · [Français](getting-started.fr.md)

<!-- Keep in sync with getting-started.fr.md. -->

# Start your first cluster

Two Legio servers start on your machine with Docker Compose. You write a value through one, read it through the other, then stop a server and check that the value is still there. It takes about five minutes.

You need [Docker](https://docs.docker.com/get-started/get-docker/) with Compose, `curl`, and ports 8080 and 8081 free on your machine. The same steps work [without Docker](#without-docker), with the release archives.

This guide creates a test cluster. To keep the data in an existing cluster, follow the [upgrade from 0.10.0 to 0.11.0](upgrade.md).

With a JDK 25, you can also start without Docker. Try [a shared map](getting-started-map.md) or [a Monte Carlo estimate of π](getting-started-compute.md).

## 1. Start two servers

```sh
curl -fsSLO https://raw.githubusercontent.com/fg1nc/legio/main/docker/quickstart.yaml
docker compose -f quickstart.yaml up -d --wait
```

The second command returns when both servers are ready. The file pins the version of both containers. For 0.11.0 the image is `ghcr.io/fg1nc/legio:0.11.0`. `server-1` answers on port 8080 and `server-2` on port 8081. Both ports are open on your machine only.

Each server is a member of the cluster. It holds part of the data and serves the HTTP API and the web console. Neither one leads the other.

## 2. Write through one server, read through the other

```sh
curl -X PUT --data world http://localhost:8080/maps/greetings/hello
curl http://localhost:8081/maps/greetings/hello
```

The second command prints `world`. The map `greetings` is created by the first write.

Ask either server for the state of the cluster to see where the value is.

```sh
curl "http://localhost:8080/info?format=text"
```

```text
Cluster 'quickstart', version 0.11.0, 271 partitions, 1 backup, redundancy SAFE
  MEMBER                            ROLE  STATE  PRIMARIES  BACKUPS  ENTRIES  BYTES  BACKUP ENTRIES  BACKUP BYTES
  172.22.0.2:5701 (eacba79c)        data  ALIVE        153      118        1   14 B               0           0 B
  172.22.0.3:5701 (0eb4054a) local  data  ALIVE        118      153        0    0 B               1          14 B
  MAP        ENTRIES  BYTES
  greetings        1   14 B
```

Your addresses and identifiers differ, and the real output has two more columns. Here is how to read it.

- **271 partitions.** The key `hello` belongs to one of them. Each server is the primary for some partitions and keeps a backup copy of the others.
- **`ENTRIES` and `BACKUP ENTRIES`.** One server holds the value, the other holds its backup copy. The server that receives a request passes it on to the primary of the key.
- **`redundancy SAFE`.** Every partition has its backup copy on another member.

## 3. Watch the cluster

Open <http://localhost:8080/>. Every server serves **Legio Observatory** on its HTTP port, read-only. Its labels are in French for now.

- **Accueil** (home) says “Tout va bien” (all is well) and shows two active members.
- **Membres** lists both servers with their primary partitions and their copies.
- **Données → Maps → greetings** shows the key `hello` and its value `world`.

## 4. Stop a server

```sh
docker compose -f quickstart.yaml stop server-1
curl http://localhost:8081/maps/greetings/hello
```

The value is still `world`. The remaining server held a copy of every partition and becomes the primary for all of them. Run `curl "http://localhost:8081/info?format=text"` again. The redundancy is now `AT_RISK`, because only one copy of the data is left, and the stopped server is listed as `LEFT`.

Start the server again and wait until the backup copies are rebuilt.

```sh
docker compose -f quickstart.yaml start server-1
curl http://localhost:8081/health/safe/60
```

The second command waits up to 60 seconds and prints `SAFE`. The value can be read on port 8080 again. In this trial the servers keep nothing on disk. The restarted server therefore joins the cluster under a new identifier, and the old one stays listed as `LEFT` for a while.

## Stop the cluster

```sh
docker compose -f quickstart.yaml down
```

The data of this trial lived in memory and goes away with the containers. To get it back after a full stop, follow the [persistence guide](persistence.md).

## Next steps

- **Use Legio from Java.** [Pick your modules](modules.md), then [share data](data.md) and [distribute a computation](compute.md).
- **Deploy.** [Define the trusted nodes](trusted-nodes.md) and [install Legio on Kubernetes](kubernetes.md). The file `quickstart.yaml` is for a trial on one machine. Its cluster secret is public and the API has no token.
- **Understand an unexpected state.** Read the [troubleshooting guide](operations.md).

## Without Docker

Download the `legio-server` and `legio-console` archives of [release 0.11.0](https://github.com/fg1nc/legio/releases/tag/v0.11.0) for your system and unpack them. Java is included.

| System | Server launcher |
| --- | --- |
| Linux | `legio-server/bin/legio-server` |
| macOS | `legio-server.app/Contents/MacOS/legio-server` |
| Windows | `legio-server\legio-server.exe` |

The `legio-console` launchers follow the same pattern. Put them in your `PATH` or call them by their full path. The packages carry no publisher signature, so macOS and Windows may ask you to confirm the first launch. Windows is supported [for development, not for production](../reference/windows.md).

Run each server in its own terminal. Wait until the first one prints `ready` before you start the second.

```sh
legio-server --port=5701 --http-port=8080 --seeds=127.0.0.1:5701,127.0.0.1:5702
legio-server --port=5702 --http-port=8081 --seeds=127.0.0.1:5701,127.0.0.1:5702
```

Steps 2 and 3 work as they are. In step 4, stop the first server with Ctrl-C and run its command again to restart it. Each server names both addresses: the one you restart then joins the cluster instead of starting alone. It takes its identifier back, kept under `~/.legio`, so it leaves no old `LEFT` line.

The console joins the same cluster from a third terminal. It reads and writes without holding data.

```sh
legio-console --seeds=127.0.0.1:5701,127.0.0.1:5702
```

```text
legio> get greetings hello
world
legio> members
127.0.0.1:5701 (5a2cbb9e) data ALIVE {http.url=http://127.0.0.1:8080/, legio.type=Server}
127.0.0.1:5702 (959d920b) data ALIVE {http.url=http://127.0.0.1:8081/, legio.type=Server}
127.0.0.1:5703 (a5b907ac) lite (this node) ALIVE {legio.type=Console}
legio> quit
```

The console is the third member, with the `lite` role. The command `where greetings hello` names the member that holds the primary copy of the key, and `help` lists the other commands.

## Connect several machines

On every machine, use the same Legio version, a common cluster name and the same secret. Generate the secret once with `openssl rand -base64 32` and hand it out over a secure channel. In the examples below, only the account that runs Legio can read the local file. Start from new terminals and give each member its own data directory. The commands use the `legio-console` launcher of the archives, installed on each machine as in [Without Docker](#without-docker). The `--data` option turns the console into a member that holds data, with no server.

### On the local network

```bash
export LEGIO_CLUSTER_NAME=workshop
export LEGIO_CLUSTER_SECRET="$(cat /etc/legio/cluster.secret)"
legio-console --data
```

Without a secret or TLS, a member listens on the loopback interface only by default. With these settings, make sure that only trusted machines can reach the cluster port. IPv4 announcements use UDP multicast `239.255.76.73:54327` on the local network. Members talk to each other over TCP, from port `5701` upwards. Wi-Fi isolation, a container network or a router can block discovery. In that case, give addresses as shown below.

### Between two sites or over the Internet

Connect the machines with a private VPN and restrict the cluster port to the authorised members. The secret authenticates the members. To encrypt the traffic in Legio itself, also set up [mTLS between nodes](../reference/security.md#security). Do not expose the cluster port to the whole Internet.

Machines A, B and C have the VPN addresses `10.8.0.11`, `10.8.0.12` and `10.8.0.13`. Adapt the first line on each machine. Port `5701` must be free, otherwise Legio may pick the next one.

```bash
address=10.8.0.13
export LEGIO_CLUSTER_NAME=workshop
export LEGIO_CLUSTER_SECRET="$(cat /etc/legio/cluster.secret)"
export LEGIO_BIND_ADDRESS="$address"
export LEGIO_PUBLIC_ADDRESS="$address"
export LEGIO_SEEDS=10.8.0.11:5701,10.8.0.12:5701
legio-console --data
```

Seed addresses turn multicast off by default. A DNS name that resolves to several addresses works too. At startup, C contacts A and B. One answer is enough to get a first list of members. After that, SWIM probes the members and exchanges the lists at regular intervals. A and B have no leading role.

Every node must be able to reach the address and port announced by every other member directly. `LEGIO_BIND_ADDRESS` names a local interface. `LEGIO_PUBLIC_ADDRESS` is the announced address, without a port. Behind a router, setting this address creates no port forwarding.

If nobody answers, the member may start alone and try again later. Before you write, check `members` and `info` in each console. In this example, the three members must be listed as `ALIVE`. Then check a write and its read from another machine with `put greetings hello world` and `get greetings hello`.

### Two networks behind NAT routers and a public server

Take ten members on site A, ten on site B and one server that both sites can reach. The server can provide the list of members. Legio’s TCP transport then opens a connection to the recipient on demand. The discovery server relays neither data nor computations, and Legio creates no tunnel between the sites.

With no route between A and B, the members can see each other and report `ready=true` while partition copies are still waiting. Outgoing connections from both sites to the server are not enough.

To connect the 21 members, choose one of these setups.

- Install a mesh VPN on every machine. Announce its unique VPN address and allow TCP on the cluster port between the 21 addresses. This option also works when both local networks use the same private range.
- Connect the sites with two VPN gateways. Plan distinct subnets and routes in both directions between A, B and the server. If the server also routes the VPN, its failure cuts that path and the traffic between sites shares its bandwidth.

In the first case, for example, use `10.8.0.1` for the server, `10.8.0.11` to `10.8.0.20` for A and `10.8.0.21` to `10.8.0.30` for B. In the previous block, replace `address` with the member’s own VPN address and set the same contacts everywhere.

```bash
export LEGIO_SEEDS=10.8.0.1:5701,10.8.0.11:5701,10.8.0.21:5701
```

Before going live, check that each member can contact the 20 others on their announced address, including from B to A and from the server. Wait for the migrations to finish and check the redundancy. Test reads and writes across sites, then measure the latency with the replication and the computations you plan to run. Discovering a member guarantees neither that its partitions are available nor that the cluster survives the loss of a whole site.

[Troubleshoot a start-up problem](operations.md) · [Next: choose the consistency](data.md)
