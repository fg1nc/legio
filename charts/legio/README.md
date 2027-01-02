<!-- Keep in sync with README.fr.md. -->

# `legio` Helm chart

[Français](README.fr.md)

Deploys a Legio cluster in Kubernetes: `legio-server` pods (data members) that find each other on their own,
replicate the data between them and expose the HTTP API of `legio-server`.

## Install

The cluster must be able to read the image published by Jib. Without a cluster secret or TLS,
the pods refuse to start. The commands below create a secret shared by the members.

From the root of the repository, set `image` to your registry. The tag identifies the compiled commit.

```bash
image=registry.example.com/legio-server
tag=$(git rev-parse --short HEAD)
./gradlew :legio-server:jib --image="$image:$tag"
kubectl create secret generic legio-cluster --from-literal=secret="$(openssl rand -base64 32)"
helm install grid charts/legio \
  --set image.repository="$image" --set-string image.tag="$tag" \
  --set security.clusterSecret.secretName=legio-cluster
kubectl rollout status statefulset/grid-legio
```

The notes displayed after the installation give the address of the API and the variables that an
embedded application needs to join the cluster.

```bash
kubectl port-forward service/grid-legio 8080:8080
curl localhost:8080/members
curl -X PUT --data world localhost:8080/maps/demo/hello
curl localhost:8080/maps/demo/hello
```

## What the chart creates

| Resource | Name | Role |
|---|---|---|
| StatefulSet | `<release>-legio` | Pods with stable names (`grid-legio-0`, `-1`…), started in parallel (`podManagementPolicy: Parallel`) |
| Headless Service | `<release>-legio-headless` | Discovery: the name resolves to the IP of **every** pod, ready or not (`publishNotReadyAddresses`); it is the `LEGIO_SEEDS` of each node |
| Service | `<release>-legio` | HTTP API (`/maps`, `/members`, `/health`), spread over the ready pods |
| PodDisruptionBudget | `<release>-legio` | A node drain removes only one pod at a time (`maxUnavailable: 1`) |
| PersistentVolumeClaim | `blocks-<release>-legio-<n>` | Only with `files.store=disk`: one volume per pod for the file blocks |
| PersistentVolumeClaim | `maps-<release>-legio-<n>` | Only with `persistence.maps`: one volume per pod for the journals of the persistent maps and the cluster backups |

Each pod receives:

| Variable | Value |
|---|---|
| `LEGIO_CLUSTER_NAME` | `legio.clusterName`, by default the name of the release (two releases never merge) |
| `LEGIO_SEEDS` | `<release>-legio-headless.<namespace>.svc.<clusterDomain>:<clusterPort>` |
| `LEGIO_MULTICAST` | `false` (multicast does not cross the pod network) |
| `LEGIO_PUBLIC_ADDRESS` | IP of the pod (downward API `status.podIP`) |
| `LEGIO_PORT`, `LEGIO_HTTP_PORT` | `legio.clusterPort` (5701), `legio.httpPort` (8080) |
| `LEGIO_HTTP_BIND_ADDRESS` | `0.0.0.0`: the probes and the Service reach the pod by its address, with or without a token |
| `LEGIO_HTTP_PROBE_PORT` | `legio.probePort` (8081): the port of the probes, which has connections of its own |
| `LEGIO_HTTP_ADVERTISE` | `legio.httpAdvertise`, by default `<pod>.<release>-legio-headless.<namespace>.svc.<clusterDomain>:<httpPort>`: the address of the pod's console, published to the other members so that each console links to the others |
| `LEGIO_BACKUP_COUNT`, `LEGIO_PARTITION_COUNT` | `legio.backupCount` (1), `legio.partitionCount` (271) |
| `JAVA_TOOL_OPTIONS` | DNS cache of the JVM at `jvm.dnsCacheTtlSeconds` (5 s) + `jvm.extraOptions` |

**Probes**: `startupProbe` and `livenessProbe` on `/health/live`, `readinessProbe` on
`/health/safe/1` (complete report and SAFE redundancy), never refused with a 429: only the waits
longer than 5 s, like that of the preStop hook, are limited, to 2 at a time per calling address. They go through
`legio.probePort`, in plain HTTP, with connections separate from those of the API clients. No
Service publishes this port. With an image that does not know it, set `legio.probePort: 0`: the probes then go through
the API. **Shutdown**: on SIGTERM, the node hands its partitions over to the others before it exits; `terminationGracePeriodSeconds` (60 s) bounds this transfer.
Increase it with the volume of data per node.

## Change the Legio version

Two versions with different protocols do not share a cluster, like 0.10.0 and 0.11.0. A plain `helm upgrade` to
the other image then stops at the first pod: it does not start, and the others keep their version and their data. Follow the
[upgrade page](../../docs/guides/upgrade.md#upgrade), which first deletes the StatefulSet and keeps the volumes.

## Main values

All the values are described in [`values.yaml`](values.yaml) and checked by
[`values.schema.json`](values.schema.json) (an unknown key under `legio`, `image`, `service`… is
refused).

| Value | Default | Role |
|---|---|---|
| `replicaCount` | `3` | Number of pods; above `legio.backupCount` |
| `image.repository`, `image.tag` | `legio-server`, `appVersion` | `legio-server` image |
| `legio.clusterName` | name of the release | `LEGIO_CLUSTER_NAME` |
| `legio.jmx` | `false` | `true` registers the MBeans in the JVM of the pod, without opening a remote JMX port |
| `legio.ui` | `true` | `false` turns off the web console of all the pods (`LEGIO_UI`); the HTTP API, `/metrics` and the probes remain |
| `legio.backupCount` | `1` | Backup copies of each entry |
| `legio.partitionCount` | `271` | Never change it on a running cluster |
| `legio.httpAdvertise` | stable DNS name of the pod | URL (`https://legio.example.com/$(LEGIO_POD_NAME)/`) or `host[:port]` of the console of each pod, for example behind an ingress; `$(LEGIO_POD_NAME)` becomes the name of the pod. By default, the links between consoles work only from inside the Kubernetes cluster |
| `clusterDomain` | `cluster.local` | DNS domain of the Kubernetes cluster |
| `resources` | 250m CPU requested, without a limit; 1 Gi (request = limit) | The Java heap is 70% of the memory limit (`-XX:MaxRAMPercentage=70` in the image) |
| `jvm.extraOptions` | empty | Additional JVM options; does not replace the two options of the image. A garbage collector given here (`-XX:+UseZGC`) replaces G1, the choice of the image |
| `extraEnv` | `[]` | Additional environment variables (`EnvVar` objects) |
| `service.type`, `service.port` | `ClusterIP`, `8080` | Service of the HTTP API |
| `terminationGracePeriodSeconds` | `60` | Time given to the transfer of the partitions at shutdown |
| `minReadySeconds` | `10` | Pause between two pods of a rolling update |
| `readinessGates` | `[]` | Additional conditions set by an external controller |
| `podDisruptionBudget.enabled`, `.maxUnavailable` | `true`, `1` | At most `legio.backupCount` (otherwise the rendering fails) |
| `podAntiAffinity` | `soft` | `soft` (preferred), `hard` (required: as many nodes as pods) or `none` |
| `podAntiAffinityTopologyKey` | `kubernetes.io/hostname` | Per host; `topology.kubernetes.io/zone` to spread by zone |
| `affinity` | `{}` | Complete `affinity` object, replaces the preset above |
| `topologySpreadConstraints` | `[]` | Spread constraints; the pod selector is added if it is missing |
| `topology.enabled` | `true` | Declares the Kubernetes node of the pod (`spec.nodeName`) as the host (`LEGIO_HOST`) and its zone (`LEGIO_ZONE`): the copies of a partition go to different nodes, then different zones, see [Topology](#topology) |
| `topology.zone` | empty | Zone of all the pods of the release (one release per zone); empty: that of the pod's label |
| `topology.zoneLabel` | `true` | Reads the zone from the `topology.kubernetes.io/zone` label of the pod (downward API, without RBAC) |
| `nodeSelector`, `tolerations`, `priorityClassName` | empty | Placement of the pods |
| `podSecurityContext`, `securityContext` | uid 1000, read-only root | See below |
| `files.store` | `memory` | `LEGIO_FILES_STORE`: file blocks in the heap (`memory`) or on one persistent volume per pod (`disk`), see [Blocks on disk](#blocks-on-disk) |
| `files.dir` | `/var/lib/legio/blocks` | `LEGIO_FILES_DIR` and mount point of the volume (absolute path, not under `/tmp`) |
| `files.maxBytes` | empty (in memory: half of the heap; on disk: no limit) | `LEGIO_FILES_MAX_BYTES`: maximum bytes of blocks per pod (`90g`, `2t`…), in both modes |
| `files.minCopies` | empty (all the possible copies) | `LEGIO_FILES_MIN_COPIES`: copies written before an upload is confirmed, at most `LEGIO_BACKUP_COUNT + 1` |
| `files.persistence.size`, `.storageClassName` | `10Gi`, default class | Volume of each pod in `disk` mode |
| `files.persistence.accessModes`, `.annotations` | `[ReadWriteOnce]`, `{}` | Access modes and annotations of the PersistentVolumeClaims |
| `offHeap.maps` | `[]` | `LEGIO_OFFHEAP_MAPS`: names or `x*` prefixes of the maps kept off-heap, see [Off-heap maps](#off-heap-maps) |
| `offHeap.maxBytes` | empty (**no limit**) | `LEGIO_OFFHEAP_MAX_BYTES`: maximum native memory per pod (`1600m`…), outside the heap: set it, see [Off-heap maps](#off-heap-maps) |
| `persistence.maps` | `[]` | `LEGIO_PERSISTENT_MAPS`: names or `x*` prefixes of the maps kept on disk, see [Persistent maps](#persistent-maps); empty: none, no volume |
| `persistence.sync` | `interval` | `LEGIO_PERSISTENCE_SYNC`: `always`, `interval` (every 100 ms) or `none` |
| `persistence.recoveryTimeoutSeconds` | `300` | `LEGIO_PERSISTENCE_RECOVERY_TIMEOUT_MS` (in seconds here): wait for the other pods after a full stop |
| `persistence.mountPath` | `/var/lib/legio/persistent` | Mount point of the volume: journals in `maps/` (`LEGIO_PERSISTENCE_DIR`), cluster backups in `backups/` (`LEGIO_BACKUP_DIR`) |
| `persistence.size`, `.storageClassName`, `.accessModes`, `.annotations` | `10Gi`, default class, `[ReadWriteOnce]`, `{}` | Volume of the maps of each pod |

## Off-heap maps

The maps of `offHeap.maps` keep their entries in native memory, outside the Java heap: the garbage
collector does not scan them, so a pod holds gigabytes with a small heap and short pauses.
The image includes the `legio-offheap` module (Java 25).

> **Warning: without `offHeap.maxBytes`, this memory has no limit of its own.** It does not count
> in the heap, which the image sets to 70% of `resources.limits.memory` (an option of the `java`
> command, which `jvm.extraOptions` does not replace): it must fit in the remaining 30%, with the
> threads and the buffers. Maps that grow without a limit get the pod killed by the kernel
> (`OOMKilled`). Set `offHeap.maxBytes` to about one fifth of the memory limit of the pod
> (8 GiB: `1600m`).

```bash
helm install grid charts/legio --set 'offHeap.maps={sessions,cache-*}' \
  --set offHeap.maxBytes=1600m --set resources.limits.memory=8Gi --set resources.requests.memory=8Gi
```

At the limit, a map that has a `maxSize` evicts entries; the others refuse the write with a
message that says so.

## Blocks on disk

> **Before a full stop**, for example a scale-down to zero pods or an uninstall,
> copy the files to keep out of the cluster. In V1, the metadata of the directory tree
> disappears with the last pod. Even if you keep all the volumes of blocks and of
> persistent maps, the files stay inaccessible after the restart.

By default, the 4 MiB blocks of the `LegioFiles.on(legio, ...)` trees stay in the Java heap of the pods
(and count in `resources.limits.memory`). With `files.store=disk`, each pod writes them to
`files.dir`, on its own PersistentVolumeClaim (`volumeClaimTemplate` `blocks`, claim
`blocks-<release>-legio-<n>`). The chart sets `LEGIO_NODE_ID` to the name of the pod: a pod that is restarted or
moved keeps its identity **and** finds its blocks again, without copying them back from the other members.
Without a persistent volume, it would keep its identity but lose its blocks, so the `disk` mode exists
only with this volume.

```bash
helm install grid charts/legio --set files.store=disk \
  --set files.persistence.size=100Gi --set files.persistence.storageClassName=ssd \
  --set files.maxBytes=90g
```

- Keep `files.maxBytes` below the size of the volume: beyond it, the write of the file fails cleanly
  instead of filling the disk. The volume contains only the blocks: the maps stay in memory.
- `fsGroup: 1000` (`podSecurityContext`) makes the volume writable by the pod; the root stays
  read-only.
- The claims survive `helm uninstall` and a reduction of `replicaCount` (StatefulSet
  behavior): delete them by hand to free the disks,
  `kubectl delete pvc -l app.kubernetes.io/instance=<release>`.
- Kubernetes refuses to change the `volumeClaimTemplates` of a StatefulSet. To move an installed
  release from `memory` to `disk` (or to change `size`, `storageClassName`): delete the StatefulSet
  without its pods (`kubectl delete statefulset <release>-legio --cascade=orphan`), then run
  `helm upgrade`; then replace the pods one by one (`kubectl delete pod`, and wait until the pod is
  ready again) so that they take their volume. To grow an existing volume, go through its
  PersistentVolumeClaims (`kubectl edit pvc`, if the StorageClass allows it).
- Advanced settings (`LEGIO_FILES_SYNC`, `LEGIO_FILES_SCRUB_RATE`): through `extraEnv`, see the
  [reference guide](../../docs/reference/files.md#blocks-on-disk).

## Resume a batch on another pod

Name three pods as fixed voters. Another pod can then
[finish a batch](../../legio-batch/README.md#resume-a-batch-on-another-coordinator) whose coordinator has disappeared.

```yaml
extraEnv:
  - name: LEGIO_CP_VOTERS
    value: grid-legio-0,grid-legio-1,grid-legio-2
```

Replace `grid` with the name of your release. Always keep these three pods. An application that joins
the cluster as a member declares the same list.

## Persistent maps

With `persistence.maps`, each pod journals its copies of the named maps on its own
PersistentVolumeClaim (`volumeClaimTemplate` `maps`, claim `maps-<release>-legio-<n>`), under its pod
name (`LEGIO_NODE_ID`). A restarted pod finds its copies again; after all the pods have stopped
(deletion of the release, failure of the Kubernetes cluster), each pod waits for those it was
running with, for at most `persistence.recoveryTimeoutSeconds`, then the persistent maps are served without
losing any confirmed write. The pods start in parallel (`podManagementPolicy: Parallel`): they
find each other without waiting for `pod-0`.

```bash
helm install grid charts/legio --set 'persistence.maps={orders,session-*}' \
  --set persistence.size=50Gi --set persistence.storageClassName=ssd
```

- **During the wait**, a pod is not ready and serves no partition. `GET /cluster/persistence`
  says which pods it is waiting for; if some pods never come back, the partitions whose copies were all
  on them stay unavailable until `POST /cluster/persistence/accept-loss`.
- **Backup**: `legio backup nightly` (or `POST /cluster/persistence/backup?name=nightly`, operator
  token) writes a consistent copy of all the persistent maps to `backups/nightly` on the
  volume **of the pod that receives the request**. The cluster refuses writes during the copy, in
  `PASSIVE` mode. Keep this backup outside the cluster.
- **Restore**. Copy the folder to the target pod, then send `legio restore nightly` to
  that same pod. You need the same number of partitions, matching persistent maps and
  the same keys for the encrypted maps. The restore merges the entries. To get back
  exactly the backup, start from an empty installation.
- The claims survive `helm uninstall`: a release reinstalled under the same name finds its
  maps again. To start from scratch, delete the `maps-*` claims. As with `files.store=disk`, to add
  or change this volume on an installed release, run `kubectl delete statefulset <release>-legio --cascade=orphan`,
  then `helm upgrade`, then replace the pods one by one.

### Transfer a backup between two releases

In the current namespace, after a backup on `source-legio-0`, export the archive
to a private and empty local directory. On `target-legio-0`, create a new folder, then
compare the digests of the files before you start the restore. Use only
an archive that comes from your own backup and was kept on trusted storage.

```bash
set -eu
umask 077
kubectl exec source-legio-0 -- sh -ec 'cd /var/lib/legio/persistent/backups/nightly && sha256sum *' >source.sha256
kubectl exec source-legio-0 -- sh -ec 'cd /var/lib/legio/persistent/backups/nightly && tar cf - .' >nightly.tar
kubectl exec -i target-legio-0 -- sh -ec '
  umask 077
  mkdir -p /var/lib/legio/persistent/backups
  cd /var/lib/legio/persistent/backups
  mkdir nightly
  cd nightly
  tar xf -
  sha256sum *
' <nightly.tar >target.sha256
cmp source.sha256 target.sha256
```

The [Kubernetes scenario](../../docs/guides/kubernetes.md) also checks the content of the map
on another pod after the restore.

## Topology

Each pod declares its host, the Kubernetes node that runs it (`spec.nodeName` through the downward
API), and its zone. Legio then places the copies of a partition on different nodes,
then in different zones: the loss of a node or of a whole zone takes away only one copy of
each partition, if `legio.backupCount` is at least 1 and there are enough nodes and zones.

- **Zone.** The downward API does not read the labels of the node, and reading them from the pod would require
  an RBAC right on the nodes. The chart therefore reads the `topology.kubernetes.io/zone` label **of the pod**:
  Kubernetes copies it there from the node with the `PodTopologyLabelsAdmission` feature (1.33 and
  later). Without that feature, the label is missing, the zone stays undeclared and the copies only go
  to different nodes. Other choices: `topology.zone` (one release per zone, with a
  `nodeSelector` on the zone), or `LEGIO_ZONE` through `extraEnv`.
- To have different nodes, keep `podAntiAffinity` (`soft` by default) and, for the
  zones, a `topologySpreadConstraints` constraint on `topology.kubernetes.io/zone`.
- `GET /info` (`placement`), the "Topologie" (Topology) card of the web console and the metrics
  `legio_placement_*` say whether the placement follows the topology, and how many partitions have two
  copies on the same node or in the same zone (not enough zones or nodes).
- **Update.** The placement follows the topology only once **all** the pods are declared: during
  the rolling update that adds it, the new pods compute the same table as the old ones.
  When the last pod is replaced, the backup copies are rearranged once (the primaries do not
  move).

## Security

The pods run as uid/gid 1000 (`runAsNonRoot`), without privilege escalation, without any
capability, with the `RuntimeDefault` seccomp profile and a read-only root file
system; `/tmp` is an `emptyDir` (`tmpSizeLimit`, 64 Mi). No ServiceAccount token is
mounted: `legio-server` does not call the Kubernetes API. Checked with the Jib image under Docker
(`--read-only --tmpfs /tmp --user 1000:1000 --cap-drop ALL`): startup, write, read, clean shutdown.

By default, the chart draws a random cluster secret (48 characters) into the Secret
`<release>-legio-cluster-secret`, kept from one upgrade to the next and by `helm uninstall`
(`helm.sh/resource-policy: keep`): only the pods that read it join the cluster. Without a cluster
secret or TLS, the pods would refuse to start: the chart refuses this at once, except with
`security.insecure=true`. The traffic between nodes stays in clear as long as TLS is not enabled. Each
secret is mounted as a file under `/etc/legio/secrets` (readable by group 1000 only) and
named by a `LEGIO_*_FILE` variable: no secret is in the environment of the container. The
`security.*` values enable, from existing Secrets:

| Value | Default | Role |
|---|---|---|
| `security.insecure` | `false` | `true`: starts without a secret or TLS (`LEGIO_INSECURE`). **Any host that reaches the cluster port can then join the cluster and run code in the pods.** Trusted network only |
| `security.tls.enabled`, `.secretName` | `false`, empty | mTLS 1.3 between nodes: the Secret is mounted read-only in `/etc/legio/tls` |
| `security.tls.format` | `pkcs12` | Content of the Secret: `pkcs12` (stores) or `pem` (files from [cert-manager](#cert-manager-certificates)). The keys of the other format are ignored |
| `security.tls.keyStoreKey`, `.trustStoreKey`, `.passwordKey` | `keystore.p12`, `truststore.p12`, `password` | With `pkcs12`, keys of the Secret: the stores and their password |
| `security.tls.certificateKey`, `.privateKeyKey`, `.caKey` | `tls.crt`, `tls.key`, `ca.crt` | With `pem`, keys of the Secret: certificate and its chain, unencrypted private key, authorities |
| `security.tls.peerVerification` | `ca` | `ca`: any certificate signed by the cluster authority; `hostname`: each pod is announced by its DNS name `<pod>.<headless service>.<namespace>.svc.<domain>`, which its certificate must carry |
| `security.tls.http` | `true` | HTTP API over HTTPS with the same certificate; the probes stay in plain HTTP on their port, and switch to HTTPS with `legio.probePort: 0` |
| `security.clusterSecret.secretName`, `.key` | empty, `secret` | `LEGIO_CLUSTER_SECRET`: a pod without this secret does not join the cluster |
| `security.clusterSecret.generate` | `true` | Without `secretName`, the chart creates the Secret that holds the cluster secret; `false`: no secret |
| `security.allowTokensOverPlainHttp` | `false` | The chart refuses HTTP tokens without `security.tls.enabled` and `security.tls.http`; `true` when TLS ends before the pods (ingress, service mesh) |
| `service.allowUnauthenticated` | `false` | The chart refuses a `service.type` of `NodePort` or `LoadBalancer` without an HTTP token; `true` to accept it |
| `networkPolicy.enabled`, `.clusterFrom`, `.httpFrom` | `false`, `[]`, `[]` | NetworkPolicy: cluster port open only to the pods of the release and to `clusterFrom` (lite members of the applications), HTTP port open to `httpFrom` (to everyone if empty). A list in `httpFrom` is enough to create it, even without `enabled`: then also give the lite members in `clusterFrom` and Prometheus in `httpFrom`. The port of the probes is not in it: the kubelet reaches the pods of its node without a rule. The headless Service publishes only the cluster port |
| `security.httpToken.secretName`, `.key` | empty, `token` | `LEGIO_HTTP_TOKEN` gives all rights to the operator. An empty key in the Secret stops the pod at startup: the API is never served without a token when the chart expects one |
| `security.httpClients.secretName`, `.key` | empty, `clients` | `LEGIO_HTTP_CLIENTS` contains the identities, tokens and rights (maps, batches, metrics); empty, same refusal |
| `legio.httpAllowedHosts` | `[]` | Without an HTTP token: host names accepted in addition to IP addresses, `localhost`, and the names of the pod and of the client Service (`LEGIO_HTTP_ALLOWED_HOSTS`), for example that of an ingress |

To limit each client to the maps it is allowed to use, prepare a local file in the
[`LEGIO_HTTP_CLIENTS`](../../docs/reference/security.md#security) format, one line per client. Store it in
a separate Secret. Use HTTPS to protect the tokens in transit.

```bash
kubectl create secret generic legio-clients --from-file=clients=./clients.txt
helm upgrade grid charts/legio --reset-then-reuse-values --set security.httpClients.secretName=legio-clients
```

The chart references the existing Secret. After a rotation, restart the pods with
`kubectl rollout restart statefulset/grid-legio` to read the environment variables again.

### Encryption and cluster secret

```bash
kubectl create secret generic legio-tls --from-file=keystore.p12 --from-file=truststore.p12 --from-literal=password=...
kubectl create secret generic legio-cluster --from-literal=secret="$(openssl rand -base64 32)"
helm install grid charts/legio --set security.tls.enabled=true --set security.tls.secretName=legio-tls \
  --set security.clusterSecret.secretName=legio-cluster
```

**Renew the certificates.** Update the Secret, without restarting the pods. Kubernetes copies the
new version into each pod in about one to two minutes, then each node reads it again within a minute. Keep the same
password: it is read when the pod starts.

```bash
kubectl create secret generic legio-tls --from-file=keystore.p12 --from-file=truststore.p12 --from-literal=password=... \
  --dry-run=client -o yaml | kubectl apply -f -
```

To change the authority or withdraw a compromised key, follow [the steps of the reference](../../docs/reference/security.md#renew-the-certificates).

#### cert-manager certificates

`security.tls.format=pem` reads directly the Secret that cert-manager fills (`tls.crt`, `tls.key`, `ca.crt`), and
follows its renewals without any action from you. This example creates an authority reserved for the `grid` cluster:

```yaml
apiVersion: cert-manager.io/v1
kind: Issuer
metadata: {name: legio-selfsigned}
spec:
  selfSigned: {}
---
apiVersion: cert-manager.io/v1
kind: Certificate
metadata: {name: legio-ca}
spec:
  isCA: true
  commonName: legio-ca
  secretName: legio-ca
  duration: 87600h                    # ten years: see the change of authority below
  privateKey: {algorithm: ECDSA, size: 256, rotationPolicy: Never}
  issuerRef: {name: legio-selfsigned, kind: Issuer}
---
apiVersion: cert-manager.io/v1
kind: Issuer
metadata: {name: legio-ca}
spec:
  ca: {secretName: legio-ca}
---
apiVersion: cert-manager.io/v1
kind: Certificate
metadata: {name: legio-tls}
spec:
  secretName: legio-tls
  commonName: legio
  dnsNames:
    - grid-legio.default.svc.cluster.local
    - "*.grid-legio-headless.default.svc.cluster.local"
  usages: [digital signature, key encipherment, server auth, client auth]
  issuerRef: {name: legio-ca, kind: Issuer}
```

```bash
helm install grid charts/legio --set security.tls.enabled=true --set security.tls.secretName=legio-tls \
  --set security.tls.format=pem
```

- Each node is both server and client: if you give `usages`, keep `server auth` **and** `client auth`.
- The default key format of cert-manager (`PKCS1`) is suitable, and so is `PKCS8`.
- You need an issuer that writes `ca.crt`. An ACME issuer (Let's Encrypt) does not write it, and a public
  authority is not suitable for the connections between nodes.
- **Change the authority.** cert-manager replaces `ca.crt` all at once, with no period during which both authorities are accepted.
  Until all the pods have read the Secret again, about one to three minutes, the old and the new ones cannot
  open new connections between them. The open connections stay in place, but do not restart a pod during that time.
  To avoid this, prepare a Secret whose `ca.crt` contains both authorities and follow the steps of the reference.

A single key store serves all the pods in `ca` mode (same certificate); in `hostname` mode,
a wildcard certificate `*.<headless service>.<namespace>.svc.<domain>` is suitable. See the
"Security" section of the [reference guide](../../docs/reference/security.md#security). With or without these options, do not expose
port 5701 outside the pod network, and limit access with `networkPolicy.enabled` if the namespace is shared.

## Collect the metrics

Each node exposes its own counters on `/metrics`. In Prometheus, target each
pod on the port of the HTTP API. The Service spreads the requests over the pods and would mix
their counters. If HTTPS is enabled, configure the certificate authority and the server
name. If the API is protected, add a line `prometheus:<token>:metrics` to the Secret of
`security.httpClients`, restart the pods, then give this token to Prometheus
([example](../../docs/guides/metrics-grafana.md#allow-prometheus-to-read-the-metrics)).
A client limited to some maps is refused and cannot collect the metrics of the node.

The MBeans of Legio are registered only with `legio.jmx=true`. Collection over HTTP remains available.

## Test the chart

```bash
charts/legio/test.sh
```

It runs `helm lint --strict`, then `helm template` with the default values, with
[`ci/custom-values.yaml`](ci/custom-values.yaml) (all the optional branches) and with other
combinations, and checks the rendered manifests, the notes and the refused values. It contacts no
Kubernetes cluster.

## Limits

- **Maps in memory by default**: only the maps of `persistence.maps` survive when all
  the pods stop at the same time; the others are lost.
- The HTTP preStop hook waits for SAFE for at most `preStopTimeoutSeconds` (30 s by default, from 1 to 300, strictly less than `terminationGracePeriodSeconds`). Kubernetes then continues the shutdown even after a failure. The readiness probe keeps refusing an incomplete or degraded report. Keep more pods than backup copies. The name of the pod serves as a stable identity.
