[Legio guides](../README.md) / Kubernetes · [Français](kubernetes.fr.md)

<!-- Keep in sync with kubernetes.fr.md. -->

# Check recovery on Kubernetes

The [qualification scenario](../../scripts/qualification/kubernetes.py) starts a disposable kind
cluster in Docker. It installs two releases of the [Helm chart](../../charts/legio/README.md)
and compares the values of 40 orders before and after each incident. It reduces the number of
partitions to 17 and configures the persistent map `orders` with one backup copy and
`persistence.sync=always`.

## Run the scenario

You need Docker, a JDK 25, Python 3.10 or later, kind, kubectl and Helm. From the root
of the repository, build the local image of the commit to check before each run.

```bash
git rev-parse HEAD
./gradlew :legio-server:jibDockerBuild
python3 scripts/qualification/kubernetes.py
```

The test prints the digest of the image, creates a cluster with a random name and its own
temporary `KUBECONFIG`, and loads the image directly into the node. The pods use
`imagePullPolicy: Never`. No destination registry is required. HTTP requests
go through a local port assigned by kubectl on `127.0.0.1`.

The chart declares Kubernetes 1.25 or later. The first recovery trial with chart 0.1.3 used
kind 0.30.0 with `kindest/node:v1.34.0`, kubectl 1.34.0 and Helm 4.3.3.
To choose another node image, use `--node-image`. On an ARM machine, check that
Docker can run the amd64 server image. The machine must be able to host seven application pods
of 512 MiB and the control plane. The script deletes its cluster at the end, even when a check
fails. After a forced interruption, check the name printed by kind before you delete
the test cluster that may remain.

## Read the results

| Step | Check |
| --- | --- |
| Installation | Three live members, six bound volumes, probes `UP` and `SAFE`, maps in the `SERVING` phase with no lost partition |
| Application limit | A 2 MiB write beyond `files.maxBytes=1m` returns HTTP 507 and preserves the previous file |
| Departure of a pod | Read on another member during the replacement, then read again from the recreated pod with the same volumes |
| Loss of volumes | Controlled scale-down to two members, deletion of the two PVCs of the removed ordinal in the disposable cluster, return to three with new volumes and a new read of the orders and of the file |
| Full stop | Scale-down to zero, then return to three with the same PVCs. The orders of the persistent map come back |
| Update and rollback | Change of a JVM option, `helm rollback` to revision 1, check of the data and of the volumes with the same image |
| Restore | Export out of the pods, SHA-256 check of the manifest and of the 17 partitions after the copy back, restore on a second, empty installation, then read from another pod and after a full stop of the target |
| File system saturation | An independent pod tries to write 3 MiB into a 2 MiB `tmpfs`. It must refuse the replacement, read the previous version again and accept a small write |

On the local storage of kind, the capacity announced by the PVC does not necessarily bound
the writes. The saturation test therefore uses an in-memory file system and checks its size
before the trial. On the tested candidate, the saturation of the file system returns
HTTP 500. The application limit returns HTTP 507.

The scenario has a single Kubernetes node. It checks the replacement of pods and volumes,
but it covers neither a machine failure, nor the simultaneous loss of all the copies, nor the
characteristics of a production CSI driver. Check separately how the copies are spread
across hosts and zones. A `SAFE` report can also show `placement.degraded=true`.

## Prepare a real operation

- **Before a full stop**, copy the files to keep to external storage.
  Block persistence does not keep the paths of the directory tree. A backup of maps
  does not copy these files.
- **Before a restore**, check the archive and keep the original. The scenario uses
  `kubectl exec` with `tar` run from the backup directory. On the ARM environment
  with the amd64 image, a trial of `kubectl cp` left the destination missing. Always check
  the number of files, the digests, then the business values on an empty target.
- **With the same image**, wait until all the members are ready and `/info` shows the
  expected redundancy. Apply the configuration change, watch `kubectl rollout status`,
  then check the values again. If they differ, suspend the writes and go back to the
  verified Helm revision. A Helm rollback does not put the data back in its earlier state.
- **When the version changes**, keep a single Legio version per cluster. The [formats before the first delivery](../../ARCHITECTURE.md#formats-et-versions)
  do not guarantee the compatibility of the messages or of the data on disk. Prepare an
  isolated installation at the new version, check your export, then the application import on
  new volumes. Stop the writes during the final synchronization. Switch the traffic
  after you have compared the keys and values. Keep the old volumes with their original image.
  To go back, reconcile the more recent writes before you redirect the traffic
  to that installation.

[Persistence and restore](persistence.md) · [Troubleshooting](operations.md)
