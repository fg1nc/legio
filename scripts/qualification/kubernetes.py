#!/usr/bin/env python3
"""Exercise the local server image and Helm chart in a fresh, disposable kind cluster."""

import argparse
import contextlib
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import selectors
import subprocess
import tempfile
import time

CHART = Path(__file__).resolve().parents[2] / "charts" / "legio"
NAMESPACE = "qualification"
BACKUP = "/var/lib/legio/persistent/backups/sample"
TAG = re.search(r'^appVersion: "?([^"\s]+)', (CHART / "Chart.yaml").read_text(), re.M)[1]
IMAGE = "legio-server:" + TAG
NAME = "legio-" + secrets.token_hex(5)


def run(*args, data=None, timeout=180):
    return subprocess.run(args, input=data, stdout=subprocess.PIPE, check=True, timeout=timeout).stdout


def kubectl(*args, **kwargs):
    return run("kubectl", "--context", "kind-" + NAME, "-n", NAMESPACE, *args, **kwargs)


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def wait_for(check, description, timeout=150):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if check():
            return
        time.sleep(1)
    raise RuntimeError("Timed out waiting for " + description)


@contextlib.contextmanager
def forward(pod):
    cmd = ["kubectl", "--context", "kind-" + NAME, "-n", NAMESPACE, "port-forward",
           "--address", "127.0.0.1", "pod/" + pod, ":8080"]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE) as proc:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(proc.stdout, selectors.EVENT_READ)
                require(selector.select(timeout=20), "Port-forward timed out")
                line = proc.stdout.readline()
            match = re.search(rb"127\.0\.0\.1:(\d+)", line)
            require(match, f"No loopback port for {pod}: {line}")
            port = int(match[1])

            def request(path, method="GET", body=None, statuses=(200,)):
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=40)
                try:
                    conn.request(method, "/" + path, body)
                    answer = conn.getresponse()
                    result = answer.read()
                    require(answer.status in statuses, f"{pod} {method} {path}: HTTP {answer.status} {result[:160]!r}")
                    if answer.status >= 400:
                        print(f"{pod}: expected HTTP {answer.status} on {method} {path}", flush=True)
                    return result
                finally:
                    conn.close()

            yield request
        finally:
            proc.terminate()


def install(release):
    run("helm", "install", release, str(CHART), "--kube-context", "kind-" + NAME,
        "-n", NAMESPACE, "--create-namespace", "--set", "image.pullPolicy=Never",
        "--set", "image.tag=" + TAG,
        "--set", "legio.partitionCount=17,persistence.maps={orders},persistence.sync=always",
        "--set", "persistence.size=128Mi,persistence.recoveryTimeoutSeconds=30",
        "--set", "files.store=disk,files.persistence.size=64Mi,files.maxBytes=1m",
        "--set", "minReadySeconds=1,preStopTimeoutSeconds=3,terminationGracePeriodSeconds=30",
        "--set", "resources.requests.cpu=100m,resources.requests.memory=512Mi,resources.limits.memory=512Mi")
    return release + "-legio"


def ready(name, count=3):
    kubectl("rollout", "status", "statefulset/" + name, "--timeout=150s")
    with forward(name + "-0") as api:
        def converged():
            info = json.loads(api("info"))
            live = [m for m in info["members"] if m["state"] == "ALIVE"]
            return info["complete"] and info["redundancy"] == "SAFE" and len(live) == count

        wait_for(converged, f"{count} live, SAFE members")
        require(api("health/live").strip() == b"UP", "Liveness")
        require(api("health/safe/1").strip() == b"SAFE", "Readiness")
        state = json.loads(api("cluster/persistence"))
        require(state["phase"] == "SERVING" and not state["lostPartitions"], "Lost partitions")
    print(f"{name}: {count} members SAFE, persistent maps SERVING", flush=True)


def claims(name):
    items = json.loads(kubectl("get", "pvc", "-o", "json"))["items"]
    volumes = {v["metadata"]["name"]: v["spec"]["volumeName"] for v in items
               if "-" + name + "-" in v["metadata"]["name"] and v["status"]["phase"] == "Bound"}
    require(len(volumes) == 6, f"Expected six bound claims: {volumes}")
    return volumes


def verify(pod, expected, with_file=False):
    with forward(pod) as api:
        require(int(api("map-ops/orders/size")) == len(expected), "Wrong map size")
        for key, value in expected.items():
            require(api("maps/orders/" + key) == value + b"\n", f"Incorrect value for {key} on {pod}")
        if with_file:
            require(api("api/files/docs/download?path=first") == b"original", "Changed file")
    print(f"{pod}: {len(expected)} values verified", flush=True)


def restart(name, volumes):
    sts = "statefulset/" + name
    kubectl("scale", sts, "--replicas=0")
    kubectl("wait", "--for=delete", *["pod/" + name + "-" + str(i) for i in range(3)], "--timeout=90s")
    kubectl("scale", sts, "--replicas=3")
    ready(name)
    require(claims(name) == volumes, "Full restart changed the claims")


def jvm_options(pod):
    return kubectl("exec", pod, "--", "printenv", "JAVA_TOOL_OPTIONS").strip()


def exercise():
    name = install("source")
    ready(name)
    old = claims(name)
    pod = name + "-0"
    victim = name + "-2"
    expected = {str(i): f"v{i}".encode() for i in range(40)}
    with forward(pod) as api:
        for key, value in expected.items():
            api("maps/orders/" + key, "PUT", value, (201,))
        upload = "file-ops/upload?tree=docs&path=first"
        api(upload, "PUT", b"original")
        api(upload, "PUT", os.urandom(2 << 20), (507,))
        require(api("api/files/docs/download?path=first") == b"original", "Failed overwrite published")
        backup = json.loads(api("cluster/persistence/backup?name=sample", "POST"))
        require(backup["entries"] == len(expected), "Wrong backup count")

    archive = kubectl("exec", pod, "--", "sh", "-ec", f"cd {BACKUP} && tar cf - .")
    sums = kubectl("exec", pod, "--", "sh", "-ec", f"cd {BACKUP} && sha256sum *")
    require(len(sums.splitlines()) == 18, "Expected 17 partitions and a manifest")
    print("HTTP 507 kept the old file; exported backup SHA-256", hashlib.sha256(archive).hexdigest(), flush=True)

    # Delete one pod while reading through a surviving member.
    uid = kubectl("get", "pod", victim, "-o", "jsonpath={.metadata.uid}")
    kubectl("delete", "pod", victim, "--wait=false")
    verify(name + "-1", expected, with_file=True)
    wait_for(lambda: kubectl("get", "pod", victim, "--ignore-not-found", "-o", "jsonpath={.metadata.uid}")
             not in (b"", uid), "replacement pod")
    ready(name)
    require(claims(name) == old, "Pod replacement changed a volume")
    verify(victim, expected, with_file=True)

    # Remove only the two disposable claims of an ordinal that no longer runs.
    sts = "statefulset/" + name
    kubectl("scale", sts, "--replicas=2")
    kubectl("wait", "--for=delete", "pod/" + victim, "--timeout=90s")
    ready(name, 2)
    removed = {"maps-" + victim, "blocks-" + victim}
    kubectl("delete", "pvc", *sorted(removed), "--timeout=60s")
    kubectl("scale", sts, "--replicas=3")
    ready(name)
    after = claims(name)
    require({k for k in old if old[k] != after[k]} == removed, "Unexpected volume replacement")
    verify(victim, expected, with_file=True)

    restart(name, after)
    verify(pod, expected)

    # Change a JVM setting without changing the server version or the volume format.
    options = ["--kube-context", "kind-" + NAME, "-n", NAMESPACE]
    initial = jvm_options(pod)
    run("helm", "upgrade", "source", str(CHART), *options, "--reuse-values",
        "--set-string", "jvm.extraOptions=-Dlegio.testRevision=2")
    ready(name)
    require(b"-Dlegio.testRevision=2" in jvm_options(pod), "New JVM option missing")
    verify(pod, expected)
    run("helm", "rollback", "source", "1", *options)
    ready(name)
    require(jvm_options(pod) == initial, "Rollback did not restore JVM options")
    require(claims(name) == after, "Rollback changed the claims")
    verify(pod, expected)
    print("Same-image upgrade and rollback verified", flush=True)

    # Restore to fresh volumes, not on top of existing values.
    target = install("target")
    ready(target)
    dest = target + "-0"
    verify(dest, {})
    kubectl("exec", "-i", dest, "--", "sh", "-ec",
            f"umask 077; mkdir -p {BACKUP}; cd {BACKUP}; tar xf -", data=archive)
    copied = kubectl("exec", dest, "--", "sh", "-ec", f"cd {BACKUP} && sha256sum *")
    require(copied == sums, "Backup contents changed in transit")
    with forward(dest) as api:
        api("cluster/persistence/restore?name=sample", "POST")
    verify(target + "-1", expected)
    restart(target, claims(target))
    verify(target + "-2", expected)


def pressure():
    # The default local-path StorageClass does not enforce PVC size. Exercise ENOSPC
    # only on a separate, bounded RAM filesystem, never by filling the Docker host.
    env = {"LEGIO_CLUSTER_NAME": "bounded", "LEGIO_MULTICAST": "false",
           "LEGIO_BIND_ADDRESS": "127.0.0.1", "LEGIO_FILES_STORE": "disk",
           "LEGIO_DATA_DIR": "/tmp/state", "LEGIO_FILES_DIR": "/blocks",
           "LEGIO_PARTITION_COUNT": "17", "LEGIO_BACKUP_COUNT": "0"}
    container = {
        "name": "node", "image": IMAGE, "imagePullPolicy": "Never",
        "env": [{"name": k, "value": v} for k, v in env.items()],
        "volumeMounts": [{"name": "disk", "mountPath": "/blocks"}],
        "resources": {"limits": {"memory": "512Mi"}},
        "readinessProbe": {"httpGet": {"path": "/health/live", "port": 8080}, "periodSeconds": 1},
    }
    spec = {"restartPolicy": "Never", "automountServiceAccountToken": False,
            "securityContext": {"fsGroup": 1000}, "containers": [container],
            "volumes": [{"name": "disk", "emptyDir": {"medium": "Memory", "sizeLimit": "2Mi"}}]}
    pod = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "bounded"}, "spec": spec}
    kubectl("create", "-f", "-", data=json.dumps(pod).encode())
    kubectl("wait", "--for=condition=Ready", "pod/bounded", "--timeout=90s")
    fs = kubectl("exec", "bounded", "--", "df", "-kP", "/blocks").splitlines()[-1].split()
    require(fs[0] == b"tmpfs" and int(fs[1]) == 2048, f"Expected a 2 MiB tmpfs: {fs}")
    with forward("bounded") as api:
        upload = "file-ops/upload?tree=docs&path=small"
        download = "api/files/docs/download?path=small"
        api(upload, "PUT", b"before")
        api(upload, "PUT", os.urandom(3 << 20), (500, 507))
        require(api(download) == b"before", "Full filesystem damaged the previous version")
        api(upload, "PUT", b"after")
        require(api(download) == b"after", "Small write after ENOSPC failed")
    print("2 MiB tmpfs: overwrite refused, previous version intact, subsequent write accepted", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node-image", default="kindest/node:v1.34.0")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as work:
        # Helm can override the selected API server independently of KUBECONFIG.
        for key in list(os.environ):
            if key.startswith("HELM_KUBE") or key == "KUBERNETES_MASTER":
                del os.environ[key]
        os.environ["KUBECONFIG"] = str(Path(work) / "config")
        os.environ["KIND_EXPERIMENTAL_PROVIDER"] = "docker"
        print("Image", run("docker", "image", "inspect", IMAGE, "--format", "{{.Id}}").decode().strip(), flush=True)
        run("kind", "create", "cluster", "--name", NAME, "--image", args.node_image,
            "--kubeconfig", os.environ["KUBECONFIG"], "--wait", "120s", timeout=420)
        try:
            run("kind", "load", "docker-image", IMAGE, "--name", NAME)
            exercise()
            pressure()
        finally:
            run("kind", "delete", "cluster", "--name", NAME)


if __name__ == "__main__":
    main()
