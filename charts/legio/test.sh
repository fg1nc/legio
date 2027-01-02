#!/usr/bin/env bash
# Checks the chart without any Kubernetes cluster: helm lint, then helm template with the
# default values and with ci/custom-values.yaml, and asserts on the rendered manifests.
# Never talks to a kube context. Usage: charts/legio/test.sh
set -euo pipefail
cd "$(dirname "$0")"

failures=0
pass() { printf '  ok    %s\n' "$1"; }
fail() { printf '  FAIL  %s\n' "$1"; failures=$((failures + 1)); }

# expect <description> <rendered> <fixed string, possibly multi-line, that must appear>
expect() {
  if [[ $2 == *"$3"* ]]; then pass "$1"; else fail "$1 (missing: $3)"; fi
}
# expect_not <description> <rendered> <fixed string that must not appear>
expect_not() {
  if [[ $2 == *"$3"* ]]; then fail "$1 (found: $3)"; else pass "$1"; fi
}
# expect_error <description> <message part> <helm template arguments...>
expect_error() {
  local description=$1 message=$2 out
  shift 2
  if out=$(helm template t . "$@" 2>&1); then
    fail "$description (rendered without error)"
  elif [[ $out == *"$message"* ]]; then
    pass "$description"
  else
    fail "$description (unexpected error: $out)"
  fi
}
# kinds <rendered>: the resource kinds, one per line, sorted
kinds() { grep -E '^kind: ' <<<"$1" | sort | tr '\n' ' '; }

echo "helm lint"
helm lint --strict . >/dev/null && pass "default values" || fail "default values"
helm lint --strict . -f ci/custom-values.yaml >/dev/null && pass "ci/custom-values.yaml" || fail "ci/custom-values.yaml"

echo "default values"
out=$(helm template t . --namespace data)
expect "resource kinds" "$(kinds "$out")" "kind: PodDisruptionBudget kind: Secret kind: Service kind: Service kind: StatefulSet "
expect "JMX off by default" "$out" 'name: LEGIO_JMX
              value: "false"'
expect "JMX opt-in" "$(helm template t . --set legio.jmx=true)" 'name: LEGIO_JMX
              value: "true"'
expect_error "JMX must be a boolean" "jmx" --set legio.jmx=off
expect_not "web console on by default" "$out" "name: LEGIO_UI"
no_ui=$(helm template t . --set legio.ui=false)
expect "web console off" "$no_ui" 'name: LEGIO_UI
              value: "false"'
expect "the HTTP API stays without the web console" "$no_ui" "name: LEGIO_HTTP_PORT"
expect "the probes stay without the web console" "$no_ui" "path: /health/live"
expect_not "a release older than legio.ui keeps its web console" "$(helm template t . --set legio.ui=null)" "name: LEGIO_UI"
expect_error "legio.ui must be a boolean" "ui" --set legio.ui=off
expect "insecure opt-out" "$(helm template t . --set security.insecure=true)" 'name: LEGIO_INSECURE
              value: "true"'
expect_error "insecure must be a boolean" "insecure" --set security.insecure=yes
expect_not "the image chooses the garbage collector" "$out" "name: JDK_JAVA_OPTIONS"
expect "extraOptions replaces the garbage collector" "$(helm template t . --set-string 'jvm.extraOptions=-Xss512k -XX:+UseZGC')" 'name: JDK_JAVA_OPTIONS
              value: ""'
expect_not "an option that only looks like a collector keeps the image's" "$(helm template t . --set-string 'jvm.extraOptions=-XX:+UseGCOverheadLimit')" "name: JDK_JAVA_OPTIONS"
expect "pods start in parallel" "$out" "podManagementPolicy: Parallel"
expect "headless service" "$out" "clusterIP: None"
expect "joining pods see each other" "$out" "publishNotReadyAddresses: true"
expect "statefulset uses the headless service" "$out" "serviceName: t-legio-headless"
expect "seed is the headless service" "$out" 'value: "t-legio-headless.data.svc.cluster.local:5701"'
expect "cluster name is the release" "$out" $'LEGIO_CLUSTER_NAME\n              value: "t"'
expect "multicast off" "$out" $'LEGIO_MULTICAST\n              value: "false"'
expect "public address from the pod IP" "$out" "fieldPath: status.podIP"
expect "console URL from the pod's DNS name" "$out" 'value: "$(LEGIO_POD_NAME).t-legio-headless.data.svc.cluster.local:8080"'
expect "pod name for the console URL" "$out" "fieldPath: metadata.name"
expect "the probes and the Service reach the API without a token" "$out" $'LEGIO_HTTP_BIND_ADDRESS\n              value: "0.0.0.0"'
expect "service names allowed as Host" "$out" $'LEGIO_HTTP_ALLOWED_HOSTS\n              value: "t-legio,t-legio.data,t-legio.data.svc,t-legio.data.svc.cluster.local"'
expect "extra allowed host" "$(helm template t . --namespace data --set 'legio.httpAllowedHosts={legio.example.com}')" \
  't-legio.data.svc.cluster.local,legio.example.com"'
expect_error "allowed hosts must be names" "httpAllowedHosts" --set 'legio.httpAllowedHosts={}' --set-json 'legio.httpAllowedHosts=[""]'
expect "port of the probes" "$out" $'LEGIO_HTTP_PROBE_PORT\n              value: "8081"'
expect "container port of the probes" "$out" $'- name: probes\n              containerPort: 8081'
expect "startup probe" "$out" $'startupProbe:\n            httpGet:\n              path: /health/live\n              port: probes\n'
expect "liveness probe" "$out" $'livenessProbe:\n            httpGet:\n              path: /health/live\n              port: probes\n'
expect "readiness probe" "$out" $'readinessProbe:\n            httpGet:\n              path: /health/safe/1\n              port: probes\n'
expect "wait before SIGTERM" "$out" $'preStop:\n              httpGet:\n                path: /health/safe/30\n                port: probes\n'
expect_not "no Service publishes the probes" "$(helm template t . -s templates/service.yaml -s templates/service-headless.yaml)" "probes"
for none in 0 null; do
  out=$(helm template t . --set legio.probePort=$none)
  expect "probePort=$none: probes on the API" "$out" $'path: /health/live\n              port: http\n'
  expect_not "probePort=$none: no other port" "$out" "name: probes"
  expect_not "probePort=$none: no variable" "$out" "LEGIO_HTTP_PROBE_PORT"
done
expect_error "probes on the HTTP port" "legio.probePort must differ" --set legio.probePort=8080
expect_error "probes on the cluster port" "legio.probePort must differ" --set legio.probePort=5701
out=$(helm template t . --namespace data)
expect "stable pod identity" "$out" 'value: "$(LEGIO_POD_NAME)"'
expect "custom safety wait" "$(helm template t . --set preStopTimeoutSeconds=7)" "path: /health/safe/7"
expect_error "reserve time for SIGTERM" "preStopTimeoutSeconds" --set preStopTimeoutSeconds=60
expect "grace period for the hand-off" "$out" "terminationGracePeriodSeconds: 60"
expect "pdb" "$out" "maxUnavailable: 1"
expect "soft anti-affinity" "$out" "preferredDuringSchedulingIgnoredDuringExecution"
expect_not "no hard anti-affinity" "$out" "requiredDuringSchedulingIgnoredDuringExecution"
expect "non-root" "$out" "runAsNonRoot: true"
expect "read-only root fs" "$out" "readOnlyRootFilesystem: true"
expect "writable /tmp" "$out" "mountPath: /tmp"
expect "no service account token" "$out" "automountServiceAccountToken: false"
version=$(sed -n 's/^version=//p' ../../gradle.properties)
# Between releases Gradle moves on to the next snapshot. The chart keeps the published tag.
app_version=$(sed -En 's/^appVersion: *"?([^" ]+)"? *$/\1/p' Chart.yaml)
[[ -n "$app_version" && -n "$version" ]] || fail "missing chart or server version"
expect "image defaults to appVersion" "$out" "image: legio-server:$app_version"$'\n'
if [[ "$version" != *-SNAPSHOT && "$app_version" != "$version" ]]; then
  fail "appVersion $app_version does not match server release $version"
fi
expect "short JVM DNS cache" "$out" 'value: "-Dsun.net.inetaddr.ttl=5 -Dsun.net.inetaddr.negative.ttl=5"'
expect_not "no topology spread" "$out" "topologySpreadConstraints"
expect "host from the node name" "$out" $'LEGIO_HOST\n              valueFrom:\n                fieldRef:\n                  fieldPath: spec.nodeName'
expect "zone from the pod label" "$out" $'LEGIO_ZONE\n              valueFrom:\n                fieldRef:\n                  fieldPath: metadata.labels[\'topology.kubernetes.io/zone\']'
expect_not "no readiness gates" "$out" "readinessGates"
expect_not "blocks in memory by default" "$out" "LEGIO_FILES_"
expect_not "no claim by default" "$out" "volumeClaimTemplates"
expect_not "no persistent map by default" "$out" "LEGIO_PERSISTENT_MAPS"

echo "ci/custom-values.yaml"
out=$(helm template t . --namespace data -f ci/custom-values.yaml)
expect "fullnameOverride" "$out" "name: grid-headless"
expect "network policy" "$out" "kind: NetworkPolicy"
expect "cluster port from the release's pods" "$out" $'    - ports:\n        - port: cluster\n          protocol: TCP\n      from:\n        - podSelector:\n            matchLabels:\n              app.kubernetes.io/name: legio\n              app.kubernetes.io/instance: t\n        - namespaceSelector:\n            matchLabels:\n              team: billing'
expect "http port from the listed peers" "$out" $'        - port: http\n          protocol: TCP\n      from:\n        - podSelector:\n            matchLabels:\n              role: client'
expect "replicas" "$out" "replicas: 5"
expect "image" "$out" "image: registry.example.com/legio-server:1.2.3"
expect "cluster name" "$out" 'value: "prod"'
expect "seed with custom port and domain" "$out" 'value: "grid-headless.data.svc.k8s.example:6701"'
expect "backup count" "$out" $'LEGIO_BACKUP_COUNT\n              value: "2"'
expect "partition count" "$out" $'LEGIO_PARTITION_COUNT\n              value: "1021"'
expect "http port" "$out" "containerPort: 9080"
expect "console URL override" "$out" 'value: "https://legio.example.com/$(LEGIO_POD_NAME)/"'
expect "extra JVM options" "$out" 'value: "-Dsun.net.inetaddr.ttl=2 -Dsun.net.inetaddr.negative.ttl=2 -Xss512k"'
expect "extra env" "$out" "name: LEGIO_EXTRA"
expect "load balancer" "$out" "type: LoadBalancer"
expect "service annotation" "$out" "example.com/lb: internal"
expect "grace period" "$out" "terminationGracePeriodSeconds: 300"
expect "readiness gate" "$out" "conditionType: legio.io/partitions-safe"
expect "hard anti-affinity" "$out" "requiredDuringSchedulingIgnoredDuringExecution"
expect "anti-affinity topology key" "$out" "topologyKey: topology.kubernetes.io/zone"
expect "topology spread gets the pod selector" "$out" $'        - labelSelector:\n            matchLabels:\n              app.kubernetes.io/instance: t\n              app.kubernetes.io/name: legio'
expect "node selector" "$out" "pool: memory"
expect "toleration" "$out" "value: legio"
expect "priority class" "$out" "priorityClassName: high"
expect "pod label" "$out" "team: data"
expect "service account" "$out" "serviceAccountName: legio"
expect "pull secret" "$out" "- name: registry"
expect "blocks on disk" "$out" $'LEGIO_FILES_STORE\n              value: "disk"'
expect "blocks directory" "$out" $'LEGIO_FILES_DIR\n              value: "/data/legio-blocks"'
expect "blocks limit" "$out" $'LEGIO_FILES_MAX_BYTES\n              value: "90g"'
expect "blocks volume mounted" "$out" $'- name: blocks\n              mountPath: /data/legio-blocks'
expect "claim per pod" "$out" $'volumeClaimTemplates:\n    - metadata:\n        name: blocks'
expect "claim size" "$out" "storage: 100Gi"
expect "claim storage class" "$out" 'storageClassName: "ssd"'
expect "claim access mode" "$out" "- ReadWriteOncePod"
expect "claim annotation" "$out" 'example.com/backup: "false"'
expect "persistent maps" "$out" $'LEGIO_PERSISTENT_MAPS\n              value: "orders,session-*"'
expect "maps on their own mount" "$out" $'LEGIO_PERSISTENCE_DIR\n              value: "/data/legio-maps/maps"'
expect "maps claim beside the blocks claim" "$out" $'        name: maps'
expect "maps claim size" "$out" "storage: 20Gi"

echo "other combinations"
out=$(helm template t . --set podDisruptionBudget.enabled=false --set podAntiAffinity=none)
expect_not "pdb disabled" "$out" "kind: PodDisruptionBudget"
expect_not "anti-affinity none" "$out" "affinity:"
out=$(helm template t . --set-json 'affinity={"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"pool","operator":"In","values":["a"]}]}]}}}')
expect "affinity object replaces the preset" "$out" "nodeAffinity:"
expect_not "preset dropped" "$out" "podAntiAffinity:"
out=$(helm template legio . )
expect "release named like the chart" "$out" "name: legio-headless"

out=$(helm template t . --set topology.zone=eu-west-1a)
expect "fixed zone" "$out" $'LEGIO_ZONE\n              value: "eu-west-1a"'
expect_not "fixed zone: no label" "$out" "topology.kubernetes.io/zone']"
out=$(helm template t . --set topology.zoneLabel=false)
expect "no zone label: host still declared" "$out" "fieldPath: spec.nodeName"
expect_not "no zone label: no zone" "$out" "LEGIO_ZONE"
out=$(helm template t . --set topology.enabled=false)
expect_not "topology off" "$out" "LEGIO_HOST"
expect_not "topology off: no zone" "$out" "LEGIO_ZONE"
out=$(helm template t .)
expect_not "no off-heap map by default" "$out" "LEGIO_OFFHEAP_"
out=$(helm template t . --set 'offHeap.maps={sessions,cache-*}' --set offHeap.maxBytes=3g)
expect "off-heap maps" "$out" $'LEGIO_OFFHEAP_MAPS\n              value: "sessions,cache-*"'
expect "off-heap limit" "$out" $'LEGIO_OFFHEAP_MAX_BYTES\n              value: "3g"'
out=$(helm template t . --set files.store=disk)
expect "disk: default directory" "$out" $'LEGIO_FILES_DIR\n              value: "/var/lib/legio/blocks"'
expect "disk: default size" "$out" "storage: 10Gi"
expect_not "disk: default storage class" "$out" "storageClassName"
expect_not "disk: no limit by default" "$out" "LEGIO_FILES_MAX_BYTES"
out=$(helm template t . --set files.maxBytes=2g)
expect "memory: limit only" "$out" $'LEGIO_FILES_MAX_BYTES\n              value: "2g"'
expect_not "memory: no store variable" "$out" "LEGIO_FILES_STORE"
expect_not "copies: all the possible ones by default" "$out" "LEGIO_FILES_MIN_COPIES"
out=$(helm template t . --set-string files.minCopies=2)
expect "minimum copies" "$out" $'LEGIO_FILES_MIN_COPIES\n              value: "2"'
expect_not "memory: no claim" "$out" "volumeClaimTemplates"
out=$(helm template t . --set 'persistence.maps={orders,cart*}')
expect "persistent maps" "$out" $'LEGIO_PERSISTENT_MAPS\n              value: "orders,cart*"'
expect "journals on the claim" "$out" $'LEGIO_PERSISTENCE_DIR\n              value: "/var/lib/legio/persistent/maps"'
expect "sync every interval by default" "$out" $'LEGIO_PERSISTENCE_SYNC\n              value: "interval"'
expect "recovery timeout in milliseconds" "$out" $'LEGIO_PERSISTENCE_RECOVERY_TIMEOUT_MS\n              value: "300000"'
expect "backups on the claim" "$out" $'LEGIO_BACKUP_DIR\n              value: "/var/lib/legio/persistent/backups"'
expect "maps volume mounted" "$out" $'- name: maps\n              mountPath: /var/lib/legio/persistent'
expect "maps claim per pod" "$out" $'volumeClaimTemplates:\n    - metadata:\n        name: maps'
expect "maps claim size" "$out" "storage: 10Gi"
expect_not "persistent maps alone: no blocks claim" "$out" "name: blocks"
out=$(helm template t . --set 'persistence.maps={orders}' --set files.store=disk --set persistence.size=5Gi \
  --set persistence.storageClassName=nvme --set persistence.sync=always --set persistence.recoveryTimeoutSeconds=60)
expect "both claims" "$out" $'            storage: 10Gi\n    - metadata:\n        name: maps'
expect "maps claim custom size" "$out" "storage: 5Gi"
expect "maps claim storage class" "$out" 'storageClassName: "nvme"'
expect "sync always" "$out" $'LEGIO_PERSISTENCE_SYNC\n              value: "always"'
expect "custom recovery timeout" "$out" $'LEGIO_PERSISTENCE_RECOVERY_TIMEOUT_MS\n              value: "60000"'

echo "NOTES.txt"
# helm template skips NOTES.txt: render it from a copy of the chart, wrapped in a ConfigMap.
copy=$(mktemp -d)
trap 'rm -rf "$copy"' EXIT
cp -R . "$copy/legio"
{ echo '{{- define "legio.notesCheck" }}'; cat templates/NOTES.txt; echo '{{- end }}'; } >"$copy/legio/templates/_notes_check.tpl"
rm "$copy/legio/templates/NOTES.txt"
printf '%s\n' 'apiVersion: v1' 'kind: ConfigMap' 'metadata: {name: notes}' \
  'data: {notes: {{ include "legio.notesCheck" . | quote }}}' >"$copy/legio/templates/notes-check.yaml"
notes() { helm template t "$copy/legio" --namespace data --show-only templates/notes-check.yaml "$@"; }
out=$(notes)
expect "port-forward to the client service" "$out" "port-forward service/t-legio 8080:8080"
expect "seed for embedded members" "$out" "LEGIO_SEEDS=t-legio-headless.data.svc.cluster.local:5701"
expect_not "no warning by default" "$out" "ATTENTION"
out=$(notes --set replicaCount=1)
expect "warns when replicas <= backups" "$out" "replicaCount (1) <= legio.backupCount (1)"
out=$(notes --set legio.backupCount=0 --set podDisruptionBudget.enabled=false)
expect "warns without backups" "$out" "legio.backupCount=0"
out=$(notes --set service.type=LoadBalancer --set service.allowUnauthenticated=true)
expect "load balancer hint" "$out" "adresse du LoadBalancer"

echo "security"
expect_not "no client policy by default" "$(helm template t .)" "LEGIO_HTTP_CLIENTS"
out=$(helm template t . --set security.httpClients.secretName=clients --set security.httpClients.key=policy \
  --set security.allowTokensOverPlainHttp=true)
expect "client policy from a file" "$out" $'LEGIO_HTTP_CLIENTS_FILE\n              value: /etc/legio/secrets/http-clients'
expect "client policy file from its secret" "$out" $'- secret:\n                  name: "clients"\n                  items:\n                    - key: "policy"\n                      path: http-clients'
expect_not "no secret in the environment" "$out" "secretKeyRef"
expect_not "no implicit operator" "$out" "LEGIO_HTTP_TOKEN"
expect_error "empty policy key" "/security/httpClients/key" --set security.httpClients.key=
out=$(notes --set security.httpClients.secretName=clients --set security.tls.enabled=true --set security.tls.secretName=tls)
expect "notes use HTTPS" "$out" "https://t-legio.data.svc.cluster.local"
expect "notes require bearer" "$out" "Authorization: Bearer"
expect_not "no anonymous write hint" "$out" "curl -X PUT"
expect_not "no TLS by default" "$(helm template t .)" "LEGIO_TLS_KEYSTORE"
out=$(helm template t . --namespace data)
expect "cluster secret drawn by default" "$out" $'kind: Secret\nmetadata:\n  name: t-legio-cluster-secret'
expect "drawn secret kept on uninstall" "$out" "helm.sh/resource-policy: keep"
expect "drawn secret read from a file" "$out" $'LEGIO_CLUSTER_SECRET_FILE\n              value: /etc/legio/secrets/cluster-secret'
expect "drawn secret mounted" "$out" $'- secret:\n                  name: t-legio-cluster-secret\n                  items:\n                    - key: secret\n                      path: cluster-secret'
expect "secrets mounted read-only" "$out" $'mountPath: /etc/legio/secrets\n              readOnly: true'
expect "secret files for the group only" "$out" $'projected:\n            defaultMode: 0440'
expect_not "no secret in the environment by default" "$out" "secretKeyRef"
expect_not "nothing drawn when given" "$(helm template t . --set security.clusterSecret.secretName=mine)" "kind: Secret"
out=$(helm template t . --set security.clusterSecret.generate=false --set security.insecure=true)
expect_not "no drawn secret when turned off" "$out" "kind: Secret"
expect_not "no secret file when turned off" "$out" "LEGIO_CLUSTER_SECRET"
expect_not "no headless HTTP port" "$(helm template t . -s templates/service-headless.yaml)" "name: http"
expect_not "no network policy by default" "$(helm template t .)" "kind: NetworkPolicy"
out=$(helm template t . --set-json 'networkPolicy.httpFrom=[{"podSelector":{"matchLabels":{"role":"client"}}}]')
expect "httpFrom alone creates the policy" "$out" "kind: NetworkPolicy"
expect "httpFrom alone: cluster port for the release's pods" "$out" $'        - port: cluster\n          protocol: TCP\n      from:\n        - podSelector:\n            matchLabels:\n              app.kubernetes.io/name: legio'
expect "httpFrom alone: http port for the listed peers" "$out" $'        - port: http\n          protocol: TCP\n      from:\n        - podSelector:\n            matchLabels:\n              role: client'
out=$(helm template t . -s templates/networkpolicy.yaml --set networkPolicy.enabled=true)
expect_not "the policy opens the port of the probes to nobody" "$out" "port: probes"
out=$(helm template t . --namespace data --set security.tls.enabled=true --set security.tls.secretName=legio-tls \
  --set security.clusterSecret.secretName=legio-cluster --set security.httpToken.secretName=legio-api)
expect "key store path" "$out" $'LEGIO_TLS_KEYSTORE\n              value: "/etc/legio/tls/keystore.p12"'
expect "trust store path" "$out" $'LEGIO_TLS_TRUSTSTORE\n              value: "/etc/legio/tls/truststore.p12"'
expect "store password from a file" "$out" $'LEGIO_TLS_KEYSTORE_PASSWORD_FILE\n              value: /etc/legio/secrets/tls-password'
expect "store password file from the TLS secret" "$out" $'- secret:\n                  name: legio-tls\n                  items:\n                    - key: password\n                      path: tls-password'
expect "stores mounted read-only" "$out" $'mountPath: /etc/legio/tls\n              readOnly: true'
expect "stores volume" "$out" "secretName: legio-tls"
expect "ca verification" "$out" $'LEGIO_TLS_PEER_VERIFICATION\n              value: "ca"'
expect_not "probes in plain HTTP on their port" "$out" "scheme: HTTPS"
expect "pod IP still announced" "$out" "fieldPath: status.podIP"
expect "cluster secret from its secret" "$out" $'- secret:\n                  name: legio-cluster\n                  items:\n                    - key: secret\n                      path: cluster-secret'
expect "http token from its secret" "$out" $'- secret:\n                  name: legio-api\n                  items:\n                    - key: token\n                      path: http-token'
expect "http token from a file" "$out" $'LEGIO_HTTP_TOKEN_FILE\n              value: /etc/legio/secrets/http-token'
expect_not "given secrets never in the environment" "$out" "secretKeyRef"
out=$(helm template t . --namespace data --set security.tls.enabled=true --set security.tls.secretName=legio-tls \
  --set security.tls.peerVerification=hostname --set security.tls.http=false)
expect "hostname: pod announced by DNS name" "$out" 'value: "$(LEGIO_POD_NAME).t-legio-headless.data.svc.cluster.local"'
expect_not "hostname: no pod IP" "$out" "fieldPath: status.podIP"
expect_not "plain HTTP probes when http=false" "$(helm template t . --set security.tls.enabled=true --set security.tls.secretName=legio-tls \
  --set security.tls.http=false --set legio.probePort=0)" "scheme: HTTPS"
out=$(helm template t . --set security.tls.enabled=true --set security.tls.secretName=legio-tls --set security.tls.format=pem)
expect "pem: certificate" "$out" $'LEGIO_TLS_CERTIFICATE\n              value: "/etc/legio/tls/tls.crt"'
expect "pem: private key" "$out" $'LEGIO_TLS_PRIVATE_KEY\n              value: "/etc/legio/tls/tls.key"'
expect "pem: authorities" "$out" $'LEGIO_TLS_CA\n              value: "/etc/legio/tls/ca.crt"'
expect "pem: verification" "$out" $'LEGIO_TLS_PEER_VERIFICATION\n              value: "ca"'
expect "pem: files mounted" "$out" "secretName: legio-tls"
expect "https probes on the API" "$(helm template t . --set security.tls.enabled=true --set security.tls.secretName=legio-tls \
  --set legio.probePort=0)" $'port: http\n              scheme: HTTPS'
expect_not "pem: no store" "$out" "STORE"
expect_not "pem: no password file" "$out" "tls-password"
out=$(helm template t . --set security.clusterSecret.secretName=legio-cluster)
expect "secret without TLS" "$out" "LEGIO_CLUSTER_SECRET"
expect_not "secret without TLS mounts nothing" "$out" "/etc/legio/tls"

echo "rejected values"
expect_error "tokens over plain HTTP" "would travel in clear" --set security.httpToken.secretName=api
expect_error "tokens with TLS between nodes only" "would travel in clear" --set security.httpToken.secretName=api \
  --set security.tls.enabled=true --set security.tls.secretName=tls --set security.tls.http=false
expect_error "load balancer without token" "without a token" --set service.type=LoadBalancer
expect_error "node port without token" "without a token" --set service.type=NodePort
expect_error "neither cluster secret nor TLS" "would refuse to start" --set security.clusterSecret.generate=false
expect_error "tls without its secret" "security.tls.secretName" --set security.tls.enabled=true
expect_error "unknown tls format" "/security/tls/format" --set security.tls.format=jks
expect_error "unknown peer verification" "/security/tls/peerVerification" --set security.tls.peerVerification=none
expect_error "zero replicas" "/replicaCount" --set replicaCount=0
expect_error "unknown anti-affinity mode" "/podAntiAffinity" --set podAntiAffinity=maybe
expect_error "negative backup count" "/legio/backupCount" --set legio.backupCount=-1
expect_error "unknown legio key" "additional properties" --set legio.backups=2
expect_error "pdb above backup count" "is above legio.backupCount" --set legio.backupCount=0
expect_error "unknown block store" "/files/store" --set files.store=tape
expect_error "relative block directory" "/files/dir" --set files.dir=blocks
expect_error "block directory on the root" "/files/dir" --set files.dir=/
expect_error "block directory in /tmp" "/files/dir" --set files.dir=/tmp/blocks
expect_error "bad block limit" "/files/maxBytes" --set files.maxBytes=lots
expect_error "bad volume size" "/files/persistence/size" --set files.persistence.size=big
expect_error "unknown sync mode" "/persistence/sync" --set 'persistence.maps={orders}' --set persistence.sync=sometimes
expect_error "map list with a comma" "/persistence/maps" --set-json 'persistence.maps=["a,b"]'
expect_error "relative persistence mount" "/persistence/mountPath" --set persistence.mountPath=maps
expect_error "persistence mount in /tmp" "/persistence/mountPath" --set persistence.mountPath=/tmp/maps
expect_error "negative recovery timeout" "/persistence/recoveryTimeoutSeconds" --set persistence.recoveryTimeoutSeconds=-1
expect_error "zone with spaces around" "/topology/zone" --set-string 'topology.zone= eu'
expect_error "unknown topology key" "additional properties" --set topology.rack=r1
expect_error "short grace period" "/terminationGracePeriodSeconds" --set terminationGracePeriodSeconds=1

echo
if ((failures)); then echo "$failures check(s) failed"; exit 1; fi
echo "all checks passed"
