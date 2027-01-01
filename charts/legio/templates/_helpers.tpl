{{/* Chart name, truncated to the 63 characters of a DNS label. */}}
{{- define "legio.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Fully qualified app name. Truncated to 52 characters: the StatefulSet adds a
controller-revision-hash label of up to 11 characters to its pods' names.
*/}}
{{- define "legio.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 52 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 52 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 52 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/* Headless Service: stable DNS of the pods and discovery seed. */}}
{{- define "legio.headlessName" -}}
{{- printf "%s-headless" (include "legio.fullname" .) }}
{{- end }}

{{/* Seed given to every node: the headless Service, which resolves to every pod. */}}
{{- define "legio.seed" -}}
{{- printf "%s.%s.svc.%s:%d" (include "legio.headlessName" .) .Release.Namespace .Values.clusterDomain (int .Values.legio.clusterPort) }}
{{- end }}

{{/* LEGIO_HTTP_ADVERTISE: legio.httpAdvertise, else the pod's stable DNS name and the HTTP port. */}}
{{- define "legio.httpAdvertise" -}}
{{- if .Values.legio.httpAdvertise }}
{{- .Values.legio.httpAdvertise }}
{{- else }}
{{- printf "$(LEGIO_POD_NAME).%s.%s.svc.%s:%d" (include "legio.headlessName" .) .Release.Namespace .Values.clusterDomain (int .Values.legio.httpPort) }}
{{- end }}
{{- end }}

{{/* The Secret the chart creates for the cluster secret when none is given. */}}
{{- define "legio.generatedSecretName" -}}
{{- printf "%s-cluster-secret" (include "legio.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Name of the Secret holding the cluster secret, and its key; empty when there is none. */}}
{{- define "legio.clusterSecretName" -}}
{{- if .Values.security.clusterSecret.secretName }}
{{- .Values.security.clusterSecret.secretName }}
{{- else if .Values.security.clusterSecret.generate }}
{{- include "legio.generatedSecretName" . }}
{{- end }}
{{- end }}

{{- define "legio.clusterSecretKey" -}}
{{- if .Values.security.clusterSecret.secretName }}{{ .Values.security.clusterSecret.key }}{{ else }}secret{{ end }}
{{- end }}

{{/* True (non-empty) when the HTTP API asks for a token. */}}
{{- define "legio.httpAuth" -}}
{{- if or .Values.security.httpToken.secretName .Values.security.httpClients.secretName }}true{{ end }}
{{- end }}

{{/* LEGIO_HTTP_ALLOWED_HOSTS: the client Service's names, then legio.httpAllowedHosts. */}}
{{- define "legio.httpAllowedHosts" -}}
{{- $svc := include "legio.fullname" . }}
{{- $ns := .Release.Namespace }}
{{- $names := list $svc (printf "%s.%s" $svc $ns) (printf "%s.%s.svc" $svc $ns) (printf "%s.%s.svc.%s" $svc $ns .Values.clusterDomain) }}
{{- join "," (concat $names .Values.legio.httpAllowedHosts) }}
{{- end }}

{{- define "legio.clusterName" -}}
{{- default .Release.Name .Values.legio.clusterName }}
{{- end }}

{{- define "legio.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "legio.selectorLabels" -}}
app.kubernetes.io/name: {{ include "legio.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "legio.labels" -}}
helm.sh/chart: {{ include "legio.chart" . }}
{{ include "legio.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/component: data-member
app.kubernetes.io/part-of: legio
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "legio.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}

{{/* Affinity: the user's object if set, else the podAntiAffinity preset. */}}
{{- define "legio.affinity" -}}
{{- if .Values.affinity }}
{{- toYaml .Values.affinity }}
{{- else if eq .Values.podAntiAffinity "hard" }}
podAntiAffinity:
  requiredDuringSchedulingIgnoredDuringExecution:
    - topologyKey: {{ .Values.podAntiAffinityTopologyKey }}
      labelSelector:
        matchLabels:
          {{- include "legio.selectorLabels" . | nindent 10 }}
{{- else if eq .Values.podAntiAffinity "soft" }}
podAntiAffinity:
  preferredDuringSchedulingIgnoredDuringExecution:
    - weight: 100
      podAffinityTerm:
        topologyKey: {{ .Values.podAntiAffinityTopologyKey }}
        labelSelector:
          matchLabels:
            {{- include "legio.selectorLabels" . | nindent 12 }}
{{- end }}
{{- end }}

{{/* Settings that cannot work together; schema checks single values. */}}
{{- define "legio.validate" -}}
{{- if ge (int .Values.preStopTimeoutSeconds) (int .Values.terminationGracePeriodSeconds) }}
{{- fail "preStopTimeoutSeconds must leave time for SIGTERM within terminationGracePeriodSeconds" }}
{{- end }}
{{- if has (int .Values.legio.probePort) (list (int .Values.legio.httpPort) (int .Values.legio.clusterPort)) }}
{{- fail "legio.probePort must differ from legio.httpPort and legio.clusterPort" }}
{{- end }}
{{- if and .Values.security.tls.enabled (not .Values.security.tls.secretName) }}
{{- fail "security.tls.enabled needs security.tls.secretName: the Secret holding the PKCS12 stores, or the PEM files with security.tls.format=pem" }}
{{- end }}
{{- if not (or (include "legio.clusterSecretName" .) .Values.security.tls.enabled .Values.security.insecure) }}
{{- fail "the nodes would refuse to start without cluster secret nor TLS: keep security.clusterSecret.generate=true, give security.clusterSecret.secretName or security.tls, or set security.insecure=true on a network where every host is trusted" }}
{{- end }}
{{- $https := and .Values.security.tls.enabled .Values.security.tls.http }}
{{- if and (include "legio.httpAuth" .) (not $https) (not .Values.security.allowTokensOverPlainHttp) }}
{{- fail "HTTP tokens would travel in clear: set security.tls.enabled and security.tls.http, or security.allowTokensOverPlainHttp=true when TLS ends before the pods (ingress, service mesh)" }}
{{- end }}
{{- if and (ne .Values.service.type "ClusterIP") (not (include "legio.httpAuth" .)) (not .Values.service.allowUnauthenticated) }}
{{- fail (printf "service.type=%s publishes the HTTP API outside the cluster without a token: set security.httpToken or security.httpClients, or service.allowUnauthenticated=true" .Values.service.type) }}
{{- end }}
{{- if and .Values.podDisruptionBudget.enabled (gt (int .Values.podDisruptionBudget.maxUnavailable) (int .Values.legio.backupCount)) }}
{{- fail (printf "podDisruptionBudget.maxUnavailable (%d) is above legio.backupCount (%d): a node drain could remove every copy of a partition; raise legio.backupCount, or set podDisruptionBudget.enabled=false to accept that loss" (int .Values.podDisruptionBudget.maxUnavailable) (int .Values.legio.backupCount)) }}
{{- end }}
{{- end }}
