{{- define "basera.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}{{ .Release.Name | trunc 63 | trimSuffix "-" }}{{- else -}}{{ printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" }}{{- end -}}
{{- end -}}

{{- define "basera.labels" -}}
app.kubernetes.io/name: basera
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "basera.selector" -}}
app.kubernetes.io/name: basera
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "basera.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag -}}
{{- if eq .Values.runtime "gvisor" -}}{{ .Values.image.repository }}:{{ $tag }}-gvisor{{- else -}}{{ .Values.image.repository }}:{{ $tag }}{{- end -}}
{{- end -}}

{{- define "basera.adminSecret" -}}
{{- default (printf "%s-admin" (include "basera.fullname" .)) .Values.api.adminTokenSecretName -}}
{{- end -}}

{{/* The router key: every pool's secret is derived from it. Never mounted on a chunk. */}}
{{- define "basera.routerKeySecret" -}}
{{ include "basera.fullname" . }}-router-key
{{- end -}}

{{/* Whether this release runs chunks. */}}
{{- define "basera.chunks" -}}
{{- if or (eq .Values.mode "pool") (and (eq .Values.mode "cluster") .Values.cluster.quickstartPool.enabled) -}}true{{- end -}}
{{- end -}}

{{- define "basera.poolName" -}}
{{- if eq .Values.mode "pool" -}}{{ required "mode=pool needs pool.name" .Values.pool.name }}{{- else -}}{{ .Values.cluster.quickstartPool.name }}{{- end -}}
{{- end -}}

{{- define "basera.poolSecret" -}}
{{- if eq .Values.mode "pool" -}}{{ required "mode=pool needs pool.secretName (basera pool-secret)" .Values.pool.secretName }}{{- else -}}{{ include "basera.fullname" . }}-pool-{{ .Values.cluster.quickstartPool.name }}{{- end -}}
{{- end -}}

{{- define "basera.routerUrl" -}}
{{- if eq .Values.mode "pool" -}}{{ required "mode=pool needs pool.routerUrl" .Values.pool.routerUrl }}{{- else -}}http://{{ include "basera.fullname" . }}.{{ .Release.Namespace }}.svc:{{ .Values.api.port }}{{- end -}}
{{- end -}}

{{/* The tenant whose default classes a daemon bootstraps: a dedicated pool's, else the install's. */}}
{{- define "basera.ownerTenant" -}}
{{- if and (eq .Values.mode "pool") .Values.pool.tenant -}}{{ .Values.pool.tenant }}{{- else -}}{{ .Values.tenant }}{{- end -}}
{{- end -}}

{{/* The Secret with key "dsn": bring your own, or the bundled Postgres's. */}}
{{- define "basera.storeSecret" -}}
{{- if .Values.postgres.bundled -}}{{ include "basera.fullname" . }}-store{{- else -}}{{ required "mode=cluster needs postgres.external.dsnSecretName or postgres.bundled=true" .Values.postgres.external.dsnSecretName }}{{- end -}}
{{- end -}}
