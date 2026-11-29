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
