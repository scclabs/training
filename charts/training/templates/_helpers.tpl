{{/* Chart name, overridable. */}}
{{- define "training.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Fully qualified app name. */}}
{{- define "training.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "training.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "training.labels" -}}
helm.sh/chart: {{ include "training.chart" . }}
{{ include "training.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/component: controller-manager
{{- end -}}

{{- define "training.selectorLabels" -}}
app.kubernetes.io/name: {{ include "training.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
control-plane: controller-manager
{{- end -}}

{{- define "training.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (printf "%s-manager" (include "training.fullname" .)) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "training.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}

{{- define "training.webhookServiceName" -}}
{{- printf "%s-webhook" (include "training.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "training.metricsServiceName" -}}
{{- printf "%s-metrics" (include "training.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "training.webhookCertName" -}}
{{- printf "%s-webhook-cert" (include "training.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "training.metricsCertName" -}}
{{- printf "%s-metrics-cert" (include "training.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
