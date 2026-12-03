{{/* vim: set filetype=mustache: */}}
{{/*
Expand the name of the chart.
*/}}
{{- define "rucio-traces.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "rucio-traces.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "rucio-traces.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "rucio-traces.labels" -}}
helm.sh/chart: {{ include "rucio-traces.chart" . }}
{{ include "rucio-traces.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "rucio-traces.selectorLabels" -}}
app.kubernetes.io/name: {{ include "rucio-traces.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "rucio-traces.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "rucio-traces.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Progress-based liveness probe. The tracers can deadlock inside go-stomp
(Disconnect blocking on a dead processLoop) while the process and the metrics
endpoint stay up, so an HTTP probe is not enough. This probe fails when the
given "<metric>_send" counter has not increased since the last successful
probe; the pod is restarted after failureThreshold consecutive stalls.
Usage: include "rucio-traces.progressProbe" (dict "metric" "swpop" "Values" .Values)
*/}}
{{- define "rucio-traces.progressProbe" -}}
{{- $p := .Values.progressProbe -}}
{{- if $p.enabled -}}
livenessProbe:
  exec:
    command:
      - /bin/sh
      - -c
      - >-
        v=$(wget -qO- -T 10 http://localhost:{{ .Values.monitoring.promPort }}/metrics
        | awk '$1=="rucio_tracer_{{ .metric }}_send"{print $2}');
        [ -n "$v" ] || exit 1;
        [ -f /tmp/progress ] && [ "$(cat /tmp/progress)" = "$v" ] && exit 1;
        echo "$v" > /tmp/progress
  initialDelaySeconds: {{ $p.initialDelaySeconds }}
  periodSeconds: {{ $p.periodSeconds }}
  timeoutSeconds: {{ $p.timeoutSeconds }}
  failureThreshold: {{ index $p.failureThreshold .metric }}
{{- end }}
{{- end }}
