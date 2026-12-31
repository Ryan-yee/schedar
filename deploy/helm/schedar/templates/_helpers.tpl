{{/*
Expand the name of the chart.
*/}}
{{- define "schedar.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "schedar.fullname" -}}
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
{{- define "schedar.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels.
*/}}
{{- define "schedar.labels" -}}
helm.sh/chart: {{ include "schedar.chart" . }}
{{ include "schedar.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels.
*/}}
{{- define "schedar.selectorLabels" -}}
app.kubernetes.io/name: {{ include "schedar.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use.
*/}}
{{- define "schedar.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "schedar.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Resolve the control-plane server image reference (also used by migrate).
*/}}
{{- define "schedar.serverImage" -}}
{{- printf "%s:%s" .Values.server.image.repository (.Values.server.image.tag | default .Values.image.tag | default .Chart.AppVersion) }}
{{- end }}

{{/*
Resolve the control-plane server image pull policy.
*/}}
{{- define "schedar.serverImagePullPolicy" -}}
{{- .Values.server.image.pullPolicy | default .Values.image.pullPolicy }}
{{- end }}

{{/*
Resolve the worker agent image reference.
*/}}
{{- define "schedar.workerImage" -}}
{{- printf "%s:%s" .Values.worker.image.repository (.Values.worker.image.tag | default .Values.image.tag | default .Chart.AppVersion) }}
{{- end }}

{{/*
Resolve the worker agent image pull policy.
*/}}
{{- define "schedar.workerImagePullPolicy" -}}
{{- .Values.worker.image.pullPolicy | default .Values.image.pullPolicy }}
{{- end }}

{{/*
Resolve the Secret name holding database URL.
*/}}
{{- define "schedar.dbSecretName" -}}
{{- if .Values.database.existingSecret }}
{{- .Values.database.existingSecret }}
{{- else }}
{{- include "schedar.fullname" . }}
{{- end }}
{{- end }}

{{/*
Resolve the Secret name holding auth/encryption tokens.
*/}}
{{- define "schedar.authSecretName" -}}
{{- if .Values.auth.existingSecret }}
{{- .Values.auth.existingSecret }}
{{- else }}
{{- include "schedar.fullname" . }}
{{- end }}
{{- end }}

{{/*
Return true if the chart should generate a Secret resource.
*/}}
{{- define "schedar.createSecret" -}}
{{- $needDb := and (not .Values.database.existingSecret) .Values.database.url -}}
{{- $needAuth := and (not .Values.auth.existingSecret) (or .Values.auth.adminToken .Values.auth.workerToken .Values.auth.secretMasterKey) -}}
{{- if or $needDb $needAuth -}}true{{- end -}}
{{- end }}
