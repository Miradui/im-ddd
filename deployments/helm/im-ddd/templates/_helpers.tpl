{{- define "im-ddd.fullname" -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "im-ddd.labels" -}}
app.kubernetes.io/part-of: im-ddd
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Values.global.imageTag | quote }}
im-ddd.io/environment: {{ .Values.global.environment | quote }}
{{- end -}}

{{- define "im-ddd.securityContext" -}}
runAsNonRoot: {{ .Values.security.runAsNonRoot }}
runAsUser: {{ .Values.security.runAsUser }}
readOnlyRootFilesystem: {{ .Values.security.readOnlyRootFilesystem }}
allowPrivilegeEscalation: false
capabilities:
  drop:
    - ALL
{{- end -}}
