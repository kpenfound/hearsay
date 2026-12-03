{{- define "hearsay.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "hearsay.selectorLabels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "hearsay.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{ include "hearsay.selectorLabels" . }}
app.kubernetes.io/version: {{ .Values.image.tag | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "hearsay.services" -}}
- {key: connectors, name: connectors, port: 8081}
- {key: distiller, name: distiller, port: 8082}
- {key: assertWorker, name: assert-worker, port: 8083}
- {key: api, name: api, port: 8080}
{{- end -}}

{{- define "hearsay.image" -}}
{{- $tag := required "image.tag is required: a published version, such as v0.10.0 (there is no latest)" .Values.image.tag -}}
{{- if .Values.image.digest -}}
{{- printf "%s:%s@%s" .Values.image.repository $tag .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository $tag -}}
{{- end -}}
{{- end -}}

{{- define "hearsay.databaseEnv" -}}
- name: HEARSAY_DATABASE_URL
  valueFrom:
    secretKeyRef:
      name: {{ required "database.existingSecret is required: the name of an existing Secret holding the Postgres URL" .Values.database.existingSecret | quote }}
      key: {{ required "database.key is required" .Values.database.key | quote }}
{{- end -}}

{{- define "hearsay.configForm" -}}
{{- $forms := list -}}
{{- if .Values.config.hearsayYaml -}}{{- $forms = append $forms "hearsayYaml" -}}{{- end -}}
{{- if .Values.config.files -}}{{- $forms = append $forms "files" -}}{{- end -}}
{{- if .Values.config.volume -}}{{- $forms = append $forms "volume" -}}{{- end -}}
{{- if ne (len $forms) 1 -}}
{{- fail (printf "set exactly one of config.hearsayYaml, config.files and config.volume; %s set" (ternary "none is" (printf "%s are" (join " and " $forms)) (eq (len $forms) 0))) -}}
{{- end -}}
{{- first $forms -}}
{{- end -}}

{{- define "hearsay.configKey" -}}
{{- replace "/" "." . -}}
{{- end -}}

{{- define "hearsay.configMapName" -}}
{{- printf "%s-config" (include "hearsay.fullname" .) -}}
{{- end -}}

{{- define "hearsay.configData" -}}
{{- if eq (include "hearsay.configForm" .) "hearsayYaml" }}
hearsay.yaml: {{ .Values.config.hearsayYaml | quote }}
{{- else }}
{{- $seen := dict }}
{{- range $path, $content := .Values.config.files }}
{{- if or (hasPrefix "/" $path) (has ".." (splitList "/" $path)) (gt (len (splitList "/" $path)) 2) }}
{{- fail (printf "config.files: %q is not a path inside the configuration; the directory form is <directory>/<file>, one level deep" $path) }}
{{- end }}
{{- $key := include "hearsay.configKey" $path }}
{{- if not (regexMatch "^[-._a-zA-Z0-9]+$" $key) }}
{{- fail (printf "config.files: %q has a character a ConfigMap key cannot hold" $path) }}
{{- end }}
{{- if hasKey $seen $key }}
{{- fail (printf "config.files: %q and %q would be the same ConfigMap key" (get $seen $key) $path) }}
{{- end }}
{{- $_ := set $seen $key $path }}
{{ $key | quote }}: {{ $content | quote }}
{{- end }}
{{- end }}
{{- end -}}

{{- define "hearsay.configVolume" -}}
{{- include "hearsay.configVolumeFrom" (dict "root" . "name" (include "hearsay.configMapName" .)) -}}
{{- end -}}

{{- define "hearsay.configVolumeFrom" -}}
{{- $form := include "hearsay.configForm" .root -}}
{{- if eq $form "volume" -}}
{{- toYaml .root.Values.config.volume -}}
{{- else -}}
configMap:
  name: {{ .name }}
  {{- if eq $form "files" }}
  items:
    {{- range $path, $_ := .root.Values.config.files }}
    - key: {{ include "hearsay.configKey" $path | quote }}
      path: {{ $path | quote }}
    {{- end }}
  {{- end }}
{{- end -}}
{{- end -}}

{{- define "hearsay.env" -}}
{{- $root := .root -}}
{{- $env := merge (deepCopy (.svc.env | default dict)) ($root.Values.env | default dict) -}}
{{- $secretEnv := merge (deepCopy (.svc.secretEnv | default dict)) ($root.Values.secretEnv | default dict) -}}
- name: HEARSAY_CONFIG
  value: /etc/hearsay
- name: HEARSAY_DEPLOYMENT
  value: {{ $root.Values.control.deployment | quote }}
- name: HEARSAY_CONTROL_MODE
  value: {{ ternary "owner" "client" (eq .name "connectors") }}
- name: HEARSAY_CONTROL_URL
  value: {{ printf "http://%s-control:8084" (include "hearsay.fullname" $root) | quote }}
- name: HEARSAY_CONTROL_LISTEN
  value: "0.0.0.0:8084"
- name: HEARSAY_CONTROL_TOKEN_ENV
  value: HEARSAY_CONTROL_TOKEN
- name: HEARSAY_CONTROL_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ required "control.existingSecret is required" $root.Values.control.existingSecret | quote }}
      key: {{ required "control.key is required" $root.Values.control.key | quote }}
- name: HEARSAY_DATA_DIR
  value: {{ ternary "/var/lib/hearsay/inbox" "" (eq .name "connectors") | quote }}
- name: HEARSAY_DATA_RETAINED
  value: {{ ternary "true" "false" (eq .name "connectors") | quote }}
{{- if eq .name "connectors" }}
- name: HEARSAY_INBOX_MAX_BYTES
  value: {{ $root.Values.inbox.maxBytes | quote }}
- name: HEARSAY_INBOX_MAX_PENDING
  value: {{ $root.Values.inbox.maxPending | quote }}
- name: HEARSAY_INBOX_MAX_PAYLOAD
  value: {{ $root.Values.inbox.maxPayload | quote }}
- name: HEARSAY_INBOX_OUTCOME_RETENTION
  value: {{ $root.Values.inbox.outcomeRetention | quote }}
{{- end }}
{{ include "hearsay.databaseEnv" $root }}
{{- range $name, $value := $env }}
{{- if hasKey $secretEnv $name }}
{{- fail (printf "%s is in both env and secretEnv; set it in one" $name) }}
{{- end }}
{{- include "hearsay.reserved" $name }}
- name: {{ $name | quote }}
  value: {{ $value | toString | quote }}
{{- end }}
{{- range $name, $ref := $secretEnv }}
{{- include "hearsay.reserved" $name }}
- name: {{ $name | quote }}
  valueFrom:
    secretKeyRef:
      name: {{ required (printf "secretEnv.%s.secret is required" $name) $ref.secret | quote }}
      key: {{ required (printf "secretEnv.%s.key is required" $name) $ref.key | quote }}
{{- end }}
{{- end -}}

{{- define "hearsay.reserved" -}}
{{- if or (hasPrefix "HEARSAY_CONTROL_" .) (hasPrefix "HEARSAY_DATA_" .) (hasPrefix "HEARSAY_INBOX_" .) (eq . "HEARSAY_DEPLOYMENT") (has . (list "HEARSAY_CONFIG" "HEARSAY_DATABASE_URL" "HEARSAY_LISTEN" "HEARSAY_API_LISTEN" "HEARSAY_DISTILLER_LISTEN" "HEARSAY_ASSERT_WORKER_LISTEN" "HEARSAY_CONTROL_TOKEN")) -}}
{{- fail (printf "%s is set by the chart: the configuration comes from config, the database URL from database.existingSecret, and the probes and Services assume the default listen addresses" .) -}}
{{- end -}}
{{- end -}}

{{- define "hearsay.inboxClaim" -}}
{{- default (printf "%s-inbox" (include "hearsay.fullname" .)) .Values.inbox.existingClaim -}}
{{- end -}}

{{- define "hearsay.validateControl" -}}
{{- if not .Values.inbox.enabled -}}
{{- fail "inbox.enabled must be true: acknowledged work requires retained storage" -}}
{{- end -}}
{{- if not (has .Values.inbox.accessMode (list "ReadWriteOncePod" "ReadWriteOnce")) -}}
{{- fail "inbox.accessMode must be ReadWriteOncePod or ReadWriteOnce on local block storage" -}}
{{- end -}}
{{- if and .Values.config.volume.persistentVolumeClaim (eq .Values.config.volume.persistentVolumeClaim.claimName (include "hearsay.inboxClaim" .)) -}}
{{- fail "configuration must not mount the inbox claim into clients" -}}
{{- end -}}
{{- if and .Values.reconfigure.previousConfig.persistentVolumeClaim (eq .Values.reconfigure.previousConfig.persistentVolumeClaim.claimName (include "hearsay.inboxClaim" .)) -}}
{{- fail "the previous configuration must not mount the inbox claim" -}}
{{- end -}}
{{- if not .Values.inbox.size -}}{{- fail "inbox.size is required" -}}{{- end -}}
{{- if or (lt (int64 .Values.inbox.maxBytes) 4096) (lt (int .Values.inbox.maxPending) 1) (lt (int .Values.inbox.maxPayload) 1) (gt (int .Values.inbox.maxPayload) 4194304) (not .Values.inbox.outcomeRetention) -}}
{{- fail "inbox requires positive bounded capacity and retention" -}}
{{- end -}}
{{- $_ := required "control.deployment is required and must remain stable" .Values.control.deployment -}}
{{- $_ := required "control.existingSecret is required: a private credential of at least 32 bytes" .Values.control.existingSecret -}}
{{- $_ := required "control.key is required" .Values.control.key -}}
{{- if or (ne (int .Values.podSecurityContext.runAsUser) 65534) (ne (int .Values.podSecurityContext.runAsGroup) 65534) (ne (int .Values.podSecurityContext.fsGroup) 65534) -}}
{{- fail "inbox permissions require runAsUser, runAsGroup and fsGroup 65534" -}}
{{- end -}}
{{- range $key := list "app.kubernetes.io/name" "app.kubernetes.io/instance" "app.kubernetes.io/component" -}}
{{- if hasKey $.Values.podLabels $key -}}{{- fail "podLabels must not override service identity" -}}{{- end -}}
{{- end -}}
{{- range $svc := include "hearsay.services" . | fromYamlArray -}}
{{- $values := index $.Values $svc.key -}}
{{- if ne (toString $values.replicas) "1" -}}
{{- fail (printf "%s.replicas must be 1: one owner and one participant per role are supported" $svc.key) -}}
{{- end -}}
{{- if and (ne $svc.key "connectors") (or $values.extraVolumes $values.extraVolumeMounts) -}}
{{- fail "clients must not mount inbox storage; extra volumes are supported only for connectors sources" -}}
{{- end -}}
{{- range $mount := $values.extraVolumeMounts -}}
{{- if or (not $mount.readOnly) (has $mount.name (list "config" "tmp" "inbox")) (hasPrefix "/var/lib/hearsay" $mount.mountPath) (eq $mount.mountPath "/") -}}
{{- fail "extra source mounts must be read-only and separate from inbox, config and tmp" -}}
{{- end -}}
{{- end -}}
{{- range $volume := $values.extraVolumes -}}
{{- if or (has $volume.name (list "config" "tmp" "inbox")) (and $volume.persistentVolumeClaim (eq $volume.persistentVolumeClaim.claimName (include "hearsay.inboxClaim" $))) -}}
{{- fail "extra source volumes must not reference the inbox claim or reserved volumes" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
