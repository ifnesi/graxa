{{- define "graxa.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "graxa.fullname" -}}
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

{{/* Component names: <fullname>-convert, <fullname>-dlq */}}
{{- define "graxa.convert.fullname" -}}
{{- printf "%s-convert" (include "graxa.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- define "graxa.dlq.fullname" -}}
{{- printf "%s-dlq" (include "graxa.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Common labels. app.kubernetes.io/instance comes with "graxa.selector": a key twice breaks strict YAML. */}}
{{- define "graxa.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: graxa
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- with .Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/* Selector labels of one component: include "graxa.selector" (list . "graxa-convert") */}}
{{- define "graxa.selector" -}}
{{- $root := index . 0 -}}
app.kubernetes.io/name: {{ index . 1 }}
app.kubernetes.io/instance: {{ $root.Release.Name }}
{{- end -}}

{{/* image reference from {repository, tag, digest}: include "graxa.image" (list . .Values.convert.image) */}}
{{- define "graxa.image" -}}
{{- $root := index . 0 -}}
{{- $img := index . 1 -}}
{{- if $img.digest -}}
{{- printf "%s@%s" $img.repository $img.digest -}}
{{- else -}}
{{- printf "%s:%s" $img.repository (default $root.Chart.AppVersion $img.tag) -}}
{{- end -}}
{{- end -}}

{{/* Name of the client Secret of a component ("" when there is none): (list . .Values.convert.client "convert") */}}
{{- define "graxa.clientSecret" -}}
{{- $root := index . 0 -}}
{{- $client := index . 1 -}}
{{- if $client.existingSecret -}}
{{- $client.existingSecret -}}
{{- else if $client.files -}}
{{- printf "%s-%s-client" (include "graxa.fullname" $root) (index . 2) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/*
Path of one client properties file, or "": include "graxa.clientFile" (list $client $client.kafkaFile).
A Secret the chart creates sets it only if the file is in client.files; an existing Secret is trusted to hold it.
*/}}
{{- define "graxa.clientFile" -}}
{{- $client := index . 0 -}}
{{- $name := index . 1 -}}
{{- if and $name (or $client.existingSecret (hasKey ($client.files | default dict) $name)) -}}
{{- printf "/etc/graxa/%s" $name -}}
{{- end -}}
{{- end -}}

{{- define "graxa.dlq.serviceAccountName" -}}
{{- if .Values.dlq.serviceAccount.create -}}
{{- default (include "graxa.dlq.fullname" .) .Values.dlq.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.dlq.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/* The Sign out link, or "" */}}
{{- define "graxa.dlq.logoutUrl" -}}
{{- $p := .Values.dlq.proxy -}}
{{- if eq (toString $p.logoutUrl) "auto" -}}
{{- if eq $p.type "oauth2-proxy" -}}/oauth2/sign_out{{- else if eq $p.type "openshift" -}}/oauth/sign_out{{- end -}}
{{- else -}}
{{- $p.logoutUrl -}}
{{- end -}}
{{- end -}}

{{/* Service port name and container port the Service points at */}}
{{- define "graxa.dlq.webPort" -}}
{{- if eq .Values.dlq.proxy.type "oauth2-proxy" -}}4180{{- else if eq .Values.dlq.proxy.type "openshift" -}}8443{{- else -}}8080{{- end -}}
{{- end -}}
{{- define "graxa.dlq.webPortName" -}}
{{- if eq .Values.dlq.proxy.type "openshift" -}}https{{- else -}}http{{- end -}}
{{- end -}}

{{- define "graxa.validate" -}}
{{- if .Values.convert.enabled -}}
{{- if and (not .Values.convert.routes) (not .Values.convert.existingRoutesConfigMap) -}}
{{- fail "convert.routes or convert.existingRoutesConfigMap is required (graxa-convert/CONFIG.md)" -}}
{{- end -}}
{{- end -}}
{{- if .Values.dlq.enabled -}}
{{- $p := .Values.dlq.proxy -}}
{{- if not (has $p.type (list "oauth2-proxy" "openshift" "none")) -}}
{{- fail (printf "dlq.proxy.type must be oauth2-proxy, openshift or none, not %q" $p.type) -}}
{{- end -}}
{{- if eq $p.type "oauth2-proxy" -}}
{{- if not $p.oauth2Proxy.issuerUrl -}}{{- fail "dlq.proxy.oauth2Proxy.issuerUrl is required (your OpenID Connect issuer)" -}}{{- end -}}
{{- if not $p.oauth2Proxy.existingSecret -}}{{- fail "dlq.proxy.oauth2Proxy.existingSecret is required (client-id, client-secret, cookie-secret)" -}}{{- end -}}
{{- end -}}
{{- if eq $p.type "openshift" -}}
{{- if not $p.openshift.image -}}{{- fail "dlq.proxy.openshift.image is required: oc get istag -n openshift oauth-proxy:v4.4 -o jsonpath='{.image.dockerImageReference}'" -}}{{- end -}}
{{- if not $p.openshift.existingSecret -}}{{- fail "dlq.proxy.openshift.existingSecret is required (cookie-secret)" -}}{{- end -}}
{{- if not .Values.dlq.route.enabled -}}{{- fail "dlq.route.enabled is required with proxy.type openshift (the OAuth redirect points at the Route)" -}}{{- end -}}
{{- if and (not .Values.dlq.serviceAccount.create) (not .Values.dlq.serviceAccount.name) -}}{{- fail "dlq.serviceAccount: with proxy.type openshift, create it or name one annotated with serviceaccounts.openshift.io/oauth-redirectreference (charts/graxa/README.md)" -}}{{- end -}}
{{- end -}}
{{- if and .Values.dlq.ingress.enabled (eq $p.type "openshift") -}}
{{- fail "dlq.ingress: with proxy.type openshift use dlq.route (the proxy serves TLS and needs the Route for its OAuth redirect)" -}}
{{- end -}}
{{- end -}}
{{- end -}}
