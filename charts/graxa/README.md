# Graxa Helm chart

Installs [graxa-convert](../../graxa-convert/README.md) (XML to Avro with Kafka Streams) and the
[Gx DLQ Manager](../../graxa-dlq/README.md) (graxa-dlq) on Kubernetes or OpenShift. One release
can run both apps or only one: for example one release per converter `applicationId`, and one
Gx DLQ Manager for all their DLQs.

```mermaid
flowchart LR
    user(["Operator"]) --> ing["Ingress or Route"]
    ing --> svc["Service graxa-dlq"]
    subgraph dlqpod ["Pod graxa-dlq"]
        proxy["login proxy<br/>oauth2-proxy or OpenShift OAuth"] -- "127.0.0.1:8080<br/>X-Forwarded-User" --> app["graxa-dlq"]
    end
    svc --> proxy
    subgraph convpod ["Pods graxa-convert"]
        conv["graxa-convert"]
    end
    cm[("ConfigMap<br/>routes.yaml")] --> conv
    sec[("Secret<br/>kafka.properties<br/>schema-registry.properties")] --> conv
    sec2[("Secret<br/>kafka.properties")] --> app
    conv <--> kafka[("Kafka and<br/>Schema Registry")]
    app <--> kafka
```

The chart creates Deployments, ConfigMaps, the Service, a ServiceAccount and, if you turn
them on, an Ingress, an OpenShift Route and a NetworkPolicy. It does **not** create topics,
ACLs, schemas or secrets with real credentials: those belong to your platform (Confluent for
Kubernetes, Terraform, your secret manager). Add such manifests with `extraObjects` if you
want them in the same release.

Both apps run as any non-root UID with a read-only root filesystem, so they pass the
Kubernetes `restricted` Pod Security profile and OpenShift `restricted-v2`.

## Before you install

1. **Topics and ACLs**: the input, output and DLQ topics, and the DLQ Manager's audit topic
   ([graxa-convert permissions](../../graxa-convert/README.md#kafka-permissions),
   [graxa-dlq permissions](../../graxa-dlq/README.md#kafka-permissions)).
2. **Schemas**: one `<to>-value` subject per output topic
   ([draft them with suggest-schema](../../README.md#offline-tools-from-xml-to-a-schema-and-routes)).
3. **Client Secrets**, one per app, from your secret manager. Every key is mounted as a file
   in `/etc/graxa`, so certificates can sit next to the properties
   ([shape](../../deploy/k8s/graxa-convert/secret.example.yaml)):

   | Secret | Keys |
   |---|---|
   | graxa-convert | `kafka.properties`, `schema-registry.properties`, optional `ca.crt` ... |
   | graxa-dlq | `kafka.properties`, optional `ca.crt` ... |

4. **Login proxy Secret** for the DLQ Manager (see [Sign-in](#sign-in-to-the-gx-dlq-manager)).

## Install

```bash
helm upgrade --install graxa charts/graxa -n graxa --create-namespace \
  -f charts/graxa/examples/oidc-ingress.yaml \
  --set-file convert.routes=my-routes.yaml
```

`--set-file` puts your [routes.yaml](../../graxa-convert/CONFIG.md) in a ConfigMap. A change
to it (or to `dlq.config`) rolls the pods, so the apps restart with the new configuration.
Prefer your own ConfigMap? Set `convert.existingRoutesConfigMap` (key `routes.yaml`).

Example values:

| File | For |
|---|---|
| [examples/oidc-ingress.yaml](examples/oidc-ingress.yaml) | Both apps; Keycloak, Entra ID, Okta... through oauth2-proxy; nginx Ingress with TLS; NetworkPolicy |
| [examples/openshift.yaml](examples/openshift.yaml) | OpenShift OAuth proxy and a re-encrypting Route |
| [examples/compose-demo.yaml](examples/compose-demo.yaml) | A local test cluster next to this repository's Docker Compose stack (no login) |

Then check:

```bash
kubectl -n graxa logs deploy/graxa-convert | grep -E 'subject|RUNNING'   # one line per destination, then RUNNING
kubectl -n graxa get pods                                                 # graxa-dlq 2/2 Ready
```

### Images

By default both images come from `ghcr.io/ifnesi/` with the chart's `appVersion` as tag.
Set `convert.image.tag` and `dlq.image.tag` to use another build, and in production pin
`image.digest` (`sha256:...`), which wins over the tag.

### Argo CD

Point an Application at the chart in Git and keep your values next to it:

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: graxa
  namespace: argocd
spec:
  project: default
  destination: {server: https://kubernetes.default.svc, namespace: graxa}
  sources:
    - repoURL: https://github.com/ifnesi/graxa
      targetRevision: main          # or a release tag
      path: charts/graxa
      helm:
        valueFiles: [$values/graxa/values.yaml]
    - repoURL: https://github.com/<you>/<gitops-repo>
      targetRevision: main
      ref: values
  syncPolicy:
    automated: {prune: true, selfHeal: true}
```

Put the routes in the values file as `convert.routes: |` (a multi-line string).

## Connecting to Kafka and Schema Registry

Both apps pass client properties through unchanged, so SASL/PLAIN, SCRAM, OAUTHBEARER, mTLS
and Schema Registry basic, bearer (OAuth) or mTLS auth all work
([examples](../../docs/connecting.md)).

```yaml
convert:
  client:
    existingSecret: graxa-convert-client   # kafka.properties, schema-registry.properties
  env:                                     # single values win over the files
    - {name: GRAXA_PROCESSING_GUARANTEE, value: exactly_once_v2}
  # OAUTHBEARER with Kafka 4.x clients: allow the token endpoint
  javaOpts: "-XX:MaxRAMPercentage=75 -Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=https://idp.example.com/oauth2/token"
dlq:
  client:
    existingSecret: graxa-dlq-client       # kafka.properties
```

Without a Secret, set everything as variables (`GRAXA_KAFKA_BOOTSTRAP_SERVERS`, ...) in
`env`, or reference Secrets with `envFrom`. For quick tests only, `client.files` makes the
chart create the Secret from values.

With `existingSecret`, the chart expects the keys named by `kafkaFile` and (graxa-convert)
`schemaRegistryFile`: the app stops if a named file is missing. If the Secret holds only
`kafka.properties` and Schema Registry is configured in `env`, set
`convert.client.schemaRegistryFile: ""`. With `client.files` the chart points only at the
files it was given.

## Sign-in to the Gx DLQ Manager

People sign in at a proxy in the same pod. It passes their name in a trusted header, and the
app listens only on `127.0.0.1`, so nothing can reach it around the proxy. The account
menu's **Sign out** goes to the proxy's sign-out path (`dlq.proxy.logoutUrl`, `auto` by
default). Full background: [graxa-dlq · Authentication](../../graxa-dlq/README.md#authentication).

Keys in this table are under `dlq.proxy`.

| `dlq.proxy.type` | Who signs in | You provide |
|---|---|---|
| `oauth2-proxy` (default) | Anyone your OpenID Connect provider signs in, optionally limited to `allowedGroups` | `oauth2Proxy.issuerUrl` and a Secret with `client-id`, `client-secret`, `cookie-secret` |
| `openshift` | OpenShift users who pass a SubjectAccessReview (default: may get Services in the namespace) | `openshift.image` (your cluster's oauth-proxy), a Secret with `cookie-secret`, `route.enabled: true` |
| `none` | Whoever your own authenticating proxy lets through | A proxy that sets `X-Forwarded-User` and strips it from clients, and `networkPolicy` so only that proxy reaches the pod |

oauth2-proxy with Keycloak:

```bash
kubectl -n graxa create secret generic graxa-dlq-oidc \
  --from-literal=client-id=graxa-dlq --from-literal=client-secret='<from Keycloak>' \
  --from-literal=cookie-secret="$(openssl rand -base64 32 | tr -- '+/' '-_')"
```

```yaml
dlq:
  proxy:
    type: oauth2-proxy
    oauth2Proxy:
      issuerUrl: https://login.example.com/realms/ops
      existingSecret: graxa-dlq-oidc
      allowedGroups: [kafka-operators]
      scope: "openid email profile groups"
  ingress:
    enabled: true
    className: nginx
    host: dlq.example.com
    tls: [{secretName: graxa-dlq-tls, hosts: [dlq.example.com]}]
```

Register `https://dlq.example.com/oauth2/callback` as the client's redirect URI.

For `openshift`, the Secret's `cookie-secret` can be any non-empty value (for example
`openssl rand -base64 32`); the proxy passes no access token, so oauth-proxy's 16/24/32-byte
rule does not apply. The chart's ServiceAccount carries the OAuth redirect annotation that
sends people back to the Route after login. To use your own (`serviceAccount.create: false`
and `serviceAccount.name`), annotate it yourself:
`serviceaccounts.openshift.io/oauth-redirectreference.primary: '{"kind":"OAuthRedirectReference","apiVersion":"v1","reference":{"kind":"Route","name":"<route>"}}'`,
where `<route>` is the Route's name: `graxa-dlq` for a release named `graxa` (or any release
name containing `graxa`), otherwise `<release>-graxa-dlq`. `kubectl get route` shows it.

The single-user `local` profile of the Docker Compose demo is refused on Kubernetes on
purpose: the app stops at startup when it sees one.

## Gx DLQ Manager settings

`dlq.config` is written to `/config/application.yaml` over the image defaults
([graxa-dlq/config/application.yaml](../../graxa-dlq/config/application.yaml)), so set only
what differs. A list replaces the default list as a whole: give each `dlqs` entry all its
fields.

```yaml
dlq:
  config:
    graxa-dlq:
      branding: {cluster-label: prod-eu}
      ui: {display-zone: Europe/Oslo, auto-refresh-options: [10s, 30s, 1m]}
      dlqs:
        - topic: graxa.dlq
          error-header-prefix: "__dlq.graxa.errors."
          redrive-header-prefix: "__dlq.graxa.redrive."
          reasons: [XML_MALFORMED, RECORD_PATH_NOT_FOUND, FIELD_MISSING, VALUE_INVALID,
                    SHAPE_INVALID, SELECTOR_MISSING, SELECTOR_UNKNOWN, SELECTOR_REPEATED,
                    UNKNOWN_FIELDS, KEY_MISSING, KEY_REPEATED, OUTPUT_TOO_LARGE]
          value-format: auto
          auto-archive-attempts: 5
          allowed-targets: [payments.credit-transfers.xml]
```

Auto-archive runs as a sweep every `auto-archive.interval` (default `1m`, set under
`graxa-dlq:` in `dlq.config`): a message that reaches its attempt limit can wait up to that long.

The DLQ Manager always runs one replica: its transactional producer fences a second one.

## Values

The commented [values.yaml](values.yaml) is the reference. The main keys:

| Key | Default | Meaning |
|---|---|---|
| `convert.enabled`, `dlq.enabled` | `true` | Install each app |
| `convert.replicaCount` | `1` | Converter pods; they share the input partitions |
| `convert.routes` | | routes.yaml content (or `convert.existingRoutesConfigMap`) |
| `*.image.repository`, `tag`, `digest` | ghcr.io/ifnesi/..., appVersion | Image; digest wins |
| `*.client.existingSecret` | | Secret mounted in `/etc/graxa` |
| `*.client.files` | `{}` | Let the chart create that Secret (tests) |
| `*.env`, `*.envFrom`, `*.javaOpts` | | Extra variables and JVM options |
| `*.resources` | 1 CPU / 1 GiB limits | Requests and limits |
| `*.startupProbe`, `readinessProbe`, `livenessProbe` | | Probe timing (the checks themselves are fixed) |
| `*.hostAliases`, `nodeSelector`, `tolerations`, `affinity`, `extraVolumes`, `extraVolumeMounts` | | Pod placement and extras |
| `dlq.config` | `{}` | graxa-dlq settings over the image defaults |
| `dlq.proxy.type` | `oauth2-proxy` | `oauth2-proxy`, `openshift` or `none` |
| `dlq.proxy.logoutUrl` | `auto` | Sign out link; `""` hides it |
| `dlq.proxy.extraArgs`, `dlq.proxy.env` | | Extra proxy arguments and variables |
| `dlq.service.type`, `port` | `ClusterIP`, `80` | Service (OpenShift proxy: 443) |
| `dlq.ingress.*` | off | Ingress to the proxy |
| `dlq.route.*` | off | OpenShift Route (re-encrypt with the OpenShift proxy, edge otherwise) |
| `dlq.networkPolicy.enabled`, `from` | off | Only `from` may reach the web port |
| `podSecurityContext`, `containerSecurityContext` | restricted | Shared by both apps |
| `extraObjects` | `[]` | Any other manifests (KafkaTopic, ExternalSecret...) |

## Testing the chart

`helm lint charts/graxa --set-file convert.routes=examples/routes.yaml` and `helm template`
run in CI. To try a real install on your laptop next to the Docker Compose stack, load the
local images into a test cluster on the `graxa` network and use
[examples/compose-demo.yaml](examples/compose-demo.yaml).
