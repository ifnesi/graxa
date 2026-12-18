# <img src="docs/favicon.png" alt="" width="56" align="center"> Graxa

**XML to Avro on Kafka, driven by your Schema Registry, with a dead-letter queue you can
actually work with.**

Graxa has two parts that are used together:

| Component | What it does |
|---|---|
| [**graxa-convert**](graxa-convert/README.md) | A stateless Kafka Streams app. Reads XML from input topics and writes Avro to output topics, using the latest schema of each output subject as the contract. Routes by message content (first match wins), runs exactly-once, and sends anything it cannot convert to a DLQ **unchanged**, with a stable reason code and the field path in `graxa.errors.*` headers. Includes offline tools to suggest a schema from samples or an XSD, validate routes and dry-run samples. |
| [**graxa-dlq**](graxa-dlq/README.md) | **Gx DLQ Manager**: a web app to browse dead-letter topics, filter by reason, source and time, and re-drive the original bytes to approved topics, with `graxa.redrive.*` lineage headers and an audit trail of who did what. |

No new schema language and no code per message type: you write the Avro schema (or let
`suggest-schema` draft it), register it, and add a few lines to [`routes.yaml`](examples/routes.yaml).

```mermaid
flowchart LR
    xml[/"XML input topics"/] --> convert["graxa-convert<br/>route → convert → check"]
    sr[("Schema Registry<br/>&lt;to&gt;-value")] -. latest schema at startup .-> convert
    convert -- "Avro" --> out[/"Avro output topics"/]
    convert -- "original XML +<br/>graxa.errors.* headers" --> dlq[/"graxa.dlq"/]
    dlq --> ui["graxa-dlq<br/>browse · re-drive · archive"]
    ui -- "same bytes +<br/>graxa.redrive.* headers" --> xml
    ui --> audit[/"graxa.dlq-audit"/]
```

## Documentation

| I want to… | Read |
|---|---|
| Understand the converter: message flow, DLQ, authentication, running and deploying it | [graxa-convert/README.md](graxa-convert/README.md) |
| Write or change `routes.yaml`: every setting, matchers, keys, error reasons, worked examples | [graxa-convert/CONFIG.md](graxa-convert/CONFIG.md) |
| Look up the route grammar quickly | [CONFIG.md · Route grammar](graxa-convert/CONFIG.md#route-grammar) |
| Draft an Avro schema from samples or an XSD | [CONFIG.md · SuggestSchema](graxa-convert/CONFIG.md#suggestschema-cli-options) |
| Check routes and samples offline before deploying | [CONFIG.md · ValidateRoutes and DryRun](graxa-convert/CONFIG.md#validateroutes-and-dryrun-offline) |
| Fix a message that landed in the DLQ | [CONFIG.md · From DLQ reason to config change](graxa-convert/CONFIG.md#from-dlq-reason-to-config-change) |
| Browse, re-drive and audit DLQ messages; auto-refresh | [graxa-dlq/README.md](graxa-dlq/README.md) |
| Sign people in and out of the Gx DLQ Manager (OIDC via a login proxy) | [graxa-dlq README · Authentication](graxa-dlq/README.md#authentication), [Sign out](graxa-dlq/README.md#sign-out) |
| Try the example logistics and payments messages | [examples/README.md](examples/README.md) |
| Get editor completion and validation for routes | [graxa-convert/routes.schema.json](graxa-convert/routes.schema.json) (JSON Schema) |

## Configuring routes at a glance

One YAML file says where each XML message goes. Given this carrier event on
`logistics.shipment-events.xml`:

```xml
<ShipmentEvent eventType="TRANSPORT.DEPA.ACT" occurredAt="2026-12-14T06:42:00Z" ...>
  <shipmentId>NRSL2612000481</shipmentId>
  <carrier scac="NRSL" name="Nordsee Lines"/>
  <reference type="BOL">NRSL224518873</reference>
  <extensions><vessel imo="9811000" name="NORDSEE AURORA"/></extensions>
</ShipmentEvent>
```

these routes split the feed by event type, pick the Kafka key from the XML, and decide what
happens to XML fields the Avro schema does not know about:

```yaml
applicationId: graxa-convert
dlqTopic: graxa.dlq
routes:
  # Split one input by content: first match wins.
  - from: logistics.shipment-events.xml
    select: /eventType                  # attribute or child element; deeper: /AppHdr/MsgDefIdr
    cases:
      - prefix: TRANSPORT.DEPA.         # also: equals, in: [..], matches: <regex>
        to: logistics.shipment-departures   # schema = subject logistics.shipment-departures-value
        key: /shipmentId                # Kafka key from the XML (omit to keep the input key)
        rename: { referenceText: "#text" }  # avroField: XML name (here: element text)
        unknown-fields: capture:extras  # keep vendor extensions in a map field
      - default: true
        to: logistics.shipment-events
        key: [/carrier/scac, /shipmentId]   # composite key "NRSL:NRSL2612000481"
        unknown-fields: drop            # ignore what the schema does not use

  # Or send everything to one topic, unwrapping an envelope (renames abridged).
  - from: payments.credit-transfers.xml
    to: payments.credit-transfers
    recordPath: /Document/FIToFICstmrCdtTrf/CdtTrfTxInf
    rename: { paymentId: PmtId, uetr: UETR, amount: IntrBkSttlmAmt, debtor: Dbtr, creditor: Cdtr }
    unknown-fields: strict              # any unmapped field sends the message to the DLQ
```

Against the example messages, the logistics route sends 3 departures to
`logistics.shipment-departures` and the other 7 events to `logistics.shipment-events`.
The payments route is shortened here: the full rename list is in
[examples/routes.yaml](examples/routes.yaml).

Field mapping comes from the Avro schema itself (same names, or `rename`), including nested
records, arrays, maps, enums, nullable unions, exact decimals, dates, times, UUIDs and timestamps. Anything that does not
fit goes to `graxa.dlq` unchanged with a reason such as `FIELD_MISSING`, `VALUE_INVALID` or
`SELECTOR_UNKNOWN`. The full reference with eight worked examples is in
[graxa-convert/CONFIG.md](graxa-convert/CONFIG.md#worked-examples).

## Quick start

Needs Docker and JDK 21 (only for the offline tools).

```bash
docker compose up -d --build   # Confluent Platform + example topics/schemas + graxa-convert + graxa-dlq
```

- Control Center: <http://localhost:9021>
- Gx DLQ Manager: <http://localhost:8080>

Then send the [example messages](examples/README.md) and watch them convert, or land in the DLQ:

```bash
examples/send.sh   # 14 shipment events and 9 payments, 9 of them deliberately broken
```

Converted records appear on the output topics (Control Center → Topics), the broken ones on
`graxa.dlq` with their reason, ready to browse and re-drive in the Gx DLQ Manager.

Offline, without any cluster (from `graxa-convert/`):

```bash
scripts/validate-routes.sh ../examples/routes.yaml --schemas ../examples/schemas
scripts/dry-run.sh ../examples/routes.yaml --schemas ../examples/schemas \
  --from payments.credit-transfers.xml --summary ../examples/payments
scripts/suggest-schema.sh --xsd ../examples/logistics/xsd/shipment-event.xsd --root ShipmentEvent \
  --wildcard-elements single --array-fields seal --unknown-fields capture:extras \
  --out /tmp/suggested ../examples/logistics/samples
```

## Connecting to your cluster

Both apps pass Kafka and Schema Registry client properties through **unchanged**, so every
mechanism the Apache Kafka and Confluent clients support works: SASL/PLAIN, SCRAM,
OAUTHBEARER (OAuth 2 / OIDC), mTLS, Kerberos, and Schema Registry basic auth, bearer
tokens (OAuth) or mTLS. Confluent Platform, Confluent Cloud and Apache Kafka alike.

| Source | Kafka | Schema Registry (graxa-convert only) |
|---|---|---|
| Properties file | `GRAXA_KAFKA_CONFIG_FILE=/etc/graxa/kafka.properties` | `GRAXA_SR_CONFIG_FILE=/etc/graxa/schema-registry.properties` |
| Environment (overrides the file) | `GRAXA_KAFKA_<PROPERTY>` | `GRAXA_SR_<PROPERTY>` |

Environment names map to property names by lower-casing and `_` → `.` (`__` → `_`,
`___` → `-`): `GRAXA_KAFKA_SASL_MECHANISM` → `sasl.mechanism`,
`GRAXA_SR_BEARER_AUTH_CLIENT_ID` → `bearer.auth.client.id`.
Keep secrets out of variables with Kafka config providers:

```properties
config.providers=file
config.providers.file.class=org.apache.kafka.common.config.provider.FileConfigProvider
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required \
  username="graxa" password="${file:/etc/graxa/secrets.properties:kafka.password}";
```

OAuth example (Kafka and Schema Registry):

```properties
# kafka.properties
bootstrap.servers=broker:9093
security.protocol=SASL_SSL
sasl.mechanism=OAUTHBEARER
sasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler
sasl.oauthbearer.token.endpoint.url=https://idp.example.com/oauth2/token
sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
  clientId="graxa-convert" clientSecret="${file:/etc/graxa/secrets.properties:client.secret}" scope="kafka";
# Confluent Cloud adds: extension_logicalCluster="lkc-..." extension_identityPoolId="pool-..."

# schema-registry.properties
schema.registry.url=https://schema-registry.example.com
bearer.auth.credentials.source=OAUTHBEARER
bearer.auth.issuer.endpoint.url=https://idp.example.com/oauth2/token
bearer.auth.client.id=graxa-convert
bearer.auth.client.secret=${file:/etc/graxa/secrets.properties:client.secret}
bearer.auth.scope=schema_registry
# Confluent Cloud adds: bearer.auth.logical.cluster=lsrc-... bearer.auth.identity.pool.id=pool-...
```

Kafka 4.x clients only fetch tokens from allowed URLs: add
`-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=https://idp.example.com/oauth2/token`
to `JAVA_OPTS`. More examples: [graxa-convert/README.md](graxa-convert/README.md#authentication).

People sign in to graxa-dlq through any OIDC provider (Keycloak, Entra ID, Okta, Google…)
via an authenticating proxy such as oauth2-proxy: see [graxa-dlq/README.md](graxa-dlq/README.md#authentication).
The app stores no passwords. Set `graxa-dlq.identity.logout-url` to show a **Sign out** button
([Sign out](graxa-dlq/README.md#sign-out)). The Docker Compose demo has no login and no Sign out:
it uses a fixed user, `local-tester`.

## Deploying

- **Docker Compose**: [`docker-compose.yml`](docker-compose.yml) (local test against Confluent Platform).
- **Kubernetes**: Kustomize base in [`deploy/k8s/graxa-convert`](deploy/k8s/graxa-convert). Runs
  under the restricted Pod Security profile and OpenShift `restricted-v2`.
- **Images**: `ghcr.io/ifnesi/graxa-convert` and `ghcr.io/ifnesi/graxa-dlq` (linux/amd64 and arm64),
  built by [CI](.github/workflows/ci.yml). Or build locally:
  `docker build -f graxa-convert/Dockerfile -t graxa-convert .`

## Repository layout

```text
graxa-common/    Kafka / Schema Registry client configuration shared by both apps
graxa-convert/   the converter (Kafka Streams) and its offline tools (scripts/)
graxa-dlq/       the Gx DLQ Manager (Spring Boot + Vaadin)
docs/            logo and favicon
examples/        realistic example messages, XSDs, Avro schemas and routes
deploy/          Kubernetes manifests
```

Build and test everything: `./gradlew test` (JDK 21).

## Roadmap

- graxa-dlq: roles from OIDC groups (viewer / re-driver), built-in OIDC login without a proxy,
  and a header profile for Kafka Connect dead-letter queues (`__connect.errors.*`).
- graxa-convert: a Kafka Connect converter built on the same engine.
- Helm chart.

## License

[Apache License 2.0](LICENSE).
