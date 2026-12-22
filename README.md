# <img src="docs/favicon.png" alt="" width="56" align="center"> Graxa

## What it is

XML to Avro or JSON on Kafka:
- a Kafka Streams converter
- a Kafka Connect SMT typed by your XSD

Dead-letter queues in Kafka's standard formats, browsed and re-driven from the Gx DLQ Manager's web UI and command line:
- Queues for Kafka (KIP-1191)
- Kafka Streams (KIP-1034)
- Kafka Connect (KIP-298)

## Components

Graxa has three components that work together or on their own:

| Component | What it does |
|---|---|
| [**graxa-convert**](graxa-convert/README.md) | A stateless Kafka Streams app. Reads XML from input topics and writes Avro to output topics, using the latest schema of each output subject as the contract. Routes by message content (first match wins), runs exactly-once, and sends anything it cannot convert to Kafka Streams' own DLQ (KIP-1034): a copy of the input record with `__streams.errors.*` headers naming its source, and the error in `__streams.errors.message`, a stable reason code then the field path, when known. Includes offline tools to suggest a schema from samples or an XSD, validate routes and dry-run samples. |
| [**graxa-smt**](graxa-smt/README.md) | A Kafka Connect transform (SMT) with the same conversion core: XML to a `Struct` typed by an XSD, or to schemaless JSON, inside any source or sink connector. Failures follow Connect's `errors.*` settings; on a sink with a dead letter queue topic and its context headers enabled, they land in Connect's DLQ, which graxa-dlq also browses and re-drives. |
| [**graxa-dlq**](graxa-dlq/README.md) | **Gx DLQ Manager**: a web app and a command line (`graxa-dlq.sh`) to browse dead-letter topics, filter by status, writer, reason, source and time, archive messages and re-drive the original bytes to approved topics, with an audit trail of who did what. Reads each record's writer from its headers, in one topic or several, including any other DLQ that names the source topic, partition and offset in headers. |

No new schema language and no code per message type: you write the Avro schema (or let
[`suggest-schema`](#offline-tools-from-xml-to-a-schema-and-routes) draft it from your XML
samples or XSD), register it, and add a few lines to [`routes.yaml`](examples/routes.yaml).

![Graxa overview. graxa-convert, a Kafka Streams app, turns XML from input topics into Avro using Schema Registry and sends failures to the graxa.dlq topic. graxa-smt is an SMT that runs inside any Kafka Connect source or sink connector; sink failures can go to a Connect DLQ topic, source failures are skipped. graxa-dlq, a web app, browses both DLQs, re-drives records to the input topics and audits every action in graxa.dlq-audit](docs/architecture.svg)

The Gx DLQ Manager in the [demo](#quick-start): a failed record found, inspected, re-driven and audited (113 s):

![Gx DLQ Manager demo: XML arrives on logistics.shipment-events.xml; graxa-convert, a Kafka Streams app, writes Avro; a record it cannot convert lands in graxa.dlq as headers naming the input record and the reason; the Gx DLQ Manager filters by reason and source, opens the record (error, the original XML read from its input topic, headers) and re-drives it; the original is back on the XML topic, fails again and lands as a new DLQ record, the first one shows Re-drives 1, History shows the latest action per DLQ record, and the graxa.dlq-audit topic records each one](docs/graxa-dlq-demo.gif)

## Documentation

| I want to… | Read |
|---|---|
| Try it on my laptop | [Quick start](#quick-start), then [examples/README.md](examples/README.md) |
| Understand the converter: message flow, DLQ headers, size limits, running and deploying it | [graxa-convert/README.md](graxa-convert/README.md) |
| Write or change `routes.yaml`: every setting, how XML maps to Avro | [graxa-convert/CONFIG.md](graxa-convert/CONFIG.md) ([route grammar](graxa-convert/CONFIG.md#route-grammar)) |
| Copy a complete, tested configuration | [graxa-convert/WORKED-EXAMPLES.md](graxa-convert/WORKED-EXAMPLES.md) |
| Draft an Avro schema and routes from XML samples, a live topic or an XSD | [Offline tools](#offline-tools-from-xml-to-a-schema-and-routes) below, then [CONFIG.md · Offline tools](graxa-convert/CONFIG.md#offline-tools) |
| Know why a message landed in the DLQ and what to change | [CONFIG.md · DLQ reasons](graxa-convert/CONFIG.md#dlq-reasons) |
| Convert XML inside a Kafka Connect connector (source or sink) | [graxa-smt/README.md](graxa-smt/README.md) |
| Browse, re-drive, archive and audit DLQ messages | [graxa-dlq/README.md](graxa-dlq/README.md) |
| Do the same from a shell, a script or CI | [graxa-dlq README · Command line](graxa-dlq/README.md#command-line) |
| Re-drive a share group's (Queues for Kafka) dead-letter queue | [graxa-dlq README · Share group DLQs](graxa-dlq/README.md#share-group-dlqs-queues-for-kafka); demo: [queues-for-kafka/README.md](queues-for-kafka/README.md) |
| Sign people in and out of the Gx DLQ Manager (OIDC via a login proxy) | [graxa-dlq README · Authentication](graxa-dlq/README.md#authentication) |
| Upgrade from 0.2 | [graxa-dlq README · Upgrading from 0.2](graxa-dlq/README.md#upgrading-from-02) |
| Connect either app to a secured Kafka, and graxa-convert to Schema Registry | [docs/connecting.md](docs/connecting.md) |
| Install on Kubernetes or OpenShift with Helm (login proxy, Ingress or Route included) | [charts/graxa/README.md](charts/graxa/README.md) |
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

Against the example messages, this two-case route sends 3 departures to
`logistics.shipment-departures` and the other 7 events to `logistics.shipment-events`. The full
[examples/routes.yaml](examples/routes.yaml) also has a case for actual arrivals, so it sends
1 to `logistics.shipment-arrivals` and 6 to `logistics.shipment-events`.
The payments route is shortened here: the full rename list is in
[examples/routes.yaml](examples/routes.yaml).

Field mapping comes from the Avro schema itself (same names, or `rename`), including nested
records, arrays, maps, enums, nullable unions, exact decimals, dates, times, UUIDs and timestamps. Anything that does not
fit goes to `graxa.dlq` (a copy of the input, through Kafka Streams' own DLQ) with a reason such as `FIELD_MISSING`, `VALUE_INVALID` or
`SELECTOR_UNKNOWN`. Every setting is in [graxa-convert/CONFIG.md](graxa-convert/CONFIG.md),
and eight tested configurations are in [WORKED-EXAMPLES.md](graxa-convert/WORKED-EXAMPLES.md).

## Quick start

Needs Docker and JDK 21 (only for the offline tools).

```bash
docker compose up -d --build   # Confluent Platform, example topics/schemas, graxa-convert, graxa-dlq, Connect
```

- Control Center: <http://localhost:9021>
- Gx DLQ Manager: <http://localhost:8080>
- Shipment events delivered by Kafka Connect: <http://localhost:8090>

The demo publishes its ports on `127.0.0.1` (IPv4 loopback) for local use only.

![The Docker Compose demo: graxa-feeder sends the example XML every 3 seconds to two XML Kafka topics and to two SpoolDir folders. graxa-convert, a Kafka Streams app, converts the XML topics to Avro topics. A Kafka Connect worker runs three connectors, each with the graxa-smt SMT: the http-logistics sink connector delivers JSON to the shipment events page, and the files-logistics and files-payments source connectors write converted topics. Failures go to the graxa.dlq and connect.dlq topics, which the Gx DLQ Manager web app browses and re-drives](docs/demo.svg)

The [example XML](examples/README.md) then flows in continuously, one message every 3 seconds per
feed, valid and deliberately broken alike, through both ways of converting it:

| Path | Reads | Writes | Broken messages |
|---|---|---|---|
| **graxa-convert** (Kafka Streams) | `logistics.shipment-events.xml`, `payments.credit-transfers.xml` | Avro on `logistics.shipment-events`, `logistics.shipment-departures`, `logistics.shipment-arrivals`, `payments.credit-transfers` | `graxa.dlq` |
| **graxa-smt** in Kafka Connect, sources | the same example files, through SpoolDir | Avro on `connect.logistics.shipment-events` (typed by the XSD), JSON on `connect.payments.credit-transfers` (no XSD) | skipped and logged (`docker logs connect`) |
| **graxa-smt** in Kafka Connect, HTTP Sink | `logistics.shipment-events.xml` | JSON to <http://localhost:8090> | `connect.dlq` |

Watch the topics in Control Center; browse and re-drive both DLQs in the Gx DLQ Manager. Pause the flow
with `docker compose stop graxa-feeder` (`FEED_INTERVAL=1 docker compose up -d` changes the pace, in seconds); start
from scratch with `docker compose down -v`, then `docker compose up -d --build`.

**Queues for Kafka demo.** [queues-for-kafka/](queues-for-kafka/README.md) is a separate stack: a
waiter and chefs on a Kafka share group, whose rejected orders land in the group's dead-letter
queue, browsed and re-driven in the Gx DLQ Manager.

## Offline tools: from XML to a schema and routes

You do not have to write the Avro schema by hand. Three command-line tools in
[`graxa-convert/scripts/`](graxa-convert/scripts) run on your laptop, without Kafka or
Schema Registry, using the same parsing, routing and conversion code as the app (JDK 21;
each one builds the jar first and accepts `--help`):

| Tool | What it does |
|---|---|
| `suggest-schema.sh` | **Infers an Avro schema** (`<to>-value.avsc`), a matching route and a report from XML samples (files, or a live topic with `--topic`), or from an **XSD**, where types, arrays and optionality come from the XSD and samples only fill its wildcards. Optionally writes a Confluent for Kubernetes `Schema` manifest (`--cfk`). |
| `validate-routes.sh` | Checks a routes file against its grammar, the route rules and the local schemas. |
| `dry-run.sh` | Replays XML files through the routes: the Avro record each would become, or its DLQ reason. |

![Offline workflow: the suggest-schema CLI tool drafts a schema and routes from XML samples, a live topic or an XSD; review them, check them with the validate-routes and dry-run CLI tools, then register the schema and deploy the routes](docs/offline-workflow.svg)

From `graxa-convert/`, a schema from samples (`--timestamps` turns ISO-8601 values into
timestamp and date types):

```bash
scripts/suggest-schema.sh --from logistics.shipment-events.xml --to logistics.shipment-events \
  --timestamps --unknown-fields capture:extras --out /tmp/shipments ../examples/logistics/samples
```

It writes `logistics.shipment-events-value.avsc`, `report.txt` (every field, how often it
appeared, example values) and a ready route:

```yaml
routes:
- from: "logistics.shipment-events.xml"
  select: "@root"
  cases:
  - equals: "ShipmentEvent"
    to: "logistics.shipment-events"
    rename:
      referenceText: "#text"
      grossWeightText: "#text"
      handlingInstructions: "handling-instructions"
    unknown-fields: "capture:extras"
    empty-as-null: false
```

The renames are found for you: `referenceText` is the text of
`<reference type="BOL">NRSL224518873</reference>`, and `handling-instructions` is not a valid
Avro name.

Then `validate-routes.sh` and `dry-run.sh` check the routes and replay
samples before anything touches a cluster. A quick tour of all three:
[graxa-convert README · Offline tools](graxa-convert/README.md#offline-tools); every option:
[CONFIG.md · Offline tools](graxa-convert/CONFIG.md#offline-tools).

## Connecting to your cluster

Both apps pass your Kafka client properties (and graxa-convert its Schema Registry properties)
to the clients, applying their own processing settings, so every authentication mechanism the
clients support works, on Confluent Platform, Confluent Cloud or Apache Kafka.
Settings, secrets and examples for each mechanism: [docs/connecting.md](docs/connecting.md).

People sign in to graxa-dlq through any OIDC provider (Keycloak, Entra ID, Okta, Google…)
via an authenticating proxy such as oauth2-proxy, and the app stores no passwords:
see [graxa-dlq/README.md](graxa-dlq/README.md#authentication). The Docker Compose demo has
no login: it uses a fixed user, `local-tester`.

## Deploying

- **Helm** (Kubernetes and OpenShift): [`charts/graxa`](charts/graxa/README.md) installs
  graxa-convert, the Gx DLQ Manager or both, with the login proxy sidecar (oauth2-proxy for any
  OIDC provider, or the OpenShift OAuth proxy), Ingress or Route, and an optional NetworkPolicy.
  Runs under the restricted Pod Security profile and OpenShift `restricted-v2`.

  ```bash
  helm upgrade --install graxa charts/graxa -n graxa --create-namespace \
    -f charts/graxa/examples/oidc-ingress.yaml --set-file convert.routes=my-routes.yaml
  ```

- **Command line**: `graxa-dlq.sh` lists DLQ messages and History, re-drives, archives and
  unarchives from a shell or a CI job, with the Gx DLQ Manager's own code and your Kafka
  credentials. It is `graxa-dlq/scripts/graxa-dlq.sh` here (JDK 21), and on `PATH` in the
  `graxa-dlq` image. See [graxa-dlq README · Command line](graxa-dlq/README.md#command-line).
- **Kustomize**: a plain base for graxa-convert in [`deploy/k8s/graxa-convert`](deploy/k8s/graxa-convert).
- **Docker Compose**: [`docker-compose.yml`](docker-compose.yml) (local test against Confluent Platform).
- **Images**: `ghcr.io/ifnesi/graxa-convert` and `ghcr.io/ifnesi/graxa-dlq` (linux/amd64 and arm64),
  built by [CI](.github/workflows/ci.yml). Or build locally:
  `docker build -f graxa-convert/Dockerfile -t graxa-convert .`
- **graxa-smt** has no image: it runs inside your Kafka Connect workers, so it ships as a plugin
  zip (with `SHA256SUMS`) on each [GitHub release](https://github.com/ifnesi/graxa/releases). See
  [graxa-smt/README.md](graxa-smt/README.md#install).
- **Releases**: [GitHub releases](https://github.com/ifnesi/graxa/releases). Starting with v0.2.0, one
  version for all three packages, and each release has the notes (new, changed, breaking,
  known issues, also in the annotated tag), the image digests, the graxa-smt plugin zip, a source
  archive and their `SHA256SUMS`.

## Repository layout

```text
graxa-common/    Kafka / Schema Registry client configuration shared by both apps
graxa-convert/   the converter (Kafka Streams) and its offline tools (scripts/)
graxa-dlq/       the Gx DLQ Manager (Spring Boot + Vaadin)
graxa-smt/       the Kafka Connect transform (SMT) and its plugin zip
charts/graxa/    Helm chart for both apps
docs/            connecting.md (client settings for both apps), logo, favicon, diagrams, demo GIFs
examples/        realistic example messages, XSDs, Avro schemas and routes; connect/ for the Connect demo
deploy/          Kustomize base for graxa-convert
queues-for-kafka/ the Queues for Kafka demo (share group DLQ and the Gx DLQ Manager), its own compose
```

Build and run the unit tests: `./gradlew test` (JDK 21). `./gradlew check` also runs graxa-smt's
Schema Registry tests, and `-PbrokerTest=true` the broker tests (graxa-convert's DLQ under exactly-once and an oversized
DLQ record; the DLQ Manager's share groups, shared transactional ID, timestamp-tolerance, and
graxa-convert's real jar with its DLQ), all
against the Compose broker and Schema Registry (`docker compose up -d broker schema-registry`).
The share group test finalizes `share.version=2` on that broker.

## Roadmap

- graxa-dlq: roles from OIDC groups (viewer / re-driver) and built-in OIDC login without a proxy.
- graxa-dlq: a caching layer for the web app and the command line.

## License

[Apache License 2.0](LICENSE).
