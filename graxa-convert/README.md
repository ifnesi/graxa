# graxa-convert · XML to Avro with Kafka Streams

graxa-convert reads XML from Kafka topics and writes Avro records, converted **by the
Avro schema** registered in Schema Registry. Each input record produces exactly one
Avro record on the selected topic, or the original XML on the dead-letter queue (DLQ)
with headers that say why. Routes, content-based splits, renames and the unknown-field
policy live in one YAML file; no code is needed for a new XML format.

| I want to… | Read |
|---|---|
| See what happens to a message | [What happens to a message](#what-happens-to-a-message) |
| Write routes | [Configuring routes](#configuring-routes), then [CONFIG.md](CONFIG.md) for every setting |
| Draft a schema and routes from XML samples or an XSD, without a cluster | [Offline tools](#offline-tools) |
| Understand a DLQ record | [Dead-letter queue](#dead-letter-queue), then [CONFIG.md · DLQ reasons](CONFIG.md#dlq-reasons) |
| Copy a complete, tested configuration | [WORKED-EXAMPLES.md](WORKED-EXAMPLES.md) |
| Connect to a secured cluster | [docs/connecting.md](../docs/connecting.md), then [Kafka permissions](#kafka-permissions) |
| Run, build or deploy it | [Running locally](#running-locally), [Building](#building), [Deploying](#deploying) |

[graxa-dlq](../graxa-dlq/README.md) browses the DLQ and re-drives fixed messages.

<a id="how-it-works"></a>

## What happens to a message

The transformation needs no joins, windows or state, so a plain Kafka Streams app
handles it: one container, no extra stream processing cluster.

```mermaid
flowchart TD
    in[/"XML record from the input topic"/] --> parse{"Valid UTF-8 XML?"}
    parse -- no --> malformed["DLQ · XML_MALFORMED"]
    parse -- yes --> route{"Direct route<br/>or select + cases?"}
    route -- direct --> dest["Destination topic<br/>and its schema"]
    route -- split --> sel{"Selector present<br/>and single?"}
    sel -- no --> selbad["DLQ · SELECTOR_MISSING<br/>or SELECTOR_REPEATED"]
    sel -- yes --> match{"First matching case<br/>(or default)?"}
    match -- none --> unknown["DLQ · SELECTOR_UNKNOWN"]
    match -- found --> dest
    dest --> convert{"Convert recordPath by the schema<br/>renames · types · defaults"}
    convert -- error --> convbad["DLQ · RECORD_PATH_NOT_FOUND, FIELD_MISSING,<br/>VALUE_INVALID or SHAPE_INVALID"]
    convert -- ok --> unused{"Unused XML values?"}
    unused -- "strict" --> strict["DLQ · UNKNOWN_FIELDS"]
    unused -- "none, drop or capture" --> key{"key from the XML?"}
    key -- "no (default)" --> size{"Fits the<br/>destination?"}
    key -- "yes, present once" --> size
    key -- "missing or repeated" --> keybad["DLQ · KEY_MISSING or KEY_REPEATED"]
    size -- no --> big["DLQ · OUTPUT_TOO_LARGE"]
    size -- yes --> avro[/"Avro record on the destination topic"/]
```

Routing runs before conversion. The first matching case wins, even if its conversion
fails. A data error sends the original key, XML and producer headers to the DLQ with
[diagnostic headers](#dead-letter-queue); each reason, its cause and its fix are in
[CONFIG.md · DLQ reasons](CONFIG.md#dlq-reasons). Setup failures (an invalid routes file, a
missing schema or topic) never reach the DLQ: the app stops and needs operator action
([other outcomes](CONFIG.md#other-outcomes)).

- At startup the app reads the routes file and, per destination, fetches the **latest schema
  of subject `<to>-value`** from Schema Registry. The app never registers schemas: keep them
  under version control and register them with your usual tooling. The app logs each subject,
  version and ID once per destination. With `auto.register.schemas=false` and
  `use.latest.version=false`, the serializer looks up the exact writer schema used for
  conversion. **Restart to adopt a new version**, even if only the schema changed. Keep the
  previous version registered during rollout.
- Failures log the source coordinates, the destination if known and the reason code at WARN.
  Exception messages may contain input details. JVM errors still propagate.
- **Exactly-once** (`processing.guarantee=exactly_once_v2`): each input message produces
  one committed output (or DLQ) message. Consumers must use `isolation.level=read_committed`.
- Stateless: no state stores, no internal topics. Restart the app to pick up a changed
  routes file (the Helm chart's `convert.routes` and the Kustomize base roll the pods when it
  changes; a ConfigMap you manage yourself needs its own restart).

<a id="routesyaml"></a>
<a id="routing"></a>

## Configuring routes

Choose a direct route or split an input by content. The [example routes](../examples/routes.yaml)
use both; the [tested examples](src/test/resources/routes-examples.yaml) show how several
routes can share an output topic. Every key is in [CONFIG.md · Route grammar](CONFIG.md#route-grammar).

### Direct route

Every message on `from` goes to the same `to` topic.

```yaml
applicationId: graxa-convert       # Kafka Streams application.id (also the consumer group)
dlqTopic: graxa.dlq
routes:
  - from: erp.orders-xml           # XML input
    to: erp.orders                 # Avro output; schema = subject erp.orders-value
    recordPath: /Order             # optional: <Envelope><Order>…</Order></Envelope>
    rename:                        # optional: avroField: xmlName
      orderId: OrderID
    unknown-fields: drop           # or capture:extras, or strict
```

<a id="multiple-destinations-for-one-input"></a>

### Split route

When the message decides which single destination to use, `select` reads one value and the
first matching case wins:

```yaml
routes:
  - from: logistics.shipment-events.xml
    select: /eventType                 # attribute or child element; '@root' for the root name
    cases:
      - prefix: TRANSPORT.DEPA.        # also equals, in: [..], matches: <RE2 regex>
        to: logistics.shipment-departures
        unknown-fields: capture:extras
      - equals: TRANSPORT.ARRI.ACT
        to: logistics.shipment-arrivals
        unknown-fields: capture:extras
      - default: true                  # optional, last
        to: logistics.shipment-events
        unknown-fields: capture:extras
```

Each case carries its own settings: there is no inheritance from the route. A failed
conversion goes to the DLQ without trying later cases, and a missing or repeated selector
goes to the DLQ even with a default. Details: [Matchers](CONFIG.md#matchers) and
[Paths and renames](CONFIG.md#paths-and-renames).

<a id="key-passthrough"></a>

### Kafka key

The output key is the input key, byte for byte, unless a route or case sets `key` to take it
from the XML, for example `key: /shipmentId`, or `key: [/carrier/scac, /shipmentId]` for
`NRSL:NRSL2612000481` ([Kafka key](CONFIG.md#kafka-key)).

### Mapping

Each Avro field takes the XML child element or attribute with the same name, or the one
named in `rename`. Supported: nested records, arrays, maps, enums, nullable unions, the
primitive types, and the logical types `decimal` (exact, never rounded), `date`,
`time-millis`/`-micros`, `uuid`, `timestamp-millis`/`-micros` and
`local-timestamp-millis`/`-micros`. Missing fields take their Avro default, or null when
nullable. Rules and errors per type: [XML to Avro types](CONFIG.md#xml-to-avro-types).
Send UTF-8 XML (a UTF-8 BOM is fine): other encodings go to the DLQ as `XML_MALFORMED` with
the original bytes kept.

To isolate or scale one route separately, run the same image a second time with its own
routes file and its own `applicationId`.

<a id="cli-workflow"></a>
<a id="offline-workflow"></a>

## Offline tools

Three tools run without Kafka or Schema Registry, using the same validation, routing and
conversion code as the app. A quick tour on the [examples](../examples/README.md), from
`graxa-convert/` with JDK 21 and Bash ([prerequisites and every option](CONFIG.md#offline-tools)):

**1. Suggest a schema** from sample files (or a live topic with `--topic`, or an XSD with
`--xsd`). It writes `<to>-value.avsc`, a route and `report.txt`:

```bash
work=$(mktemp -d)
scripts/suggest-schema.sh --from logistics.shipment-events.xml --to logistics.shipment-events \
  --timestamps --unknown-fields capture:extras --out "$work" ../examples/logistics/samples
head -3 "$work/report.txt"
```

```text
Samples: 10 (first-seen order, presence per message)
eventId 10/10 string (forced string) examples=["e7c1f0a2-5b8d-4e61-9a3f-0c2d7e4b9a11","1d0b7a35-90c4-4a7e-8f52-61e3c9b0d4f7","8f4a2c61-3e07-4b9d-b1a8-5d6f0e7c2b39"]
schemaVersion 10/10 string (forced string) examples=["1.2","1.0"]
```

**2. Validate** a complete routes file against its grammar, the route rules and the local
schemas:

```bash
cp "$work/routes.yaml" "$work/check.yaml"
printf '\napplicationId: shipment-check\ndlqTopic: xml-dead\n' >> "$work/check.yaml"
scripts/validate-routes.sh "$work/check.yaml" --schemas "$work"
scripts/validate-routes.sh ../examples/routes.yaml --schemas ../examples/schemas
```

```text
OK: 1 input route(s)
OK: 2 input route(s)
```

**3. Replay** XML files through the routes: each file's Avro record or DLQ reason, or a
summary:

```bash
scripts/dry-run.sh ../examples/routes.yaml --schemas ../examples/schemas \
  --from logistics.shipment-events.xml --summary ../examples/logistics/samples ../examples/logistics/invalid
```

```json
{"files":14,"destinations":{"logistics.shipment-arrivals":1,"logistics.shipment-departures":3,"logistics.shipment-events":6},"reasons":{"FIELD_MISSING":1,"SELECTOR_MISSING":1,"VALUE_INVALID":1,"XML_MALFORMED":1},"unknownFields":{"extensions.geofence.@dwellSeconds":1,"extensions.geofence.@zone":1,"extensions.temperature.@humidity":1}}
```

The full procedure for a new feed (review, policy, splits, envelopes, publishing the schema,
rollout) is [CONFIG.md · Writing or updating a config](CONFIG.md#writing-or-updating-a-config).

## Dead-letter queue

A message that can't be converted is written to `dlqTopic` **exactly as it arrived**: same
key (byte for byte, whatever its encoding), same XML value, same producer headers. The app
adds two groups of headers. Where the record came from uses the names of Kafka's share
group dead-letter queues (Queues for Kafka, `__dlq.errors.*`), so one DLQ tool can handle
both. graxa's own details go in `__dlq.graxa.errors.*`:

| Header | Example | Meaning |
|---|---|---|
| `__dlq.errors.topic` | `logistics.shipment-events.xml` | topic the message came from |
| `__dlq.errors.partition` | `0` | its partition |
| `__dlq.errors.offset` | `1532` | its offset: the exact source record |
| `__dlq.errors.group` | `graxa-convert` | consumer group that failed it: the `applicationId` |
| `__dlq.errors.delivery.count` | `1` | deliveries of this record before dead-lettering: always 1, a conversion failure is final. A re-drive writes a new record, so it is 1 again; the rounds are counted in `__dlq.graxa.redrive.count` |
| `__dlq.graxa.errors.target.topic` | `logistics.shipment-departures` | selected destination, omitted before selection |
| `__dlq.graxa.errors.reason` | `FIELD_MISSING` | stable failure code ([all reasons](CONFIG.md#dlq-reasons)) |
| `__dlq.graxa.errors.exception.class.name` | `io.graxa.convert.ConversionException` | error type |
| `__dlq.graxa.errors.exception.message` | `ShipmentEvent.shipmentId: missing (element/attribute 'shipmentId')` | what's wrong, with the field path (up to 1,024 UTF-8 bytes) |
| `__dlq.graxa.errors.exception.stacktrace` | `io.graxa.convert.Logical.convert(Logical.java:92)` … | where it failed, one frame per line (first 10 at most); for an unexpected error, the frames of the original error |
| `__dlq.graxa.errors.original.timestamp` | `1797322364123` | input record timestamp (epoch milliseconds) |
| `__dlq.graxa.errors.timestamp` | `2026-12-15T09:12:44.123Z` | when it failed (UTC) |

The app replaces the reserved `__dlq.errors.*` and `__dlq.graxa.errors.*` headers whenever
it writes a record to the DLQ again, but a replayed message that now converts **keeps** any
old error headers in its Avro output: remove them when you re-send a fixed message
(graxa-dlq does). The error headers share a 4,096-byte budget including names and room for
length fields. Raw invalid values in messages show at most 100 characters followed by an
ellipsis when shortened. The `__dlq.errors.group` header allows 512 bytes and the stack
trace uses the remaining budget.

The DLQ value is the original XML, so the topic has no schema: one DLQ for all routes,
told apart by `__dlq.errors.topic`. The DLQ record timestamp is the processing wall-clock
time at failure. Give the DLQ a longer retention than the data topics (for example
7 days) so failures can be looked at, and restrict who may read it: it holds raw input.

### Size limits

The app never shortens the XML or other producer headers. For inputs up to 1 MiB including
key and headers, the producer defaults to `max.request.size=1179648` bytes (128 KiB extra
for DLQ headers and framing). Set `GRAXA_PRODUCER_MAX_REQUEST_SIZE` in bytes to change it.

- **The DLQ topic's** `max.message.bytes` must be at least `max.request.size`. Startup reads
  it (DescribeConfigs) and stops if it is too small. Offline validation skips this check.
- **Each converted record** is checked against its destination before it is sent: the lower
  of `max.request.size` and the output topic's `max.message.bytes`, read at startup with
  DescribeConfigs. A record over the limit goes to the DLQ as `OUTPUT_TOO_LARGE` with the
  original XML. Without that permission the app logs a warning and uses
  `max.request.size`, so a record that fits that but not a lower topic limit fails the
  send and stops the app.
- **An input larger than** `max.request.size` cannot even be written to the DLQ: the app
  then stops rather than lose it, so raise the limit before allowing bigger inputs.

<a id="impact-on-dlq-manager"></a>

### Re-drive with graxa-dlq

Fix the cause first. [graxa-dlq](../graxa-dlq/README.md) lets you select committed DLQ
records and re-send their unchanged key and value to the input topic. It removes the old
error headers and sets `__dlq.graxa.redrive.*` headers to track lineage, including the first
producer's timestamp. These headers survive another failure and also reach the Avro
output on success. If the XML itself needs correcting, the producer must send a corrected
message. To enable re-drive, list the XML input topics in its `dlqs[].allowed-targets` and
give its principal Write on them.

## Connecting and settings

Kafka and Schema Registry settings come from `GRAXA_KAFKA_*` / `GRAXA_SR_*` variables or
properties files, passed to the clients unchanged: every mechanism they support works. Examples
for SASL/PLAIN, SCRAM, OAuth, mTLS and Confluent Cloud: [docs/connecting.md](../docs/connecting.md).

### Other settings

| Variable | Default | Meaning |
|---|---|---|
| `GRAXA_ROUTES_FILE` | `/config/routes.yaml` | The routes file |
| `GRAXA_PROCESSING_GUARANTEE` | `exactly_once_v2` | `at_least_once` for principals without transactional ACLs (local tests) |
| `GRAXA_PRODUCER_MAX_REQUEST_SIZE` | `1179648` | Producer limit in bytes; the DLQ topic's `max.message.bytes` must be at least this ([size limits](#size-limits)) |
| `GRAXA_REPLICATION_FACTOR` | `-1` (broker default) | Kafka Streams `replication.factor`; the app creates no internal topics today |
| `JAVA_OPTS` | | JVM options, e.g. memory or the OAuth allowed URLs |

<a id="kafka-permissions"></a>

### Kafka permissions

Create every input, output and DLQ topic before rollout. The app's principal needs, with
literal topic names (the `from` and `to` topics of the routes):

| Resource | Operations |
|---|---|
| Each input topic | Read, Describe |
| Each output topic and the DLQ | Write, Describe |
| The DLQ | DescribeConfigs (startup size check) |
| Each output topic | DescribeConfigs (recommended: its size limit; otherwise `max.request.size` is assumed) |
| Consumer group `<applicationId>` | Read |
| Transactional ID prefix `<applicationId>` | Write, Describe (`exactly_once_v2`) |
| Cluster | IdempotentWrite |

On Schema Registry it only reads the `<to>-value` subjects. Startup does not test input Read
or output Write access: a missing permission shows up when the first record flows.

## Running locally

The repository's [docker-compose.yml](../docker-compose.yml) starts a Kafka broker,
Schema Registry and Control Center, creates the example topics, registers the example
schemas and runs graxa-convert and graxa-dlq. To run graxa-convert from source against it:

```bash
docker compose up -d graxa-topics graxa-schemas   # from the repository root
graxa-convert/scripts/run-app.sh                  # example routes, localhost:9092 and :8081
```

`run-app.sh` sets `GRAXA_*` defaults for the local stack and runs the fat jar; override
any variable to point it at another cluster. Produce a sample and watch it arrive:

```bash
docker exec -i broker kafka-console-producer --bootstrap-server broker:29092 \
  --topic logistics.shipment-events.xml --property parse.key=true --property key.separator='|' \
  <<< "NRSU4471203|$(tr -d '\n' < examples/logistics/samples/01-vessel-departure-actual.xml)"
```

## Building

`./gradlew :graxa-convert:test` from the repository root runs the route, converter and
topology tests with a mock Schema Registry; no cluster is needed. `./gradlew
:graxa-convert:fatJar` builds `build/libs/graxa-convert.jar`, which keeps dependency
licences and notices under `META-INF/licenses/<dependency.jar>/`. The
[Dockerfile](Dockerfile) builds the image from the repository root:

```bash
docker build -f graxa-convert/Dockerfile -t graxa-convert:local .
```

The image runs as a non-root user with any UID and writes only to `/tmp`.

## Deploying

The [Helm chart](../charts/graxa/README.md) installs graxa-convert (and, if you want, the Gx
DLQ Manager) with your routes, client Secret, probes and restricted security settings:

```bash
helm upgrade --install graxa ../charts/graxa -n graxa --create-namespace \
  --set dlq.enabled=false --set convert.client.existingSecret=graxa-convert-client \
  --set-file convert.routes=my-routes.yaml
```

Without Helm, [`../deploy/k8s/graxa-convert`](../deploy/k8s/graxa-convert) is a Kustomize base: a
Deployment and the routes ConfigMap (hashed, so a routes change rolls the pods). Use it from
an overlay that sets the namespace, the image (by digest in production) and your own
`routes.yaml`, and create Secret `graxa-convert-client` with `kafka.properties` and
`schema-registry.properties` from your secret manager ([secret.example.yaml](../deploy/k8s/graxa-convert/secret.example.yaml)
shows the shape). Then:

1. Create the topics, the [ACLs](#kafka-permissions) and register the schemas.
2. `kubectl apply -k <your overlay>` (or point Argo CD / Flux at it).
3. Check the logs: one `subject … version … id …` line per destination, then
   `state REBALANCING → RUNNING`.

### Health checks

The startup, readiness and liveness probes read `/tmp/graxa-state`, updated on each Kafka
Streams state change. Only `RUNNING` and `REBALANCING` pass. Allow a few minutes at startup
for schema lookups, the DLQ check and Streams initialization.

## Files

```
graxa-convert/
  README.md             this file
  CONFIG.md             configuration reference: grammar, types, DLQ reasons, startup errors, tools
  WORKED-EXAMPLES.md    eight complete configurations, run by the tests
  routes.schema.json    YAML grammar for editors, startup and offline tools
  Dockerfile            multi-stage build: tests, fat jar, JRE runtime
  scripts/              run-app.sh (local run), suggest-schema.sh, validate-routes.sh, dry-run.sh
  src/main/java/io/graxa/convert/
                        App (topology), Routes (config), Routing (cases), XmlToAvro (converter),
                        DeadLetter (DLQ headers), SuggestSchema (+ SchemaInference, XsdModel),
                        ValidateRoutes, DryRun
  src/test/             unit, topology and end-to-end tests over ../examples
../examples/            realistic routes, schemas, XSDs and samples (logistics, payments)
../deploy/k8s/graxa-convert/   Kustomize base
```
