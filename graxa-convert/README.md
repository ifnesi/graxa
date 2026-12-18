# graxa-convert · XML to Avro with Kafka Streams

graxa-convert reads XML from Kafka topics and writes Avro records, converted **by the
Avro schema** registered in Schema Registry. Each input record produces exactly one
Avro record on the selected topic, or the original XML on the dead-letter queue (DLQ)
with headers that say why. Routes, content-based splits, renames and the unknown-field
policy live in one YAML file; no code is needed for a new XML format.

**Start here:** the [offline workflow](#offline-workflow) runs on the
[examples](../examples/README.md) without a cluster. For field definitions,
[worked examples](CONFIG.md#worked-examples) and [DLQ fixes](CONFIG.md#from-dlq-reason-to-config-change),
see [CONFIG.md](CONFIG.md). Editors can validate routes files with [routes.schema.json](routes.schema.json).
[graxa-dlq](../graxa-dlq/README.md) browses the DLQ and re-drives fixed messages.

## What happens to a message

<a id="how-it-works"></a>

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
    key -- "no (default)" --> avro[/"Avro record on the destination topic<br/>key = input key"/]
    key -- "yes, present once" --> keyed[/"Avro record on the destination topic<br/>key = XML value(s)"/]
    key -- "missing or repeated" --> keybad["DLQ · KEY_MISSING or KEY_REPEATED"]
```

Routing runs before conversion. The first matching case wins, even if its conversion
fails. A data error sends the original key, XML and producer headers to the DLQ
with [diagnostic headers](#dead-letter-queue). Setup failures need operator action.

| Outcome | When | Example |
|---|---|---|
| Avro output | The selected writer schema accepts the record | `eventId="007"` becomes the string `"007"` |
| DLQ · `XML_MALFORMED` | Null value, invalid XML, invalid UTF-8, a non-UTF-8 declaration or nesting deeper than 200 elements | Unclosed `<ShipmentEvent>` |
| DLQ · `SELECTOR_MISSING` | The selector is absent or blank, even with a default | `<ShipmentEvent/>` with `select: /eventType` |
| DLQ · `SELECTOR_REPEATED` | The selector or its parent repeats | Two `<eventType>` children |
| DLQ · `SELECTOR_UNKNOWN` | No case matches and no default exists | Only departure cases for `eventType="SHIPMENT.DLVD.ACT"` |
| DLQ · `RECORD_PATH_NOT_FOUND` | The selected record is absent | `/events/ShipmentEvent/0` under `<Batch><events/></Batch>` |
| DLQ · `FIELD_MISSING` | A required field has no value or default | Missing required `occurredAt` |
| DLQ · `VALUE_INVALID` | A scalar cannot be converted | `occurredAt="yesterday"` for a timestamp |
| DLQ · `SHAPE_INVALID` | XML structure conflicts with the schema or selector | `<reference>left<b/>right</reference>` splits the text |
| DLQ · `KEY_MISSING` | A [`key`](#kafka-key) value from the XML is absent or blank | `key: /shipmentId` with no shipmentId |
| DLQ · `KEY_REPEATED` | A `key` value or its parent repeats | Two `<carrier>` elements for `key: /carrier/scac` |
| DLQ · `UNKNOWN_FIELDS` | Strict mode finds unused values | An extra `extensions.vessel.@callSign` |
| DLQ · `OUTPUT_TOO_LARGE` | The Avro record is larger than its destination accepts | A capture route on a deep, wide XML |
| Startup stops | The config cannot define a valid topology | Duplicate input, invalid regex or no routes |
| Startup stops | The app cannot prepare a writer | Missing `logistics.shipment-events-value` subject or unsupported logical type |
| Processing blocked or app shuts down | A topic is missing or access fails. Startup checks the DLQ size limit. Input and output availability can still change at runtime. | A missing input prevents consumption. Writes to a missing output or DLQ can exhaust retries. |

- At startup the app reads the routes file and, per destination, fetches the **latest schema
  of subject `<to>-value`** from Schema Registry. The app never registers schemas: keep them
  under version control and register them with your usual tooling. The app logs each subject, version and ID once per destination.
  With `auto.register.schemas=false` and `use.latest.version=false`, the serializer looks
  up the exact writer schema used for conversion. **Restart to adopt a new version**,
  even if only the schema changed. Keep the previous version registered during rollout.
- Parser failures including undeclared entities produce `XML_MALFORMED`.
  Other unexpected per-record conversion exceptions produce `VALUE_INVALID`
  with the exception class and message. These failures also log the original
  stack trace at WARN. JVM errors still propagate.
  Warnings log the source coordinates,
  destination if known and reason code. Exception messages may contain input details.
- **Exactly-once** (`processing.guarantee=exactly_once_v2`): each input message produces
  one committed output (or DLQ) message. Consumers must use `isolation.level=read_committed`.
- Stateless: no state stores, no internal topics. Restart the app to pick up a changed
  routes file (the Kubernetes example rolls the Deployment by hashing the ConfigMap name).

<a id="routesyaml"></a>
<a id="routing"></a>

## Configuring routes

Choose a direct route or split an input by content. The [example routes](../examples/routes.yaml)
use both; the [tested examples](src/test/resources/routes-examples.yaml) show how several
routes can share an output topic.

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
```

<a id="multiple-destinations-for-one-input"></a>

### Split route

Use this alternative when the message determines which single destination to use.

```yaml
routes:
  - from: logistics.shipment-events.xml
    select: /eventType
    cases:
      - prefix: TRANSPORT.DEPA.
        to: logistics.shipment-departures
        unknown-fields: capture:extras
      - equals: TRANSPORT.ARRI.ACT
        to: logistics.shipment-arrivals
        unknown-fields: capture:extras
      - default: true
        to: logistics.shipment-events
        unknown-fields: capture:extras
```

One stream reads the input and parses each document once. Both pointers start at the
contents of the root element. The app trims selector text for matching only. Stored strings
keep their spaces. It evaluates cases in file order. **First match wins.** Only the chosen
case's destination, record path, schema and conversion options apply. A failed conversion
goes to the DLQ without trying later cases. A message cannot supply a topic name or
trigger fan-out.

`select: /eventType` reads either `<ShipmentEvent eventType="TRANSPORT.DEPA.ACT"/>` or
`<ShipmentEvent><eventType>TRANSPORT.DEPA.ACT</eventType></ShipmentEvent>`. Attributes and
child elements are both properties. If both supply the same name, the selector is repeated.
The same applies to repeated parents, even when all the values are identical. Use
`select: '@root'` (quoted) for the root element's local name, and a deeper pointer such as
`select: /AppHdr/MsgDefIdr` for a value inside an envelope header. Namespace prefixes and
URIs do not distinguish names.

Repeat conversion options inside each case: there is no inheritance from the route.

### Matchers

Each case has exactly one matcher. Comparisons are case-sensitive by default.

| Matcher | When it selects the case |
|---|---|
| `equals: TRANSPORT.ARRI.ACT` | The whole value equals `TRANSPORT.ARRI.ACT`. |
| `prefix: TRANSPORT.DEPA.` | Matches `TRANSPORT.DEPA.ACT`, `TRANSPORT.DEPA.EST` and so on. |
| `in: [EQUIPMENT.LOAD.ACT, EQUIPMENT.DISC.ACT]` | The value equals any member of the nonempty list. |
| `matches: 'EQUIPMENT\.(LOAD\|DISC)\.(ACT\|EST)'` | An RE2 regular expression matches the whole value. |
| `default: true` | A valid selector matched no earlier case. This optional case must be last. |

Without a default, an unmatched value produces `SELECTOR_UNKNOWN`. A missing,
blank or repeated selector still produces `SELECTOR_MISSING` or `SELECTOR_REPEATED`,
even with a default. The `unknown-fields` setting controls unused XML content
after selection.

RE2/J matches the entire trimmed selector using [RE2 syntax](https://github.com/google/re2/wiki/Syntax).
Startup and ValidateRoutes reject lookaround and backreferences.
RE2/J runs in linear time without backtracking. Prefer literal matchers for readability.
Regexes compile at startup. Startup warns when earlier literal matchers fully cover a
later value, list or prefix. It also recognizes simple literal regexes and fixed prefixes,
but does not analyze arbitrary regex overlap. Warning indexes start at zero.

### Mapping

Each XML message is converted **by the schema**: every Avro field takes the XML child
element or attribute with the same name. Supported: nested records, arrays (repeated
elements; a single element becomes a one-item array), maps, enums, nullable unions,
and string/int/long/float/double/boolean/bytes parsed from the element text. Missing
fields take their Avro default, or `null` when nullable. Plain bytes use UTF-8 text.
Numeric fields accept decimal syntax only. Floating-point fields allow an
exponent and reject non-finite results, hex and Java suffixes with `VALUE_INVALID`.
Maps require an object with named entries. An empty `<labels/>` gives an empty map,
including for a nullable map. Scalar text, text next to attributes (`<labels a="x">text</labels>`) and repeated map
containers are rejected. For a scalar field, only the element's own text is used: child
elements inside it are ignored, and text split by child elements
(`<d>left<b/>right</d>`) is rejected (mixed content is not supported).
Startup rejects non-record roots and fixed types. Supported logical types, also inside
collections or unions: `decimal` on `bytes` (exact: more decimals than the scale go to the DLQ,
never rounded), `date` and `time-millis` on `int`, `time-micros` on `long`, `uuid` on `string`,
`timestamp-millis`/`-micros` (needs Z or an offset) and `local-timestamp-millis`/`-micros`
(no offset) on `long`. Any other logical type stops startup. Details per type:
[XML to Avro types](CONFIG.md#xml-to-avro-types).

- [Envelope](CONFIG.md#4-envelope-renamed-attribute-and-timestamp) · `recordPath: /events/ShipmentEvent/0`
  selects the first repeated event. `rename: {carrierScac: carrier-scac}` reads
  `carrier-scac="NRSL"`. A timestamp schema converts `2026-12-16T16:00:00+01:00` to `2026-12-16T15:00:00Z`.

#### Timestamps

Use `{"type":"long","logicalType":"timestamp-millis"}` or `timestamp-micros`
to convert ISO-8601 values with a required UTC designator or offset. For example,
`2026-12-16T15:27:16.650Z` and `2026-12-16T16:27:16.650+01:00` both represent
`1797434836650` milliseconds since the Unix epoch. Finer fractional digits are
discarded. Invalid or out-of-range timestamps produce `VALUE_INVALID` with the field
path. Plain `long` fields still expect integers.

#### Element text and attributes

For a scalar, `<name lang="en"/>` supplies empty text before `empty-as-null`
applies. Ordinary attributes still count for strict checks and capture.
XML Schema instance attributes are metadata. `xsi:nil="false"` and `xsi:nil="0"` leave the value unchanged.
Either `xsi:nil="true"` or `xsi:nil="1"`
sets a nullable field to null. Selecting only the text with `recordPath: '/'`
excludes the parent attributes from unknown-field checks.

For [text and attributes](CONFIG.md#5-element-text-with-attributes) like `<reference type="BOL">NRSL224518873</reference>`, define `reference` as an Avro record
with fields `type` and `referenceText`. Set `rename: {referenceText: "#text"}` on the route or case.
Quote `"#text"` in YAML because `#` starts a comment. The converter reads `type`
from the attribute and `referenceText` from the element's own text. The rename applies to
every field named `referenceText` in the schema. Use a scalar type, nullable if text can
be absent. Text split by child elements still raises `SHAPE_INVALID`.

#### Empty values

Set `empty-as-null: false` on a direct route or individual case to parse empty
values normally. For a nullable string, `flag=""` and `<flag/>` then produce
`""`. A missing flag still uses its default or null. An empty nullable number
or timestamp will fail with `VALUE_INVALID` if no union branch accepts it.

The default (`true`) maps empty values to null in nullable fields, except maps,
which keep their empty-map behavior. Neither setting trims whitespace from strings
or changes unknown field values in a capture map.

#### Unknown XML fields

Set `unknown-fields` on a direct route or inside each case. The setting applies to values
inside the selected `recordPath` after schema conversion succeeds. Selector use alone
does not consume a value. Conversion errors still go to the DLQ in every mode.

| YAML option | Result |
|---|---|
| `unknown-fields: drop` (default) | Ignore unused values. Log once per input at startup and log the dropped path count per message at debug level. |
| `unknown-fields: capture:extras` | Store unused values in the root Avro field `extras`. Substitute your field name after `capture:` without a space. |
| `unknown-fields: strict` | Send the original message to the DLQ with reason `UNKNOWN_FIELDS` and the unused paths. |

Capture requires a root field of type `{"type":"map","values":"string"}` or
a union of that map and null in either order. Use `{}` for a map-first default
or `null` for a null-first default.
The field is reserved for the converter. It receives an empty map if everything was
consumed. An XML attribute named `extras` still appears as `@extras` if unused.

Paths start at the selected record, omit its name and use local XML names only.
Separate levels with dots and escape a literal dot as `\.`. Always prefix attributes
with `@`, for example `extensions.vessel.@imo`. An element's own text uses the element path
(`reference`), separate from its attributes (`reference.@type`).
Root text uses `#text`. Repeated siblings with the same local name get zero-based
indexes in document order, such as `extensions.seal[0].@number` and `extensions.seal[1].@number`.
A single sibling has no index. Attributes sharing a local name across namespaces
are indexed separately in parser order.

Capture keeps parsed strings, including empty attributes and empty leaf elements.
For unused mixed content, concatenate direct text segments in order, ignoring
whitespace-only indentation around children. Containers without text contribute
only their attributes and descendants. The converter sorts map keys and strict
paths lexicographically (Avro readers may reorder maps). Strict messages list
whole paths without values and end with `… and N more` if truncated to 1,024 UTF-8 bytes.

### Input encoding

Send UTF-8 XML, optionally with a UTF-8 BOM. Invalid UTF-8 bytes or an XML
declaration naming a different encoding produce `XML_MALFORMED` with an
encoding-specific message. The DLQ retains the original value bytes, including
invalid sequences. Correct the encoding before replay.

<a id="key-passthrough"></a>

### Kafka key

By default the input record's string key goes to the output unchanged: with Kafka key
`007` and XML `<ShipmentEvent eventId="008"/>`, the output key stays `007`.

Set `key` on a direct route or a case to take the key from the XML instead, for example
to key shipment events by shipment so every event of one shipment lands in the same
partition of the output topic:

```yaml
routes:
  - from: logistics.shipment-events.xml
    to: logistics.shipment-events
    key: /shipmentId                       # one value
  - from: carrier-feed.xml
    to: carrier-events
    key: [/carrier/scac, /shipmentId]      # several values, joined
    key-separator: "|"                     # default ":" → MAEU|SHP-2026-0042
```

| `key` | Output key |
|---|---|
| omitted or `input` | the input key, unchanged (null stays null) |
| a JSON Pointer | one XML value: an attribute or an element's own text, trimmed |
| a list of pointers | the values joined with `key-separator` (default `:`) |

Pointers start at the root element's contents, like `select`, so they can reach an
envelope outside `recordPath`, and they name attributes and child elements the same
way (`/carrier/scac` reads `<carrier scac="…"/>` or `<carrier><scac>…</scac></carrier>`).
A key value is not consumed: it still counts as unknown if the schema has no field for it.
The key is computed after a successful conversion. A missing or blank value gives
`KEY_MISSING`, a repeated one `KEY_REPEATED`, and an element with children `SHAPE_INVALID`.

The DLQ always keeps the **input** key, so a re-drive sends exactly what the producer
sent. Keys are written as strings. Ordering per output key is guaranteed only for
records that came from the same input partition: if the producer's key and the XML key
disagree, two input partitions can interleave events of one output key.

### Startup checks

- Startup and ValidateRoutes check raw YAML types against the bundled
  [JSON Schema](routes.schema.json). Quote numeric topic names (`from: '123'`).
  Use booleans for `empty-as-null` or omit the key to use its default.
- Input, destination (including each case) and DLQ topic names must contain
  1–249 ASCII letters, digits, dots, underscores or hyphens. Kafka reserves
  `.` and `..`. These name checks run before schema lookup.
- Supply nonblank `applicationId`, `dlqTopic`, `from` and `to`. Configure at least one
  route. Each input occurs once. Inputs, outputs and the DLQ must be disjoint, so
  chains and loops are refused. Several inputs or cases may share an output.
- Choose either a direct `to` with optional `recordPath`, `rename`, `unknown-fields` and
  `empty-as-null`, or a `select` with one or more cases. Each case needs one matcher and a
  destination. Values for `equals`, `prefix` and `in` entries must be nonblank with no
  surrounding spaces. Duplicate `equals` values and invalid or blank regexes fail startup.
  Unknown or duplicate keys (e.g. two `to:` in one route) fail loading. YAML anchors and
  aliases are not supported: repeat the settings.
- Use valid JSON Pointers for paths, except the special selector above. Omit
  `recordPath` or use the empty string for the root. Each destination needs a registered
  `<to>-value` subject. Rename keys must exist in its schema; rename values (XML names)
  must be non-blank, without spaces around them. A rename applies to
  every field with that name, including nested records inside arrays, maps and unions.
- Create every input, output and DLQ topic with the [ACLs](#kafka-permissions) before
  rollout. Startup needs DescribeConfigs on the DLQ (and reads the output topics' size limits
  if allowed) and does not test input Read or output Write access.

To isolate or scale one route separately, run the same image a second time with its own
routes file and its own `applicationId`.

<a id="cli-workflow"></a>

## Offline workflow

Three tools run without Kafka or Schema Registry, using the same validation, routing and
conversion code as the app. Run them from `graxa-convert/` with JDK 21; each wrapper builds
the fat jar with the Gradle wrapper first (set `GRAXA_SKIP_BUILD=1` to reuse it) and
accepts `--help`. Use **Bash**; from zsh, pass options as separate arguments.

**1. Suggest a schema.** From sample files, from a live topic, or from an XSD. Use a fresh
output directory because matching files are overwritten. Review the report, types,
renames and generated route.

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

When the format has an XSD, add `--xsd` so types, arrays and optionality come from it
rather than from the samples, which then only fill its open parts. See
[Schema from an XSD](CONFIG.md#schema-from-an-xsd).

```bash
scripts/suggest-schema.sh --xsd ../examples/logistics/xsd/shipment-event.xsd --root ShipmentEvent \
  --wildcard-elements single --array-fields seal --unknown-fields capture:extras \
  --out "$work" ../examples/logistics/samples
```

For one case of a split use `--select /eventType --prefix TRANSPORT.DEPA.`. Repeat those
options with `--default` to infer the remaining values
([split workflow](CONFIG.md#7-split-a-carrier-feed-by-event-type)). For an envelope use
`--record-path` ([envelope options](CONFIG.md#keeping-envelope-headers)). To sample a live
topic, replace the files with `--topic <name> --count 500` and set the
[connection](#authentication) (`GRAXA_KAFKA_*`); sampling uses no consumer group and
commits nothing. `--cfk` also writes a Confluent for Kubernetes `Schema` manifest.
[All options](CONFIG.md#suggestschema-cli-options).

**2. Validate.** Complete the generated snippet with an application ID and DLQ. One
command checks the YAML against the bundled JSON Schema, then route semantics and the
local Avro schemas (`<to>-value.avsc` files, or CFK manifests).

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

**3. Replay.** Pass files or directories; DryRun finds `.xml` files recursively. Omit
`--summary` to see each file's record, captured paths or DLQ reason. Add `--avro-json`
for Avro union tags and raw timestamps.

```bash
scripts/dry-run.sh ../examples/routes.yaml --schemas ../examples/schemas \
  --from logistics.shipment-events.xml --summary ../examples/logistics/samples ../examples/logistics/invalid
```

```json
{"files":14,"destinations":{"logistics.shipment-arrivals":1,"logistics.shipment-departures":3,"logistics.shipment-events":6},"reasons":{"FIELD_MISSING":1,"SELECTOR_MISSING":1,"VALUE_INVALID":1,"XML_MALFORMED":1},"unknownFields":{"extensions.geofence.@dwellSeconds":1,"extensions.geofence.@zone":1,"extensions.temperature.@humidity":1}}
```

**4. Publish.** Register each reviewed `<to>-value.avsc` in Schema Registry
([how](CONFIG.md#publishing-the-schema)), merge the route into the app's routes file,
create the topics and ACLs, then roll out.

## Dead-letter queue

A message that can't be converted is written to `dlqTopic` **exactly as it arrived**: same
key (byte for byte, whatever its encoding), same XML value, same producer headers. A
converted record keeps the input key bytes too, unless the route takes its `key` from the XML. The app adds two groups of headers. Where the
record came from uses the names of Kafka's share group dead-letter queues (Queues for Kafka,
`__dlq.errors.*`), so one DLQ tool can handle both. graxa's own details go in
`__dlq.graxa.errors.*`:

| Header | Example | Meaning |
|---|---|---|
| `__dlq.errors.topic` | `logistics.shipment-events.xml` | topic the message came from |
| `__dlq.errors.partition` | `0` | its partition |
| `__dlq.errors.offset` | `1532` | its offset: the exact source record |
| `__dlq.errors.group` | `graxa-convert` | consumer group that failed it: the `applicationId` |
| `__dlq.errors.delivery.count` | `1` | deliveries of this record before dead-lettering: always 1, a conversion failure is final. A re-drive writes a new record, so it is 1 again; the rounds are counted in `__dlq.graxa.redrive.count` |
| `__dlq.graxa.errors.target.topic` | `logistics.shipment-departures` | selected destination, omitted before selection |
| `__dlq.graxa.errors.reason` | `FIELD_MISSING` | stable failure code |
| `__dlq.graxa.errors.exception.class.name` | `io.graxa.convert.ConversionException` | error type |
| `__dlq.graxa.errors.exception.message` | `ShipmentEvent.shipmentId: missing (element/attribute 'shipmentId')` | what's wrong, with the field path (up to 1,024 UTF-8 bytes) |
| `__dlq.graxa.errors.exception.stacktrace` | `io.graxa.convert.Logical.convert(Logical.java:92)` … | where it failed, one frame per line (first 10 at most); for an unexpected error, the frames of the original error |
| `__dlq.graxa.errors.original.timestamp` | `1797322364123` | input record timestamp (epoch milliseconds) |
| `__dlq.graxa.errors.timestamp` | `2026-12-15T09:12:44.123Z` | when it failed (UTC) |

The app replaces the reserved `__dlq.errors.*` and `__dlq.graxa.errors.*` headers whenever it writes a record to
the DLQ again, but a replayed message that now converts **keeps** any old error headers
in its Avro output: remove them when you re-send a fixed message (graxa-dlq does). The
error headers share a 4,096-byte budget including names and room for length fields. Raw
invalid values in messages show at most 100 characters followed by an ellipsis when
shortened. The `__dlq.errors.group` header allows 512 bytes and the stack trace uses the
remaining budget. The app never shortens the XML or other producer headers. Allow space for both
plus the error headers in Kafka record limits.

For inputs up to 1 MiB including key and headers, the producer defaults to
`max.request.size=1179648` bytes (128 KiB extra for DLQ headers and framing).
The app never truncates XML to fit. Set `GRAXA_PRODUCER_MAX_REQUEST_SIZE` in bytes
to override the limit. Keep the DLQ topic's `max.message.bytes` at least as large.
Startup requires DescribeConfigs on the DLQ and stops if the effective topic limit is
too small. Offline validation skips this check.

Each converted record is checked against its destination before it is sent: the lower of
`max.request.size` and the output topic's `max.message.bytes` (read at startup with
DescribeConfigs; without that permission the app logs a warning and uses `max.request.size`,
so a record that fits that but not a lower topic limit fails the send and stops the app).
A record over the limit goes to the DLQ as `OUTPUT_TOO_LARGE` with the original XML. An input
larger than `max.request.size` cannot even be written to the DLQ: the app then stops rather
than lose it, so raise the limit before allowing bigger inputs.

The DLQ value is the original XML, so the topic has no schema: one DLQ for all routes,
told apart by `__dlq.errors.topic`. The DLQ record timestamp is the processing wall-clock
time at failure. Give the DLQ a longer retention than the data topics (for example
7 days) so failures can be looked at, and restrict who may read it: it holds raw input.

<a id="impact-on-dlq-manager"></a>

### Re-drive with graxa-dlq

Fix the cause first. [graxa-dlq](../graxa-dlq/README.md) lets you select committed DLQ
records and re-send their unchanged values to the input topic. It removes the old error
headers and sets `__dlq.graxa.redrive.*` headers to track lineage, including the first
producer's timestamp. These headers survive another failure and also reach the Avro
output on success. If the XML itself needs correcting, the producer must send a corrected
message. graxa-dlq recognizes every reason code. To enable re-drive, list the XML input
topics in its `dlqs[].allowed-targets` and give its principal Write on them.

<a id="authentication"></a>

## Authentication

graxa-convert passes Kafka and Schema Registry client properties through unchanged, so
every mechanism the Apache Kafka and Confluent clients support works without code:
SASL/PLAIN, SCRAM, OAUTHBEARER, mTLS and Kerberos for Kafka; basic auth, bearer tokens
(OAuth) and mTLS for Schema Registry.

| Source | Kafka | Schema Registry |
|---|---|---|
| Properties file | `GRAXA_KAFKA_CONFIG_FILE=/etc/graxa/kafka.properties` | `GRAXA_SR_CONFIG_FILE=/etc/graxa/schema-registry.properties` |
| One variable per property (wins over the file) | `GRAXA_KAFKA_<PROPERTY>` | `GRAXA_SR_<PROPERTY>` |

A variable name becomes the property name in lower case with `_` → `.`, `__` → `_` and
`___` → `-`: `GRAXA_KAFKA_SASL_MECHANISM` sets `sasl.mechanism`,
`GRAXA_SR_BEARER_AUTH_CLIENT_ID` sets `bearer.auth.client.id`. Other variables are
never read as properties, so Kubernetes service links such as `KAFKA_PORT` cannot leak in.

**Secrets** can stay out of variables and ConfigMaps with
[config providers](https://kafka.apache.org/documentation/#config_providers), resolved
once for Kafka and Schema Registry alike:

```properties
config.providers=file
config.providers.file.class=org.apache.kafka.common.config.provider.FileConfigProvider
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="graxa-convert" password="${file:/etc/graxa/secrets.properties:kafka.password}";
```

### Kafka

```properties
# SASL/PLAIN over TLS (Confluent Cloud API keys use this too)
bootstrap.servers=broker.example.com:9092
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="graxa-convert" password="secret";
ssl.truststore.type=PEM
ssl.truststore.location=/etc/graxa/ca.crt
```

```properties
# SCRAM
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="graxa-convert" password="secret";
```

```properties
# OAUTHBEARER, client credentials grant
security.protocol=SASL_SSL
sasl.mechanism=OAUTHBEARER
sasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler
sasl.oauthbearer.token.endpoint.url=https://idp.example.com/oauth2/token
sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
  clientId="graxa-convert" clientSecret="secret" scope="kafka";
# Confluent Cloud identity pools add to the JAAS options:
#   extension_logicalCluster="lkc-xxxxx" extension_identityPoolId="pool-xxxx"
```

Kafka 4 only calls token endpoints that the JVM allows explicitly. Pass the URL with
`JAVA_OPTS="-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=https://idp.example.com/oauth2/token"`.

```properties
# Mutual TLS
security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=/etc/graxa/ca.crt
ssl.keystore.type=PEM
ssl.keystore.location=/etc/graxa/client.pem   # certificate chain and private key
```

### Schema Registry

```properties
schema.registry.url=https://schema-registry.example.com:8081
schema.registry.ssl.truststore.type=PEM
schema.registry.ssl.truststore.location=/etc/graxa/ca.crt

# Basic auth
basic.auth.credentials.source=USER_INFO
basic.auth.user.info=graxa-convert:secret
```

Keep credentials out of `schema.registry.url` (`https://user:password@host`,
`basic.auth.credentials.source=URL`): graxa masks them in its own log line, but Confluent's
serializer logs its configuration, URL included, at INFO. Use `USER_INFO` as above.

```properties
# OAuth: the client fetches and refreshes its own token
bearer.auth.credentials.source=OAUTHBEARER
bearer.auth.issuer.endpoint.url=https://idp.example.com/oauth2/token
bearer.auth.client.id=graxa-convert
bearer.auth.client.secret=secret
bearer.auth.scope=schema_registry
# Confluent Cloud also needs:
#   bearer.auth.logical.cluster=lsrc-xxxxx
#   bearer.auth.identity.pool.id=pool-xxxx
```

Other `bearer.auth.credentials.source` values: `SASL_OAUTHBEARER_INHERIT` reuses the Kafka
client's OAuth login, `STATIC_TOKEN` sends `bearer.auth.token` as is. For mTLS set
`schema.registry.ssl.keystore.*` like the Kafka keystore.

### Other settings

| Variable | Default | Meaning |
|---|---|---|
| `GRAXA_ROUTES_FILE` | `/config/routes.yaml` | The routes file |
| `GRAXA_PROCESSING_GUARANTEE` | `exactly_once_v2` | `at_least_once` for principals without transactional ACLs (local tests) |
| `GRAXA_PRODUCER_MAX_REQUEST_SIZE` | `1179648` | Producer limit in bytes; the DLQ topic's `max.message.bytes` must be at least this |
| `GRAXA_REPLICATION_FACTOR` | `-1` (broker default) | Kafka Streams `replication.factor`; the app creates no internal topics today |
| `JAVA_OPTS` | | JVM options, e.g. memory or the OAuth allowed URLs |

<a id="kafka-permissions"></a>

### Kafka permissions

The app's principal needs, with literal topic names (the `from` and `to` topics of the routes):

| Resource | Operations |
|---|---|
| Each input topic | Read, Describe |
| Each output topic and the DLQ | Write, Describe |
| The DLQ | DescribeConfigs (startup size check) |
| Each output topic | DescribeConfigs (recommended: its size limit; otherwise `max.request.size` is assumed) |
| Consumer group `<applicationId>` | Read |
| Transactional ID prefix `<applicationId>` | Write, Describe (`exactly_once_v2`) |
| Cluster | IdempotentWrite |

On Schema Registry it only reads the `<to>-value` subjects.

## Running locally

The repository's [docker-compose.yml](../docker-compose.yml) starts a Kafka broker,
Schema Registry and Control Center, creates the example topics, registers the example
schemas and runs graxa-convert and graxa-dlq. To run graxa-convert from source against it:

```bash
docker compose up -d graxa-topics graxa-schemas   # from the repository root
graxa-convert/scripts/run-app.sh                         # example routes, localhost:9092 and :8081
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
  CONFIG.md             configuration reference and executable worked examples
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
