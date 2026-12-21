# graxa-smt · XML to structured data in Kafka Connect

A Kafka Connect single message transform (SMT) that converts XML, in a record's value or key, with the
graxa-convert core. It works with any source or sink connector, like Connect's own transforms.

- **Typed** (with an XSD): the XML becomes a `Struct` whose schema is derived from the XSD, the schema
  `suggest-schema --xsd <file> --root <root> --record-path <path> --required-from-xsd` drafts (wildcard
  elements become arrays; with `unknown.fields=capture:<field>`, add `--unknown-fields capture:<field>`). Serialize it with Avro, JSON Schema or JSON. With Avro, the schema registered
  in Schema Registry is the converter's version of it (see [Converters](#converters)).
- **Schemaless** (no XSD): the XML becomes a plain `Map`, written as JSON without a schema
  (see [Schemaless mapping](#schemaless-mapping)).

Try it with the rest of graxa: the root README's [Quick start](https://github.com/ifnesi/graxa/blob/main/README.md#quick-start) runs it in a
Connect worker, as a source and as a sink.

## Install

Self-managed Connect, worker on **Java 21 or later**. Download the plugin zip
(`graxa-graxa-smt-<version>.zip`) and `SHA256SUMS` from the
[GitHub releases](https://github.com/ifnesi/graxa/releases), check it with `sha256sum --ignore-missing -c SHA256SUMS`
(or build it with `./gradlew :graxa-smt:pluginZip`), install it on every worker, then restart them:

```bash
confluent connect plugin install ./graxa-graxa-smt-<version>.zip   # Confluent CLI, or:
confluent-hub install --no-prompt ./graxa-graxa-smt-<version>.zip  # or unzip it into a plugin.path folder
```

The XSD (with its imports and includes) must be at the same path on every worker. Tested on Confluent
Platform 8.4.0; other versions are unverified. `GET /connector-plugins?connectorsOnly=false` lists
`io.graxa.convert.ConvertXml$Value` and `$Key` with the plugin version.

## Configure

```json
"transforms": "xml",
"transforms.xml.type": "io.graxa.convert.ConvertXml$Value",
"transforms.xml.xsd.file": "/xsd/shipment-event.xsd",
"transforms.xml.xsd.root": "ShipmentEvent"
```

Use `ConvertXml$Key` when the XML is in the key.

| Setting | Default | Meaning |
|---|---|---|
| `xsd.file` | none | Path of the XSD on every worker. Imports and includes are read as local files (URLs are refused). Without it: schemaless mode. |
| `xsd.root` | the XSD's only root | The root element, needed when the XSD declares several. Typed mode only. |
| `record.path` | `""` (the whole document) | A JSON Pointer to the record, starting **inside** the root element: `/Document/FIToFICstmrCdtTrf/CdtTrfTxInf` for a `<BusinessMessage>` document, not `/BusinessMessage/…`. |
| `unknown.fields` | `drop` | Elements the XSD doesn't declare: `drop`, `strict` (fail) or `capture:<field>` (keep them as text in that field). Typed mode only. |

The record is named after the selected element (the last step of `record.path`, or the root). Typed mode
uses `suggest-schema --xsd --required-from-xsd` with wildcard elements as arrays. The document's root
element must match the XSD root by local name (the namespace isn't compared). Connect rejects invalid
setting syntax when the connector configuration is submitted (HTTP 400 from the REST API, so no task is
created), including an invalid `record.path`, `unknown.fields` or `xsd.file` value. Problems found while
loading the XSD (a missing file, a remote include), resolving its root or building the conversion schema,
and `xsd.root` or `unknown.fields` without `xsd.file`, fail the task at start with `ConfigException`. On a
good start the worker log shows the mode, the record name, the derived schema's fingerprint and the
XSD's warnings.

## What it accepts and what it changes

- **Input:** the XML as `String`, `byte[]` (UTF-8) or `ByteBuffer`, whatever its Connect schema says.
  Anything else, for example a `Struct` that carries the XML in one field, fails: chain Connect's
  `ExtractField$Value` first. `ExtractField` keeps only that field.
- **Output:** the converted value (or key) and its schema. Everything else in the record is unchanged:
  topic, partition, the other side, headers and timestamp. A null value (or key) passes through.
- **`$Key`:** on a source, the key converter must accept a `Struct` or `Map` (Avro, JSON; a
  `StringConverter` would write `toString()`). A changed key can change the partition (only when the source
  connector leaves the partition unset, depending on the producer's partitioner) and the key's
  identity for compaction and joins. A tombstone with an XML key is converted and stays a tombstone.
- **Composition:** predicates (`transforms.xml.predicate`, for example `TopicNameMatches` when only some
  topics carry XML) and chains with other transforms work as for any SMT.

## Converters

On a **source**, the converter runs after the SMT and serializes its output. On a **sink**, it runs
before: give the SMT the raw XML with `ByteArrayConverter` or `StringConverter`.

| Mode | Source: value converter | Sink: the connector must accept |
|---|---|---|
| Typed | `AvroConverter` or `JsonConverter` (tested); `JsonSchemaConverter` should work but is untested | a `Struct` with a schema (chain `Flatten` or `Cast` if it needs flat or particular types) |
| Schemaless | `JsonConverter` with `schemas.enable=false` | a schemaless `Map` (for example an HTTP or document-store sink writing JSON) |

**With Avro and Schema Registry**, the contract is the schema the **converter** derives from the SMT's
output, not the `suggest-schema` file. The settings below are the converter's, so in the connector JSON
they take the `value.converter.` prefix (`key.converter.` for `$Key`), for example
`value.converter.auto.register.schemas`:

- **Auto-register** (`auto.register.schemas=true`, the default): the converter registers its schema;
  Schema Registry's compatibility rules guard later changes.
- **Pre-registered** (`auto.register.schemas=false`, `use.latest.version=false`): register the schema
  the converter produces (let it auto-register once in a test environment, then turn auto-register off).
  Registering the `suggest-schema --xsd` output instead doesn't match, because of the `connect.*`
  properties below.
- **Latest version** (`auto.register.schemas=false`, `use.latest.version=true`): writes with whatever
  version is latest. Field order doesn't matter (fields are matched by name), but names, types and
  optionality must match the SMT's output. Use it only when you control that schema.

The registered schema carries `connect.name` and `connect.parameters` (holding the XSD's documentation
as `io.confluent.connect.avro.field.doc.*` and `record.doc`). They are added by `AvroConverter`, not by
graxa, through its `connect.meta.data` setting (default `true`): "Allow the Connect converter to add its
metadata to the output schema" ([Confluent: Integrate schemas from Kafka Connect, Avro
properties](https://docs.confluent.io/platform/current/schema-registry/connect.html#avro)).
`value.converter.connect.meta.data=false` leaves them out; the XSD's documentation stays as Avro `doc`
either way.

## Errors

A record the SMT can't convert raises `DataException("<REASON>: <message>")`, handled by Connect's
`errors.*` settings like any transform failure. The reasons are graxa-convert's conversion reasons:
`XML_MALFORMED`, `RECORD_PATH_NOT_FOUND`, `FIELD_MISSING`, `VALUE_INVALID`, `SHAPE_INVALID`,
`UNKNOWN_FIELDS`, `OUTPUT_TOO_LARGE` ([CONFIG.md · DLQ reasons](https://github.com/ifnesi/graxa/blob/main/graxa-convert/CONFIG.md#dlq-reasons)).
In Connect's DLQ the Gx DLQ Manager shows that code as the record's Reason, and filters on it.

| Connector | `errors.tolerance=none` (default) | `errors.tolerance=all` |
|---|---|---|
| **Sink** | the task fails | the record is skipped (logged with `errors.log.enable=true`). With `errors.deadletterqueue.topic.name` set, it also goes to that dead letter queue, unchanged; with `errors.deadletterqueue.context.headers.enable=true` it carries `__connect.errors.*` headers (the message starts with the reason). The Gx DLQ Manager needs both settings to re-drive it ([Kafka Connect DLQs](https://github.com/ifnesi/graxa/blob/main/graxa-dlq/README.md#kafka-connect-dlqs)) |
| **Source** | the task fails | the record is skipped (logged with `errors.log.enable=true`); Connect has no source DLQ. What happens to the source item (file, row, message) is the connector's business |

When bad source data must be kept and re-driven: land the raw XML in a topic first, then convert it with
the SMT on a sink. Failures to **deliver** to the target system are the sink connector's own (some report
them to Connect's DLQ, others have their own settings).

The same input can reach the DLQ twice: a record that fails the task under `errors.tolerance=none` is
processed again after the restart. With `errors.deadletterqueue.context.headers.enable=true`, its
`__connect.errors.topic`, `.partition` and `.offset` headers identify it.

**Sensitive data:** error messages can quote parts of the XML (up to 100 characters per value, parser
messages possibly more). They reach the worker log and, on sinks, the DLQ's
`__connect.errors.exception.message` and `.stacktrace` headers. Keep Connect's default
`errors.log.include.messages=false`, so whole records stay out of the log. The SMT logs no values itself.

## Schemaless mapping

The whole document (no `record.path`) always becomes an object, even an empty or text-only root (see
the first rows). A `record.path` must select an element with fields (children or attributes): selecting
a plain-text element, an empty element or a repeated element fails with `SHAPE_INVALID`. Element text
becomes `#text`:

| XML | JSON |
|---|---|
| `<r/>` | `{}` |
| `<r>hey</r>` | `{"#text":"hey"}` |
| `<r><a/></r>` | `{"a":""}` |
| `<r xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"><a xsi:nil="true"/></r>` | `{"a":null}` |
| `<r><a>1</a><a>2</a></r>` | `{"a":["1","2"]}` |
| `<r a="x"><a>y</a></r>` | `{"a":["x","y"]}` |
| `<r><a>before<b/>after</a></r>` | `{"a":{"#text":["before","after"],"b":""}}` |
| `<r><a id="1">x</a><a id="2">y</a></r>` | `{"a":[{"id":"1","#text":"x"},{"id":"2","#text":"y"}]}` |

Every value is a string (untrimmed), or `null` for `xsi:nil="true"`. It's deliberately simple and lossy: namespace prefixes, whether a
value was an attribute or a child, the order of mixed content, and whether an element is a list (a list
only when it repeats in that message) are not kept. Use typed mode when consumers need a stable shape.

## Limits

- `capture:<field>` keeps at most 1,048,576 characters (UTF-16 code units, paths plus text; the
  message says "bytes"). Over it, `capture` fails with `OUTPUT_TOO_LARGE` and `strict` with
  `UNKNOWN_FIELDS`.
- XML nesting is limited to 200 levels. The SMT adds no size limit: memory is bounded by what the
  connector hands it.

## SMT or graxa-convert?

| Need | Use |
|---|---|
| Data from another system into Kafka, typed or JSON, and skipping bad items (or stopping the task) is acceptable | the SMT on the **source** connector |
| Bad messages must be kept and re-driveable, the target is an external system | raw XML into a topic, then the SMT on the **sink** connector (Connect's DLQ) |
| Routing by content, Avro under a registered contract, a DLQ with reason codes, exactly-once | [graxa-convert](https://github.com/ifnesi/graxa/blob/main/graxa-convert/README.md) |

## Build

`./gradlew :graxa-smt:check` runs the tests (the Schema Registry ones need `docker compose up -d broker
schema-registry`), builds the zip and checks it (`verifyPlugin`, `packagedPluginTest`). The zip is
`graxa-smt/build/plugin/graxa-graxa-smt-<version>.zip`.
