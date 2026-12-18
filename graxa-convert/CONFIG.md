# graxa-convert configuration

The CLI wrappers in [`scripts/`](scripts/) require **JDK 21**. Each builds the fat jar
with the repository's Gradle wrapper (`./gradlew :graxa-convert:fatJar`) when it is
missing. First use may download Gradle, plugins and dependencies. Before going offline,
run `./gradlew :graxa-convert:fatJar` from the repository root while connected, then
verify with `./gradlew --offline :graxa-convert:fatJar` using the same Gradle cache.
Run the wrappers from `graxa-convert/`.

Shell commands in this guide use **Bash**. From zsh, start `bash` first.
Pass options as separate arguments as shown. A zsh variable containing several
options can reach the CLI as one argument.

## Glossary

| Term | Meaning |
|---|---|
| Topic | A named Kafka stream of messages. |
| Route | One rule for an XML input topic. `from` names the input. `to` names an Avro output. |
| Selector | The single XML value that `select` reads to choose a destination. |
| Case | One possible destination and its conversion settings. |
| Matcher | The test a case applies to the selector, such as a prefix. |
| Default case | The final fallback for a selector value that matched no earlier case. |
| Schema | The Avro definition of a record's fields, types and defaults. |
| Subject | The name under which Schema Registry stores versions of a schema. The output value subject is `<to>-value`. |
| Record path | The location of the XML element to convert, relative to the document root. |
| Rename | A mapping from an Avro field name to the XML name to read. |
| Unknown fields | XML attributes or element values inside the selected record that conversion did not consume. |
| `extras` | A conventional name for the optional map that captures unknown paths and string values. |
| DLQ | The dead-letter queue. A Kafka topic for the original messages that failed routing or conversion. |
| Reason code | A stable label in the `__dlq.graxa.errors.reason` header that explains a DLQ result. |

## How one message travels

1. **Choose a route.** The input topic identifies one route. Parse the XML once.
2. **Choose one destination.** A direct route already has a `to`. Otherwise, read
   `select` and use the first matching case in file order.
3. **Build the record.** Follow `recordPath`, then read the fields in the selected
   Avro schema. Apply renames, types and defaults. Check for unused XML values.
4. **Write once.** Send the Avro record to the chosen topic or send the original
   XML to the DLQ. Keep the Kafka key. For shipment events the producer typically
   supplies the shipment or container ID as the key. The XML never sets the key.

**Unknown fields are about content inside an already routed message.** They have
no role in choosing its destination. **A default catches unknown selector values.
A missing selector still goes to the DLQ.** A failed conversion never tries the
next case.

Compare the same input in [examples 1, 2 and 6](#worked-examples).

`<ShipmentEvent eventId="007" eventType="TRANSPORT.DEPA.ACT"><extensions><vessel imo="9811000"/></extensions></ShipmentEvent>`

| Question | Routing, example 2 | Unknown fields, examples 1 and 6 |
|---|---|---|
| What needs a decision? | No case accepts `TRANSPORT.DEPA.ACT`. | The destination schema has no vessel. |
| What happens? | `SELECTOR_UNKNOWN`. No schema was selected. | Capture stores `extensions.vessel.@imo` as `"9811000"`. Strict gives `UNKNOWN_FIELDS`. |
| What changes it? | Add a matcher or a last default case. | Add a schema field or change `unknown-fields`. |

[Decision table](#what-happens-when) · [Route grammar](#route-grammar) ·
[Startup checks](#startup-checks) · [DLQ fixes](#from-dlq-reason-to-config-change) ·
[Workflow](#writing-or-updating-a-config) · [Examples](#worked-examples)

## What happens when…

| Situation | Outcome | Setting or action |
|---|---|---|
| XML has invalid UTF-8 bytes or declares another encoding | `XML_MALFORMED` with an encoding message. The DLQ preserves the original value bytes. | Encode as UTF-8 and omit the declaration or declare UTF-8. A UTF-8 BOM is accepted. |
| XML is malformed, null, has two roots or nests deeper than 200 elements | `XML_MALFORMED` | Fix the producer. |
| No case matches a present value | Last default wins, otherwise `SELECTOR_UNKNOWN` | Add a case or `default: true`. |
| Selector is missing or blank | `SELECTOR_MISSING`, even with a default | Correct `select` or supply the value. |
| Selector or a parent repeats | `SELECTOR_REPEATED`, even with a default | Select one unambiguous value. |
| Selected record is absent | `RECORD_PATH_NOT_FOUND` | Fix the case's `recordPath`. |
| A `key` value is missing or blank | `KEY_MISSING`. The DLQ keeps the input key. | Point `key` at a value every message has, or fix the producer. |
| A `key` value or a parent repeats | `KEY_REPEATED` | Point `key` at one unambiguous value. |
| Required field has no source | `FIELD_MISSING` | Check `rename`, supply the field, or add a default or null branch. |
| Present value cannot be parsed | `VALUE_INVALID` if no branch accepts it | Check the field type, units and producer format. |
| An element has `xsi:nil="true"` and content | `VALUE_INVALID`: nil and content contradict each other, and the content would be lost | Fix the producer: either nil or a value. |
| The converted record is larger than its destination accepts | `OUTPUT_TOO_LARGE`. The limit is the producer's `max.request.size` or the topic's `max.message.bytes`, whichever is lower. Capture stops collecting at that limit, so a deep, wide XML cannot exhaust memory. | Raise the output topic's limit and, if needed, the producer's (keeping the DLQ topic at least as large), or capture less: `drop` instead of `capture`, or schema fields for the large parts. |
| Value is empty | Usually null for nullable fields. Required strings stay empty. | Set `empty-as-null: false` to parse empty values normally. See the map exception below. |
| Element has text and attributes | A scalar reads only its text. A record can keep both. | Map a scalar field to `"#text"` and add fields for the attributes. |
| XML structure does not fit the type | `SHAPE_INVALID` | Check records, arrays, maps and split text. |
| Unknown XML value, drop | Output succeeds. Debug log counts dropped paths. | `unknown-fields: drop` |
| Unknown XML value, capture | Output succeeds with extra path/value pairs. | `unknown-fields: capture:extras` |
| Unknown XML value, strict | `UNKNOWN_FIELDS` lists paths without values. | `unknown-fields: strict` |
| Invalid config or unsupported schema | Startup stops before consuming messages. | Fix the validation error. |
| Destination schema missing | Startup stops. The converter needs a writer schema. | Register the exact `<to>-value` subject and restart. |
| Destination topic missing | Kafka cannot deliver the output. Delivery retries can end in app shutdown. This is a setup failure outside the per-message DLQ path. | Provision `to` and its write permissions. Startup does not probe topic existence. |

## Route grammar

Edit your routes file (for example [`../examples/routes.yaml`](../examples/routes.yaml)). Startup, ValidateRoutes and DryRun check the
raw YAML against the same [JSON Schema](routes.schema.json) before binding it
to routes. They also check Kafka topic names, relationships between topics,
case order, RE2 patterns and Avro fields. Only a live environment can verify
topic availability, permissions and registered versions.

Each `from`, direct or case `to`, and `dlqTopic` must contain 1–249 ASCII letters,
digits, dots, underscores or hyphens. Kafka reserves `.` and `..`. For a numeric
topic name write `from: '123'`. An unquoted `from: 123` is a number and fails
validation. Omit `empty-as-null` to use its default. Explicit `null` is invalid.

Use one YAML object. Quote strings that look like numbers, booleans or null.
Quote `'@root'` and `"#text"`. Use unquoted booleans for boolean settings.
Keys are case-sensitive. Unknown and duplicate keys are errors. Each row below
includes a value from, or usable with, the [complete examples](#worked-examples).
The [startup checks](#startup-checks) give the corresponding error text.

| Key | Type and allowed values | Required or default | Example |
|---|---|---|---|
| `applicationId` | Nonblank string. Kafka Streams application and consumer group ID. | Required once | `shipment-check` |
| `dlqTopic` | Nonblank string naming a separate topic | Required once | `xml-dead` |
| `routes` | Nonempty list of direct or conditional routes | Required once | Example 1 |
| `from` | Nonblank input topic string, unique across routes | Required per route | `shipments-xml` |
| `to` | Nonblank destination topic string | Required per direct route or case | `shipments` |
| `select` | Nonempty JSON Pointer string or `'@root'` | Required with `cases`, otherwise absent | `/eventType` |
| `cases` | Nonempty ordered list of cases | Required with `select`, otherwise absent | Example 3 |
| `recordPath` | JSON Pointer string | Empty string, the root element | `/events/ShipmentEvent/0` |
| `rename` | Map of Avro field names to nonblank XML names without surrounding spaces, or `"#text"` | Empty map | `{carrierScac: carrier-scac}` |
| `unknown-fields` | String, one of `drop`, `strict`, `capture:<field>` | `drop` | `capture:extras` |
| `empty-as-null` | Boolean, true or false | `true` | `false` |
| `key` | `input`, a JSON Pointer from the root element, or a list of pointers. Each pointer must reach one scalar: an attribute or an element's own text, trimmed. | `input`, the input record's key unchanged | `[/carrier/scac, /shipmentId]` |
| `key-separator` | Nonempty string joining the values of a key list | `:` | `"\|"` |

A **direct route** contains `from`, `to` and any of the last six settings.
A **conditional route** contains only `from`, `select` and `cases`. Each case
contains `to`, its own optional settings and exactly one matcher. There is no
inheritance from the route. Outputs can be shared. Inputs, outputs and the DLQ
must remain disjoint.

### Matchers

There is no implicit matcher. Selector text is trimmed for matching only.
RE2/J matches the entire trimmed selector using [RE2 syntax](https://github.com/google/re2/wiki/Syntax).
Startup and ValidateRoutes reject lookaround and backreferences.

For `eventType="  TRANSPORT.ARRI.ACT  "`, `equals: TRANSPORT.ARRI.ACT` matches. A mapped
Avro string still stores `"  TRANSPORT.ARRI.ACT  "`, including the spaces.
Use the following keys only inside a case. Matching is case-sensitive unless
the regular expression itself changes that.

| Key | Type and rule | Example |
|---|---|---|
| `equals` | A unique, nonblank string with no surrounding spaces. Exact match. | `TRANSPORT.ARRI.ACT` |
| `prefix` | A nonblank string with no surrounding spaces. Prefix `TRANSPORT.DEPA.` matches `TRANSPORT.DEPA.ACT` and `TRANSPORT.DEPA.EST`. | `TRANSPORT.DEPA.` |
| `in` | Nonempty list of nonblank strings without surrounding spaces. Any exact match wins. | `[EQUIPMENT.LOAD.ACT, EQUIPMENT.DISC.ACT]` |
| `matches` | Nonblank RE2 regular expression string. Must match the whole value. | `'ShipmentEvent(V[0-9]+)?'` |
| `default` | Boolean `true` only. Optional, once, last. | `true` |

First match wins. Put specific cases before broad prefixes. Regexes compile
at startup. RE2/J runs in linear time without backtracking.
Prefer literal matchers for readability.
Startup warns when earlier literal matchers cover an entire later case,
including some simple regexes. It cannot prove all possible regex overlaps.
Duplicate `equals` is an error.

### Paths and renames

A JSON Pointer names a location using slash-separated steps. Both pointers
start **inside** the XML root. Leave out the root's name. Use `~1` for a literal
slash and `~0` for a tilde. Only local XML names count. Prefixes and namespace
URIs do not distinguish fields except for XML Schema instance attributes.
The converter ignores `xsi:*` metadata for field matching, strict checks and
capture, regardless of prefix. `xsi:nil="false"` and `xsi:nil="0"` leave the value unchanged.
Either `xsi:nil="true"` or `xsi:nil="1"` gives null for a
nullable field even if it has a non-null default.

- `/eventType` reads either the root's `eventType` attribute or its `eventType` child.
  Both together are repeated. A selector on an element with attributes reads
  its own text. An object without scalar text gives `SHAPE_INVALID`.
- `select: '@root'` reads the root local name. It is special only for `select`.
  Repeated selector steps fail even with an index. Select a unique property.
- `recordPath` can index a repeated element from zero. Example 4 uses
  `/events/ShipmentEvent/0`. A single occurrence is not an array, so that pointer
  requires a repeated group. Content outside the selected record is ignored.
  An empty path selects the root. A final empty token such as `recordPath: '/'`
  selects only the text stored under the empty key, excluding parent attributes.
- `rename` runs from **Avro field to XML local name**. The key must exist in
  the schema. It affects every field with that name, including nested records
  in arrays, maps and unions. It never rewrites either JSON Pointer.
- Use Avro-safe names such as `carrierScac` for `carrier-scac`. Generated names
  use camel case when needed, preserve names such as `__group` and report collisions.
  Use a distinctive name such as `referenceText` for `"#text"` to avoid
  accidentally remapping unrelated fields. The target must be scalar.

### Keeping envelope headers

For `<Envelope><Header kind="Order"/><Body><Order id="01"/></Body></Envelope>`,
decide what the consumer needs before generating the schema. Both choices
can use `--select /Header/kind --equals Order` because selection runs first.

- **Keep the header and body together.** Omit `--record-path` in SuggestSchema
  and `recordPath` in the route. The Avro record contains `Header` and `Body`
  as nested records. Strict mode checks the entire envelope, including new
  header attributes. Capture also covers the entire envelope.
- **Keep only the order.** Use `--record-path /Body/Order`. SuggestSchema
  infers and verifies the order and emits `recordPath: /Body/Order`. The
  header stays outside the record, even with capture or strict. A rename
  cannot pull a sibling field into the order.

With `envelope.xml` containing the sample above, compare the proposals in
separate scratch directories.

```bash
work=$(mktemp -d)
scripts/suggest-schema.sh --from erp --to orders --unknown-fields strict --out "$work/whole" envelope.xml
scripts/suggest-schema.sh --from erp --to orders --unknown-fields strict --record-path /Body/Order --out "$work/body" envelope.xml
```

### Unknown field paths

`unknown-fields: strict` rejects extra fields. **It does not make fields required.**
Missing optional fields still take their defaults or null. Use
`--required-if-always-present` for a new schema only when producers guarantee
the fields seen in every sample. [Review the contract](#choosing-the-avro-contract)
before publishing.

The check runs after successful conversion, relative to the chosen record.
Using a value as a selector does not by itself consume it. Capture needs a
root map with string values, optionally in a two-branch union with null in
either position. Use a default matching the first branch (`{}` or `null`).
The converter reserves this field and writes an empty map when nothing is left.

| XML value | Path |
|---|---|
| Root attribute | `@eventId` |
| Attribute on a nested element | `extensions.vessel.@imo` |
| Element text and an attribute | `reference` and `reference.@type` |
| First of several seals | `extensions.seal[0].@number` |
| Text of the record root | `#text` |

Always prefix attributes with `@`. Escape a literal dot as `\.`.
Index repeated local names from zero in document order. Singletons have no
index. Attributes sharing a local name use their own indexes in parser order.
Empty attributes and empty leaf elements keep an empty string. For unused
mixed content, join direct text segments in order and ignore whitespace-only
indentation around children. A container without text contributes only its
attributes and descendants. Map keys and strict paths are sorted lexicographically
before writing. Avro consumers may reorder maps. Strict messages list whole
paths and end with `… and N more` when shortened to 1,024 UTF-8 bytes.

### XML to Avro types

The root schema must be a record. For each field the converter looks up the
child or attribute by name. An attribute and a child with the same name share
the same property. Avoid that ambiguity when designing scalar fields.

| Field or input | Conversion | Failure or special case |
|---|---|---|
| `string` | Element's own text or attribute value, whitespace preserved | A scalar ignores child values. Text split by children is invalid. |
| `int`, `long` | Trim, parse signed 32-bit or 64-bit decimal integers | Bad syntax or overflow gives `VALUE_INVALID`. |
| `float`, `double` | Trim and parse signed decimals with an optional exponent | Hex, type suffixes, NaN and non-finite results including overflow give `VALUE_INVALID`. |
| `boolean` | Trim, then accept true/false in any case or 1/0 | Other tokens give `VALUE_INVALID`. |
| `long` with `timestamp-millis` or `timestamp-micros` | ISO-8601 with Z or an offset, converted to epoch units. Discard finer fractional digits. | Missing offset, invalid date or overflow gives `VALUE_INVALID`. |
| `long` with `local-timestamp-millis` or `local-timestamp-micros` | Trim, ISO-8601 date-time **without** offset (`2026-12-16T09:30:00`), wall-clock time as written. Discard finer fractional digits. | An offset or `Z`, an invalid date or overflow gives `VALUE_INVALID`. Use `timestamp-*` when the source sends offsets. |
| `bytes` with `decimal` (precision, scale) | Trim, plain decimal (`-1250.5`, `.5`, `12.`; no exponent, no grouping), scaled exactly to the schema's scale. Trailing zeros beyond the scale are accepted (`1.250000` with scale 2). | More significant decimals than the scale, more digits than the precision allows, or bad syntax gives `VALUE_INVALID`. Never rounded. Startup rejects decimal without a valid precision and scale. |
| `int` with `date` | Trim, `YYYY-MM-DD`, days since 1970-01-01. | A time, offset or invalid date (`2026-02-30`) gives `VALUE_INVALID`. |
| `int` with `time-millis`, `long` with `time-micros` | Trim, `hh:mm[:ss[.fraction]]` without offset, time since midnight. Discard finer fractional digits. | An offset or invalid time gives `VALUE_INVALID`. |
| `string` with `uuid` | Trim, 8-4-4-4-12 hex digits; kept as sent (case preserved). | Other text, including braces or no hyphens, gives `VALUE_INVALID`. |
| `enum` | Trim and match a symbol exactly | Unknown symbol gives `VALUE_INVALID`. |
| `bytes` | UTF-8 bytes of the text | No base64 decoding. |
| Other logical types, `fixed` | Not supported. | Startup fails, naming the field: for example `timestamp-nanos`, `duration`, `decimal` on `fixed`, or a logical type on the wrong base type (`date` on `long`). |
| Record | Map fields recursively. Use `#text` for own text beside attributes. An empty element (`<extensions/>`) is a record with every field absent. | Wrong shape or split text gives `SHAPE_INVALID`. |
| Array | Each repeated occurrence becomes one item. Wrap a singleton in a one-item array. | A missing array follows the normal missing-field rule. |
| Map | One container with named entries. Parse each entry by the map value type. | Empty container gives an empty map, including nullable maps. Text or multiple containers give `SHAPE_INVALID`. |
| Union | Try non-null branches in schema order. The first successful conversion wins. | If all fail, return the last conversion error. A null branch permits null. |
| Missing | Use the Avro default first, then null if permitted. | Otherwise `FIELD_MISSING`. |
| Empty | An element with attributes but no children or text supplies an empty scalar. With `empty-as-null: true`, a zero-length value in a nullable union gives null unless it has a map branch. With false, an empty element for a record field gives a record whose fields take their defaults or null. | With false, parse normally. A string stays empty. An empty number or timestamp fails unless another branch accepts it. |

## Startup checks

The app validates the route structure, fetches the latest schema per output
subject, then builds each converter. A failure here stops startup. There is no
input message to put on the DLQ. ValidateRoutes checks routes and schemas with
local files. It collects independent problems and prints a hint on each line.

For inputs up to 1 MiB including key and headers, the producer defaults to
`max.request.size=1179648` bytes (128 KiB extra for DLQ headers and framing).
The app never truncates XML to fit. Set `GRAXA_PRODUCER_MAX_REQUEST_SIZE` in bytes
to override the limit. Keep the DLQ topic's `max.message.bytes` (1,179,648
here) at least as large. Startup requires DescribeConfigs on the DLQ and
stops if the effective topic limit is too small. Offline validation skips this check.
Output topics are checked per record: see `OUTPUT_TOO_LARGE`.

### Reading an error

The tables give message templates. Replace angle-bracket names with actual
values. Indexes start at zero.

- `<route>` means `route <from>`. With no input name, diagnostics use `routes[<i>]`.
- `<case>` means `<route> cases[<i>]`. `<source>` means a direct route or a case.
- `<edge>` means `<source> -> <to>`. A missing destination leaves out the arrow.
- For schema errors, the app prefixes the message with `<from> -> <to>: `.
  ValidateRoutes uses `<edge>: ` and adds an `ERROR` label and a repair hint.
  A close schema field can add `. Did you mean <name>?`.
- `<path>` in a schema message begins with the Avro record name. Dots separate
  fields. `[]` indicates an array item and `{}` a map value.

| Condition | Startup message |
|---|---|
| Document is not an object | `expected a routes configuration object` |
| Missing or blank application ID | `applicationId is required` |
| Missing or blank DLQ topic | `dlqTopic is required` |
| Missing or empty route list | `routes is empty` |
| Missing input or null route | `routes[<i>] needs from` |
| Invalid Kafka topic name | `<field> invalid Kafka topic '<name>'` followed by the reason. Case diagnostics include the case index. |
| Reused input | `duplicate from: <from>` |
| DLQ used as input | `DLQ used as input: <from>` |
| Direct settings on a conditional route | `<route> cannot mix to/recordPath/rename/unknown-fields/empty-as-null with select/cases` |
| Blank selector, missing cases or empty list | `<route> needs select and nonempty cases` |
| Bad selector pointer | `<route> select invalid JSON Pointer: <value>` |
| Missing or blank destination | `<source> needs to` |
| An output is an input or the DLQ | `<edge> overlaps input or DLQ` |
| Unknown mode or invalid capture field name | `<edge> invalid unknown-fields: expected drop, strict or capture:<field>` |
| Bad record pointer | `<edge> recordPath invalid JSON Pointer: <value>` |

| Case problem | Startup message |
|---|---|
| Null case | `<case> needs a case` |
| Matcher supplied as null | `<case> <key> cannot be null` |
| No matcher or several matchers | `<case> needs exactly one of equals, prefix, matches, in, default` |
| Whitespace or blank literal | `<case> <key> needs a nonblank, trimmed value` where the key is `equals`, `prefix` or `in[<i>]` |
| Duplicate exact value | `<case> duplicate equals: <value>` |
| Empty list | `<case> in needs a nonempty list` |
| Blank or non-string pattern | `<case> matches needs a nonblank regex` |
| False default | `<case> default must be true` |
| Early default, including the first of two defaults | `<case> default must be last` |
| Covered by earlier cases, warning only | `<case> is unreachable: earlier cases cover every match. Move it earlier or remove it` |

| Schema problem | Converter message |
|---|---|
| Non-record root | `schema must be a record: <fullName>` |
| Fixed or unsupported logical type | `<path>: unsupported fixed`, `<path>: unsupported logicalType <name>` |
| Logical type on the wrong base type | `<path>: logicalType date must annotate int, not long` |
| Decimal without a valid precision and scale | `<path>: decimal needs precision >= 1 and 0 <= scale <= precision` |
| Capture field missing from root | `unknown-fields capture field missing: <field>` |
| Wrong capture type | `unknown-fields capture field <field> must be a map<string> or nullable map<string>` |
| Unknown key in rename | `unknown rename field: <field>` |
| Null, blank or untrimmed XML name | `rename <field>: XML name must be non-blank, without spaces around it` |
| Invalid reserved name | `rename <field>: only #text is supported as a reserved XML name` |
| Text mapped to a record, array, map or union containing one | `<path>: #text requires a scalar field` |

### Parser and registry diagnostics

The YAML parser, RE2 regex compiler, Avro parser and registry client include
input-specific details. Their wording can vary by library version. These are
the relevant forms for the current build.

| Problem | Diagnostic or action |
|---|---|
| Duplicate YAML key | Startup reports `Duplicate field '<key>'` plus its location. ValidateRoutes reports `line <n> duplicate key <pointer>. Keep only one value`. |
| Unknown YAML key | `Unrecognized field "<key>" (class <class>), not marked as ignorable`. Remove it or move it to the correct level. |
| Wrong type for a key | `routes.schema.json` with the YAML path and expected type, or `Cannot deserialize value of type` or `Cannot coerce` followed by the types and offending input. For example, `empty-as-null` and `default` take booleans. |
| Invalid regex | `<case> matches: Invalid RE2 regex` followed by the syntax error. |
| Missing local schema | `missing schema for <subject>. Supply <subject>.avsc or a Schema with spec.name <subject> and its ConfigMap` |
| YAML reference cannot be resolved | `<subject>: supply ConfigMap <ref> with data.schema` |
| Local definitions disagree | `conflicting schemas for <subject>. Align <file> and ConfigMap <ref>` |
| Missing registered schema or registry access | The registry client reports the lookup or connection error. Verify the latest version of `<to>-value` and read access. |

## From DLQ reason to config change

Browse messages with [graxa-dlq](../graxa-dlq/README.md), which needs read access to the DLQ.
Re-drive is disabled while `dlqs[].allowed-targets` is empty. Configure each XML
input and grant graxa-dlq Write and Describe on that topic before replaying
(see its README).

In graxa-dlq, open **Messages**, select the
**DLQ topic**, then filter **Reason** by the code below. Open a row to see the
error, original XML and headers. Use `__dlq.graxa.errors.exception.message` for
the exact path and `__dlq.graxa.errors.target.topic` for the chosen destination
when known. Check the original topic, partition and offset before replaying.

| Reason filter | What to look for | Fix before re-drive | Worked input |
|---|---|---|---|
| `XML_MALFORMED` | Invalid UTF-8, conflicting encoding declaration, undeclared entity, truncated XML, a second root or a null value | Fix the sender and publish corrected XML. Replaying broken bytes repeats the failure. | 4, `broken.xml` |
| `SELECTOR_MISSING` | Missing or blank selector, no target | Fix `select` or the producer. A default cannot supply a selector. | 3, `missing.xml` |
| `SELECTOR_REPEATED` | Multiple values or a repeated parent | Choose a unique scalar or change the producer. | 3, `repeated.xml` |
| `SELECTOR_UNKNOWN` | Valid value that missed every case | Add a case or a safe final default. | 2, `sample.xml` |
| `RECORD_PATH_NOT_FOUND` | Selected envelope path absent | Point `recordPath` at the actual record. Check repeated versus single elements. | 4, `path.xml` |
| `FIELD_MISSING` | Required Avro field and missing XML name | Correct `rename`, fix the producer or use a compatible default. | 4, `required.xml` |
| `VALUE_INVALID` | Field path and failing number, boolean, time or symbol | Correct the source format or use a compatible schema. | 4, `invalid.xml` |
| `SHAPE_INVALID` | A split text node, object instead of a scalar, or invalid map | Use a record, array or `#text` when appropriate. Have the producer remove split text. | 5, `mixed.xml` |
| `UNKNOWN_FIELDS` | Sorted XML paths omitted by the strict schema | Add optional fields or choose capture. Use drop only for data you can discard. | 6, `sample.xml` |
| `KEY_MISSING` | The `key` pointer in the message, absent or blank | Fix `key` or the producer. | 8, `missing.xml` |
| `KEY_REPEATED` | The `key` pointer reaching several values | Choose a unique scalar for the key. | 8, `repeated.xml` |
| `OUTPUT_TOO_LARGE` | The record's size and the destination's limit, in the message | Raise the output topic's `max.message.bytes` and, if needed, `GRAXA_PRODUCER_MAX_REQUEST_SIZE` (then keep the DLQ topic's `max.message.bytes` at least as large, or startup stops), or capture less. Dry-run applies the capture limit but not the exact size check. | none: it needs a record over 1 MiB |

Run ValidateRoutes and DryRun on the original XML. Roll out the reviewed fix
and restart to pick up schema changes. Re-drive a small selection to the original
`from` topic and verify the output before continuing. Re-drive keeps the original
key and XML. It cannot repair the payload. If the row is blocked, check the input
allow-list and write permissions. If a reason is missing from the filter, check
`dlqs[].reasons`, especially `UNKNOWN_FIELDS`, `KEY_MISSING` and `KEY_REPEATED`.

## Writing or updating a config

Start from sample XML files or the input topic name, the target topic name,
the desired `unknown-fields` mode, and any existing schema and route. Identify
values with leading zeros, time fields and routing rules. Supply credentials
through the environment and keep passwords out of files and prompts. A coding
assistant can follow the same steps.

1. **Sample.** From `graxa-convert/`, use a dedicated scratch directory.
   Topic mode needs live read access. The file alternative runs offline.
   Create the directory first. Choose one sample source below. Keep separate
   XML samples for DryRun.

```bash
work=$(mktemp -d)
```

Sample a live topic with read access ([connection settings](#suggestschema-against-a-live-topic)).

```bash
scripts/suggest-schema.sh --topic logistics.shipment-events.xml --count 500 \
  --to logistics.shipment-events --timestamps --unknown-fields capture:extras --out "$work"
```

Alternatively, use the example samples offline.

```bash
scripts/suggest-schema.sh --from logistics.shipment-events.xml --to logistics.shipment-events \
  --timestamps --unknown-fields capture:extras --out "$work" ../examples/logistics/samples
```

When the format has an XSD, start from it and add samples only to fill its open
parts. See [Schema from an XSD](#schema-from-an-xsd).

```bash
scripts/suggest-schema.sh --xsd ../examples/logistics/xsd/shipment-event.xsd --root ShipmentEvent \
  --wildcard-elements single --array-fields seal --from logistics.shipment-events.xml \
  --to logistics.shipment-events --unknown-fields capture:extras \
  --out "$work" ../examples/logistics/samples
```

2. **Review.** Read `report.txt` and `logistics.shipment-events-value.avsc`. Check field
   presence, examples, widened types, collisions, arrays, timestamps and renames.
   Keep identifiers and versions as strings. Use `--string-fields code,zip` for
   additional names. Preserve the existing record identity during evolution with
   `--base existing.avsc`. Add only optional fields with null defaults. Resolve
   incompatible observations before rollout.
3. **Choose a policy.** Capture is useful for evolving data such as carrier
   extensions. Use strict when every unexpected value needs review, as for payments.
   Use drop only when loss is acceptable. If the choice changes, regenerate the
   proposal with the new mode. Keep `empty-as-null: false` to preserve empty strings.
4. **Build a complete route.** For a new scratch config, add the required
   top-level settings to the generated snippet. For an existing app merge
   only the appropriate route into its list. Keep its `select: '@root'` case so
   foreign documents go to the DLQ, and list `SELECTOR_UNKNOWN` in graxa-dlq's
   `dlqs[].reasons`. Keep the existing application ID.
   For a split, follow [example 7](#7-split-a-carrier-feed-by-event-type) once per destination.

```bash
cp "$work/routes.yaml" "$work/check.yaml"
printf '\napplicationId: shipment-check\ndlqTopic: xml-dead\n' >> "$work/check.yaml"
```

5. **Validate and replay locally.** Use the complete file. Check both individual
   outputs and the summary. Investigate missing values and unexpected paths.

```bash
scripts/validate-routes.sh "$work/check.yaml" --schemas "$work"
scripts/dry-run.sh "$work/check.yaml" --schemas "$work" --from logistics.shipment-events.xml \
  ../examples/logistics/samples/01-vessel-departure-actual.xml
scripts/dry-run.sh "$work/check.yaml" --schemas "$work" --from logistics.shipment-events.xml \
  --summary ../examples/logistics/samples
```

6. **Review before publishing.** Check each item with the owner of the deployment.

   - Register the schema under the subject `<to>-value`, keeping the real topic
     spelling (see [Publishing the schema](#publishing-the-schema)).
   - Create the input, output and DLQ topics. Confirm access control lists (ACLs)
     for input reads, output and DLQ writes, consumer group access and transactions.
     The app's principal also needs **DescribeConfigs** on the DLQ for the startup
     size check and, recommended, on each output topic (its `max.message.bytes`;
     without it the app assumes `max.request.size`). See the [full ACL list](README.md#kafka-permissions).
   - Check graxa-dlq's settings for the correct queue. Set
     `dlqs[].allowed-targets` to the XML input topics. Include every current
     reason in `dlqs[].reasons`. Never re-drive XML directly to an Avro output.
   - Validate the complete merged file against all destination schemas.
     Keep sample reports, credentials and scratch files out of version control.

7. **Roll out.** Register the schema and create topics and ACLs first. Confirm
   the latest `<to>-value` version before the route goes live. Roll out the route
   and restart the app for a schema-only change. Keep the previous version
   registered during rollout. Check the startup schema version and ID,
   output keys, converted values and DLQ counts.

### Choosing the Avro contract

For a new stream, set `--name ShipmentEvent --namespace com.example.logistics`. Otherwise
the selected element (by default the XML root) supplies the record name (made Avro-safe)
with no namespace. Two subjects may both contain `ShipmentEvent`. The app looks up schemas
by topic subject, so that alone causes no routing or registration conflict. Give different
record shapes distinct full names if consumers generate classes together or combine schemas.
Keep a published full name stable for readers.

Leave fields optional with null defaults when producers vary or the sample
is small. For a new contract use `--required-if-always-present` if producers
guarantee fields like `eventId`, `eventType` and `occurredAt`. Review **every** inferred
required field, including nested fields. A constant in a sample can disappear
tomorrow. Make incidental fields optional before publishing. Missing required
values without defaults cause `FIELD_MISSING` after routing. A missing selector
fails earlier. New required fields without defaults also prevent readers from
reading old records. With `--base` the tool adds only optional fields.

### Publishing the schema

The app never registers schemas (`auto.register.schemas=false`): register each
reviewed `<subject>.avsc` before the route goes live, with the tool your platform uses.
Merge reviewed route settings into the app's routes file separately. Leave the
snippet, report and local samples in scratch space.

```bash
# Schema Registry REST API, e.g. against the local docker compose
jq -n --rawfile s logistics.shipment-events-value.avsc '{schema: $s}' |
  curl -sf -X POST -H 'Content-Type: application/vnd.schemaregistry.v1+json' --data @- \
    http://localhost:8081/subjects/logistics.shipment-events-value/versions
```

With Confluent for Kubernetes, add `--cfk` to get `<subject>.yaml` with a
ConfigMap and a `Schema` resource. ValidateRoutes and DryRun read either format.

| Generated setting | Why it is there and when to change it |
|---|---|
| `spec.name` and `data.configRef` | The subject is `<to>-value`. The reference must point at the ConfigMap containing the Avro definition. Kubernetes resource names are lower case with dashes for underscores; check normalized names for collisions. |
| `compatibilityLevel: BACKWARD` | New readers must read the previous writer schema. Change only to match an agreed consumer compatibility policy. |
| `disable-hard-delete-schema` | Protects historical schemas when the resource is removed. |
| No `schemaRegistryRest` | CFK uses the Schema Registry in the same namespace. Add `spec.schemaRegistryRest` (endpoint, TLS and authentication) for another one. |

## SuggestSchema CLI options

Check the [JDK, Gradle and cache prerequisites](#graxa-convert-configuration) first.

Run `scripts/suggest-schema.sh --help` for usage. The other two wrappers also accept
`--help`. For file input, pass XML files or directories. Files follow argument
order. Directories contribute `.xml` files recursively in sorted path order.
Use one selected element name per run. Fields follow first observation order.
`report.txt` lists generated name changes, including field mappings, record
names and collisions such as `Order -> Order2`. Text alongside attributes uses
lower camel case, for example `Note` becomes `noteText` and `reference` becomes
`referenceText`. Check the corresponding `"#text"` renames.

| Option | Meaning and default |
|---|---|
| `--topic logistics.shipment-events.xml`, `--count 500` | Read committed records with no group or commits. Count defaults to 500. Do not combine with file inputs. |
| `--record-path /Body/Order` | Same JSON Pointer as `recordPath`. Default is the whole envelope. A missing path or an unindexed repeated group in a selected sample stops inference. |
| `--select /eventType` | Use a route selector (including `@root`) with one or more ordered matchers. Infer and verify only samples reaching the last case. |
| `--equals x`, `--prefix TRANSPORT.`, `--matches 'TRANSPORT\..*'`, `--in x,y` | Same case-sensitive literal, prefix, full RE2 regex and membership rules as routes. Separate list entries with commas without spaces. Repeat preceding matchers in route order to exclude their matches. |
| `--default` | Append a fallback after the supplied matchers. Missing, repeated or invalid selectors never reach it. The report counts selector failures. Zero selected samples fails the run. |
| `--from logistics.shipment-events.xml` | Set the file-mode input topic. Default is `sample-xml`. In topic mode the topic supplies it. |
| `--to logistics.shipment-events` | Choose a distinct Kafka destination. The default lowercases the input, replaces underscores with dashes and appends `-avro`. |
| `--name ShipmentEvent`, `--namespace com.example.logistics` | Override the root record name and namespace. Defaults to the selected element’s Avro-safe local name and no namespace. Omit both with `--base`. |
| `--timestamps` | Infer timestamp-millis for ISO-8601 values with offsets, and `date` for `YYYY-MM-DD` values. Otherwise keep them as strings. |
| `--string-fields code,zip` | Keep additional names as strings. Defaults already protect `uid`, `id`, `mmsi`, `imo`, `callsign`, `version` and names ending in `Id`, `_id`, `Version` or `_version`. |
| `--unknown-fields capture:extras` | Set the route policy. Default is drop. Capture adds an optional string map. |
| `--required-if-always-present` | Require a field only when present in every message and parent instance. Default is optional with a null default. With `--xsd` it applies only to fields the XSD does not declare. |
| `--xsd ../examples/logistics/xsd/shipment-event.xsd` | Take types, arrays and optionality from an XSD instead of the samples. Samples become optional. See [Schema from an XSD](#schema-from-an-xsd). |
| `--root ShipmentEvent` | The XSD's global element the documents start with. Defaults to the root of the first sample that parses, or to the only possible root of the XSD. Needs `--xsd`. |
| `--required-from-xsd` | Require what the XSD requires (`use="required"`, `minOccurs` of at least 1, outside a choice). Default: every field optional, so a producer that omits a required value still converts. Needs `--xsd`. |
| `--wildcard-elements array\|single` | How elements admitted by an expanded `xs:any` repeat. The XSD cannot say, so the default is `array`, which never rejects a repeated element. Needs `--xsd`. |
| `--array-fields seal`, `--single-fields vessel` | Override repetition by XML name, with or without `--xsd`. An array also accepts a single element. A single record rejects a repeated one (`SHAPE_INVALID`). The report warns about overrides that match nothing. |
| `--base existing.avsc` | Preserve existing types, names and fields. Only add optional fields. Report conflicts for review. |
| `--out /tmp/shipments` | Create the directory and overwrite same-named files (except the protected base schema). Other files remain. Without this option print the sections to stdout. |
| `--cfk` | Also write `<subject>.yaml`: a Confluent for Kubernetes ConfigMap and `Schema` resource for the subject. See [Publishing the schema](#publishing-the-schema). |

For every matcher, including default, the report counts selected and excluded
samples. Exclusions include earlier case matches and selector outcomes such as
`SELECTOR_UNKNOWN` or `SELECTOR_MISSING`. Fewer than five selected samples
trigger a warning. Zero stops inference.

A malformed sample is skipped and counted (the report names the first one), because
one broken message on a topic says nothing about the structure. With `--xsd`, samples
whose root differs from `--root` are skipped and counted too. Without `--xsd`, samples
with different roots still stop the run: use `--select '@root'` to pick one.

Without `--select`, the generated route selects `'@root'` with a single case equal
to the root element (`equals: ShipmentEvent`). The schema describes that element only, so a
document with another root goes to the DLQ as `SELECTOR_UNKNOWN` instead of becoming
a record of nulls. With `--select`, the route is a direct snippet to combine into your
own cases, as in [example 7](#7-split-a-carrier-feed-by-event-type).

Filtering happens **after** sampling. Increase `--count` for rare cases. Kafka offsets are local to each partition. The sampler takes up to the last N
committed records per partition. It selects the newest N by Kafka timestamp,
breaking ties by partition and offset, then processes the selection oldest first.
The report includes example values. Treat it with the same care as the input.

### Schema from an XSD

Samples show what producers sent so far. An XSD says what they may send. With
`--xsd` the declared structure decides each field's type, whether it is an array
and whether it may be missing, so a schema does not depend on how varied the samples
were: a `seal` that repeats only on some containers, or a `setpoint="5"` that looks like an
integer, no longer sends later messages to the DLQ. The example shipment event XSD is in
[`../examples/logistics/xsd/`](../examples/logistics/xsd/): an entry schema that includes the
carrier extensions and imports common types from another namespace.

```bash
scripts/suggest-schema.sh --xsd ../examples/logistics/xsd/shipment-event.xsd --root ShipmentEvent \
  --wildcard-elements single --array-fields seal --unknown-fields capture:extras \
  --out "$work" ../examples/logistics/samples
```

| XSD | Avro |
|---|---|
| `xs:boolean` | `boolean` |
| `xs:int`, `xs:short`, `xs:byte`, `xs:unsignedShort`, `xs:unsignedByte` | `int` |
| `xs:long`, `xs:unsignedInt`; `xs:integer` and its unbounded subtypes | `long` (the report flags unbounded integers: values beyond 64 bits go to the DLQ) |
| `xs:float`, `xs:double` | `float`, `double` (`INF` and `NaN` are rejected, as for every float) |
| `xs:decimal` with `totalDigits` | exact `decimal` on `bytes`, precision = `totalDigits`, scale = `fractionDigits` (0 if absent) |
| `xs:decimal` without `totalDigits` | `double`, with a report line: the precision is unknown. For amounts, change the field to a `decimal` with your precision. |
| `xs:dateTime` | `timestamp-millis` (a value without a time zone is rejected with `VALUE_INVALID`; use `local-timestamp-millis` or `--string-fields` for such a field) |
| `xs:date` | `date` (a value with a time zone such as `2026-12-16Z` is rejected; use `--string-fields` for such a field) |
| `xs:time` | `time-millis` (same rule for time zones) |
| Everything else (`xs:string`, `xs:anyURI`, lists, enumerations) | `string`. Enumerations stay strings because a new Avro enum symbol breaks compatibility. |
| Union of simple types | The common type, `double` for mixed numbers, otherwise `string` |
| `maxOccurs` above 1, or an element repeated in the content model | Array |
| Simple content with attributes, or mixed content | Record with a `"#text"` field (`priceText`, `referenceText`) |
| `xs:choice` | Every branch optional |
| Type derivation (`xs:extension`, `xs:restriction`), groups, `xs:include`, `xs:import` | Resolved and flattened into the record |
| `xs:annotation/xs:documentation`, facets, attribute defaults | The field's `doc`, for example `XSD xs:decimal >= -90.0, <= 90.0` |

**Wildcards.** The example declares a shipment event's `extensions` as `xs:any`:
`vessel`, `seal`, `temperature` and the other carrier extensions are separate global elements. The outermost lax or strict `xs:any` on a path
admits the schema set's global elements that no declaration references, except its
own ancestors. Elements admitted that way do not expand their own wildcards; that
would recurse through the whole schema set. How often each admitted element occurs
is unknown, hence `--wildcard-elements` and `--array-fields`.

**Samples with an XSD.** Samples never change a declared type or remove a field.
Where the XSD is open (an unexpanded `xs:any`, `processContents="skip"`,
`xs:anyAttribute`, `xs:anyType`), names seen in samples are added with inferred
types, such as a telematics vendor's `geofence` element or a `probeId` attribute on `temperature`. Where it is closed,
an undeclared name is reported as `not in XSD ... left to unknown-fields`, and the
route's `unknown-fields` mode decides. The report's `incompatible samples` lines
count samples the proposed schema would reject. Samples that repeat an element the
XSD allows once make it an array, and the report says so.

**Limits.** A recursive type is cut where it repeats (left to `unknown-fields`). An
element with the name of an attribute of the same parent keeps the attribute.
Substitution groups are not expanded. Schema locations must be local files: the
tool refuses `http:` and other URLs, so it never fetches a schema over the network.
The XSD is a reference for the schema, not a validator: a message that converts is
not checked against the XSD's ranges or patterns.

## SuggestSchema against a live topic

Sampling only reads Kafka: a principal with Read and Describe on the input topic is
enough. File mode needs no credentials. The connection uses the same settings as the
app: Kafka client properties from `GRAXA_KAFKA_<PROPERTY>` environment variables or a
properties file named by `GRAXA_KAFKA_CONFIG_FILE`. See
[Authentication](README.md#authentication) for SASL/PLAIN, SCRAM, OAuth and mTLS.

```bash
# Local docker compose (no authentication)
GRAXA_KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
  scripts/suggest-schema.sh --topic logistics.shipment-events.xml --count 500 --out /tmp/shipments

# Any cluster: keep the secrets in a properties file outside the repository
GRAXA_KAFKA_CONFIG_FILE=$HOME/.graxa/reader.properties \
  scripts/suggest-schema.sh --topic logistics.shipment-events.xml --count 500 --out /tmp/shipments
```

The sampler uses no consumer group and commits nothing. The wrappers disable shell
tracing; keep it off in the calling shell too if you expand secrets on the command line.

## ValidateRoutes and DryRun offline

Use a complete routes file. A generated snippet needs the application's
`applicationId` and `dlqTopic` before validation. Neither tool needs cluster
credentials. Both check the raw YAML against the bundled [routes.schema.json](routes.schema.json), then check routing rules and every destination against its Avro schema. One ValidateRoutes invocation covers all three checks. They cannot verify live topics,
permissions, or the registered schema version.

```bash
scripts/validate-routes.sh ../examples/routes.yaml --schemas ../examples/schemas
scripts/dry-run.sh ../examples/routes.yaml --schemas ../examples/schemas \
  --from logistics.shipment-events.xml ../examples/logistics/samples/01-vessel-departure-actual.xml
scripts/dry-run.sh ../examples/routes.yaml --schemas ../examples/schemas \
  --from logistics.shipment-events.xml --summary ../examples/logistics/samples ../examples/logistics/invalid
```

The schema directory holds `<to>-value.avsc` files (or `<to>.avsc` as a fallback),
or Confluent for Kubernetes YAML manifests (as written by `--cfk`). For YAML the tools match `Schema.spec.name` to
`<to>-value`, then follow `spec.data.configRef` to the ConfigMap's `data.schema`.
Keep both resources in the same directory. If both formats exist they must agree.
The lookup uses filenames and the Schema resource's subject, not the Avro record name.

ValidateRoutes exits 0 for a valid config and 1 for errors. It prints one diagnostic
per line to stderr. It skips schema lookup for invalid destination names and
continues checking other destinations. It suggests close schema names. If YAML syntax prevents parsing, fix that error and rerun. Unreachable cases are warnings. Case indexes start at zero.
**A default catches unknown selector values. A missing selector still produces
`SELECTOR_MISSING`.** Repeated selectors still produce `SELECTOR_REPEATED`.

DryRun accepts files and directories in argument order. Each directory expands
recursively to files with a case-insensitive `.xml` extension, sorted by path.
DryRun writes one JSON object per input file to stdout. `file` echoes the path as given, including directory components. It shows the selected topic
when known. For conditional routes, it shows the selector and the matched case and
matcher when available. By default records and nullable fields use plain JSON.
Timestamps appear as UTC ISO-8601 strings. Add `--avro-json` for Avro union tags
like `{"string":"NRSL"}` and numeric epoch timestamps. Capture results also appear in a plain
`extras` object, regardless of the configured map field name. DLQ results show
`reason` and `message` with the same UTF-8 limit as the app. They do not stop the
run. DryRun exits 0 after processing the samples, even for DLQ results. Bad arguments,
invalid configuration or unreadable files give exit code 1.

With `--summary`, one JSON object replaces the per-file results. It contains
`files`, successful counts by topic in `destinations`, DLQ counts in `reasons`
and path frequencies in `unknownFields`. The path counts include all three modes,
even paths omitted from a long strict-mode message. Files that fail before the
unknown-field check contribute no paths.

## Worked examples

With the [build prerequisites](#graxa-convert-configuration) ready, use a fresh directory per example.
Save the blocks under the filenames shown. The Avro schemas are complete. Use the
directory itself as `--schemas .`. The last block for each input is the exact default
DryRun output. Run these commands from that directory, with `TOOLS` set to the absolute
path of `graxa-convert/scripts`. Replace the filename for the other inputs. Example 7
uses `--from carrier-feed`. DryRun prints `key` only when the route takes it from the XML.

```bash
"$TOOLS/validate-routes.sh" routes.yaml --schemas .
"$TOOLS/dry-run.sh" routes.yaml --schemas . --from shipments-xml sample.xml
```

The tests read these blocks directly. They check the JSON Schema, run
ValidateRoutes, run DryRun on each XML file and compare the entire result.

### 1. Direct route with capture

The route always selects `shipments`. The schema knows the event ID and type.
Capture keeps the vessel's IMO number as a string.

**`routes.yaml`**

```yaml
applicationId: shipment-check
dlqTopic: xml-dead
routes:
  - from: shipments-xml
    to: shipments
    unknown-fields: capture:extras
    empty-as-null: false
```

**`shipments-value.avsc`**

```json
{"type":"record","name":"Event","fields":[
    {"name":"eventId","type":"string"},
    {"name":"eventType","type":"string"},
    {"name":"extras","type":["null",{"type":"map","values":"string"}],"default":null}
]}
```

**`sample.xml`**

```xml
<ShipmentEvent eventId="007" eventType="TRANSPORT.DEPA.ACT"><extensions><vessel imo="9811000"/></extensions></ShipmentEvent>
```

**`sample.xml.json`**

```json
{"file":"sample.xml","to":"shipments","record":{"eventId":"007","eventType":"TRANSPORT.DEPA.ACT","extras":{"extensions.vessel.@imo":"9811000"}},"extras":{"extensions.vessel.@imo":"9811000"}}
```

### 2. The same event without a matching case

The selector exists, but neither matcher accepts `TRANSPORT.DEPA.ACT`. No destination
was selected, so neither capture map is used.

**`routes.yaml`**

```yaml
applicationId: shipment-check
dlqTopic: xml-dead
routes:
  - from: shipments-xml
    select: /eventType
    cases:
      - equals: TRANSPORT.ARRI.ACT
        to: arrivals
        unknown-fields: capture:extras
      - in: [EQUIPMENT.LOAD.ACT, EQUIPMENT.DISC.ACT]
        to: equipment
        unknown-fields: capture:extras
```

**`arrivals-value.avsc`**

```json
{"type":"record","name":"Arrival","fields":[
    {"name":"eventId","type":"string"},
    {"name":"eventType","type":"string"},
    {"name":"extras","type":["null",{"type":"map","values":"string"}],"default":null}
]}
```

**`equipment-value.avsc`**

```json
{"type":"record","name":"EquipmentMove","fields":[
    {"name":"eventId","type":"string"},
    {"name":"eventType","type":"string"},
    {"name":"extras","type":["null",{"type":"map","values":"string"}],"default":null}
]}
```

**`sample.xml`**

```xml
<ShipmentEvent eventId="007" eventType="TRANSPORT.DEPA.ACT"><extensions><vessel imo="9811000"/></extensions></ShipmentEvent>
```

**`sample.xml.json`**

```json
{"file":"sample.xml","select":"/eventType","selector":"TRANSPORT.DEPA.ACT","reason":"SELECTOR_UNKNOWN","message":"no case for selector /eventType"}
```

### 3. Split by prefix with a default

The specific prefix wins before the default. Compare the unknown value,
missing attribute and repeated child elements below.

**`routes.yaml`**

```yaml
applicationId: shipment-check
dlqTopic: xml-dead
routes:
  - from: shipments-xml
    select: /eventType
    cases:
      - prefix: TRANSPORT.DEPA.
        to: departures
      - default: true
        to: other
```

**`departures-value.avsc`**

```json
{"type":"record","name":"Departure","fields":[
    {"name":"eventId","type":"string"},
    {"name":"eventType","type":"string"}
]}
```

**`other-value.avsc`**

```json
{"type":"record","name":"Event","fields":[
    {"name":"eventId","type":"string"},
    {"name":"eventType","type":"string"}
]}
```

**`sample.xml`**

```xml
<ShipmentEvent eventId="007" eventType="TRANSPORT.DEPA.EST"/>
```

**`sample.xml.json`**

```json
{"file":"sample.xml","select":"/eventType","selector":"TRANSPORT.DEPA.EST","case":0,"matcher":{"prefix":"TRANSPORT.DEPA."},"to":"departures","record":{"eventId":"007","eventType":"TRANSPORT.DEPA.EST"}}
```

**`other.xml`**

```xml
<ShipmentEvent eventId="008" eventType="SHIPMENT.DLVD.ACT"/>
```

**`other.xml.json`**

```json
{"file":"other.xml","select":"/eventType","selector":"SHIPMENT.DLVD.ACT","case":1,"matcher":{"default":true},"to":"other","record":{"eventId":"008","eventType":"SHIPMENT.DLVD.ACT"}}
```

**`missing.xml`**

```xml
<ShipmentEvent eventId="009"/>
```

**`missing.xml.json`**

```json
{"file":"missing.xml","select":"/eventType","selector":null,"reason":"SELECTOR_MISSING","message":"missing selector /eventType"}
```

**`repeated.xml`**

```xml
<ShipmentEvent eventId="010"><eventType>a</eventType><eventType>b</eventType></ShipmentEvent>
```

**`repeated.xml.json`**

```json
{"file":"repeated.xml","select":"/eventType","selector":null,"reason":"SELECTOR_REPEATED","message":"repeated selector /eventType"}
```

### 4. Envelope, renamed attribute and timestamp

Read the first of two repeated events inside a batch envelope. The timestamp
uses a UTC offset. The other samples exercise the record and field checks.

**`routes.yaml`**

```yaml
applicationId: shipment-check
dlqTopic: xml-dead
routes:
  - from: shipments-xml
    to: milestones
    recordPath: /events/ShipmentEvent/0
    rename: {carrierScac: carrier-scac}
```

**`milestones-value.avsc`**

```json
{"type":"record","name":"Milestone","fields":[
    {"name":"eventId","type":"string"},
    {"name":"carrierScac","type":["null","string"],"default":null},
    {"name":"occurredAt","type":{"type":"long","logicalType":"timestamp-millis"}}
]}
```

**`sample.xml`**

```xml
<Batch><events><ShipmentEvent eventId="1" carrier-scac="NRSL" occurredAt="2026-12-16T16:00:00+01:00"/><ShipmentEvent eventId="2"/></events></Batch>
```

**`sample.xml.json`**

```json
{"file":"sample.xml","to":"milestones","record":{"eventId":"1","carrierScac":"NRSL","occurredAt":"2026-12-16T15:00:00Z"}}
```

**`path.xml`**

```xml
<Batch><events/></Batch>
```

**`path.xml.json`**

```json
{"file":"path.xml","to":"milestones","reason":"RECORD_PATH_NOT_FOUND","message":"recordPath /events/ShipmentEvent/0 not found"}
```

**`required.xml`**

```xml
<Batch><events><ShipmentEvent eventId="1"/><ShipmentEvent eventId="2"/></events></Batch>
```

**`required.xml.json`**

```json
{"file":"required.xml","to":"milestones","reason":"FIELD_MISSING","message":"Milestone.occurredAt: missing (element/attribute 'occurredAt')"}
```

**`invalid.xml`**

```xml
<Batch><events><ShipmentEvent eventId="1" occurredAt="yesterday"/><ShipmentEvent eventId="2"/></events></Batch>
```

**`invalid.xml.json`**

```json
{"file":"invalid.xml","to":"milestones","reason":"VALUE_INVALID","message":"Milestone.occurredAt: invalid timestamp-millis \"yesterday\" (expected an ISO-8601 date-time with Z or an offset)"}
```

**`broken.xml`**

```xml
<Batch>
```

**`broken.xml.json`**

```json
{"file":"broken.xml","to":"milestones","reason":"XML_MALFORMED","message":"XML parsing failed: com.fasterxml.jackson.core.JsonParseException: Unexpected EOF; was expecting a close tag for element <Batch>\n at [row,col {unknown-source}]: [2,0]\n at [Source: (io.graxa.convert.XmlContent); line: 2, column: 1]"}
```

### 5. Element text with attributes

Select by the root name using a full regular expression. Each reference
becomes a record. The second input splits text around a child.

**`routes.yaml`**

```yaml
applicationId: shipment-check
dlqTopic: xml-dead
routes:
  - from: shipments-xml
    select: '@root'
    cases:
      - matches: 'ShipmentEvent(V[0-9]+)?'
        to: references
        rename: {referenceText: "#text"}
```

**`references-value.avsc`**

```json
{"type":"record","name":"References","fields":[
  {"name":"reference","type":{"type":"array","items":{
    "type":"record","name":"Reference","fields":[
      {"name":"type","type":"string"},
      {"name":"referenceText","type":"string"}
    ]
  }}}
]}
```

**`sample.xml`**

```xml
<ShipmentEvent><reference type="BOL">NRSL224518873</reference><reference type="PO">4500918277</reference></ShipmentEvent>
```

**`sample.xml.json`**

```json
{"file":"sample.xml","select":"@root","selector":"ShipmentEvent","case":0,"matcher":{"matches":"ShipmentEvent(V[0-9]+)?"},"to":"references","record":{"reference":[{"type":"BOL","referenceText":"NRSL224518873"},{"type":"PO","referenceText":"4500918277"}]}}
```

**`mixed.xml`**

```xml
<ShipmentEvent><reference type="BOL">left<x/>right</reference></ShipmentEvent>
```

**`mixed.xml.json`**

```json
{"file":"mixed.xml","select":"@root","selector":"ShipmentEvent","case":0,"matcher":{"matches":"ShipmentEvent(V[0-9]+)?"},"to":"references","reason":"SHAPE_INVALID","message":"References.reference[].referenceText: mixed text and elements"}
```

### 6. Strict mode

Here the same input as example 1 reaches its destination schema.
Strict mode rejects the extra IMO number and names its path.

**`routes.yaml`**

```yaml
applicationId: shipment-check
dlqTopic: xml-dead
routes:
  - from: shipments-xml
    to: shipments
    unknown-fields: strict
```

**`shipments-value.avsc`**

```json
{"type":"record","name":"Event","fields":[
    {"name":"eventId","type":"string"},
    {"name":"eventType","type":"string"}
]}
```

**`sample.xml`**

```xml
<ShipmentEvent eventId="007" eventType="TRANSPORT.DEPA.ACT"><extensions><vessel imo="9811000"/></extensions></ShipmentEvent>
```

**`sample.xml.json`**

```json
{"file":"sample.xml","to":"shipments","reason":"UNKNOWN_FIELDS","message":"Unknown fields: extensions.vessel.@imo"}
```

### 7. Split a carrier feed by event type

Save `sample.xml` and `other.xml` below together. Run once per case against
the same snapshot. For live sampling substitute `--topic carrier-feed --count 500`
for `--from carrier-feed` and remove the filenames. Live runs may see different data.

```bash
"$TOOLS/suggest-schema.sh" --from carrier-feed --select /eventType --prefix TRANSPORT. \
  --to carrier.transport --name Milestone --namespace com.example.carrier.transport \
  --timestamps --unknown-fields capture:extras --out transport sample.xml other.xml
"$TOOLS/suggest-schema.sh" --from carrier-feed --select /eventType --prefix TRANSPORT. --default \
  --to carrier.other --name Milestone --namespace com.example.carrier.other \
  --timestamps --unknown-fields capture:extras --out other sample.xml other.xml
cp transport/carrier.transport-value.avsc other/carrier.other-value.avsc .
```

Expect `Selected 1 of 2 samples, excluded 1` and a small-sample warning in each report. The first run excludes the other
value as `SELECTOR_UNKNOWN`. The second supplies the same prefix to exclude
transport events. Each generated `routes.yaml` is a **direct** snippet. Combine them under
one `from` and `select` as below. Repeat all destination options in each case,
including any generated `rename` and any `recordPath`. There is no inheritance.
`bookingId` and `podId` stay strings, so their leading zeros survive.

**`routes.yaml`**

```yaml
applicationId: shipment-check
dlqTopic: xml-dead
routes:
  - from: carrier-feed
    select: /eventType
    cases:
      - prefix: TRANSPORT.
        to: carrier.transport
        unknown-fields: capture:extras
        empty-as-null: false
      - default: true
        to: carrier.other
        unknown-fields: capture:extras
        empty-as-null: false
```

**`carrier.transport-value.avsc`**

```json
{"type": "record", "name": "Milestone", "namespace": "com.example.carrier.transport", "fields":[
  {"name": "eventId", "type": ["null", "string"], "default": null},
  {"name": "eventType", "type": ["null", "string"], "default": null},
  {"name": "occurredAt", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
  {"name": "bookingId", "type": ["null", "string"], "default": null},
  {"name": "extras", "type": ["null", {"type": "map", "values": "string"}], "default": null}
]}
```

**`carrier.other-value.avsc`**

```json
{"type": "record", "name": "Milestone", "namespace": "com.example.carrier.other", "fields":[
  {"name": "eventId", "type": ["null", "string"], "default": null},
  {"name": "eventType", "type": ["null", "string"], "default": null},
  {"name": "occurredAt", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
  {"name": "podId", "type": ["null", "string"], "default": null},
  {"name": "extras", "type": ["null", {"type": "map", "values": "string"}], "default": null}
]}
```

**`sample.xml`**

```xml
<ShipmentEvent eventId="007" eventType="TRANSPORT.DEPA.ACT" occurredAt="2026-12-16T15:27:16.650Z" bookingId="00123"/>
```

**`sample.xml.json`**

```json
{"file":"sample.xml","select":"/eventType","selector":"TRANSPORT.DEPA.ACT","case":0,"matcher":{"prefix":"TRANSPORT."},"to":"carrier.transport","record":{"eventId":"007","eventType":"TRANSPORT.DEPA.ACT","occurredAt":"2026-12-16T15:27:16.650Z","bookingId":"00123","extras":{}},"extras":{}}
```

**`other.xml`**

```xml
<ShipmentEvent eventId="008" eventType="SHIPMENT.DLVD.ACT" occurredAt="2026-12-16T15:28:00Z" podId="003"/>
```

**`other.xml.json`**

```json
{"file":"other.xml","select":"/eventType","selector":"SHIPMENT.DLVD.ACT","case":1,"matcher":{"default":true},"to":"carrier.other","record":{"eventId":"008","eventType":"SHIPMENT.DLVD.ACT","occurredAt":"2026-12-16T15:28:00Z","podId":"003","extras":{}},"extras":{}}
```

```bash
"$TOOLS/validate-routes.sh" routes.yaml --schemas .
"$TOOLS/dry-run.sh" routes.yaml --schemas . --from carrier-feed sample.xml other.xml
```

Replay held-out XML too. Check new paths in `extras`. Register the two reviewed
schemas as subjects `carrier.transport-value` and `carrier.other-value`, and merge
the single split route into the app config.

### 8. Kafka key from the XML

By default the output keeps the input record's Kafka key. Here the key is built from
two XML values instead: the carrier's SCAC and the shipment ID, joined with `|`. Each
value is trimmed for the key. The Avro field keeps the text as sent. A missing or
repeated key value sends the original message to the DLQ with the input key.

**`routes.yaml`**

```yaml
applicationId: shipment-check
dlqTopic: xml-dead
routes:
  - from: shipments-xml
    to: shipments
    key: [/carrier/scac, /shipmentId]
    key-separator: "|"
```

**`shipments-value.avsc`**

```json
{"type":"record","name":"Event","fields":[
    {"name":"eventId","type":"string"},
    {"name":"shipmentId","type":"string"}
]}
```

**`sample.xml`**

```xml
<ShipmentEvent eventId="007"><shipmentId> SHP-2026-0042 </shipmentId><carrier scac="MAEU"/></ShipmentEvent>
```

**`sample.xml.json`**

```json
{"file":"sample.xml","to":"shipments","key":"MAEU|SHP-2026-0042","record":{"eventId":"007","shipmentId":" SHP-2026-0042 "}}
```

**`missing.xml`**

```xml
<ShipmentEvent eventId="008"><shipmentId>SHP-2026-0043</shipmentId><carrier/></ShipmentEvent>
```

**`missing.xml.json`**

```json
{"file":"missing.xml","to":"shipments","reason":"KEY_MISSING","message":"missing key /carrier/scac"}
```

**`repeated.xml`**

```xml
<ShipmentEvent eventId="009"><shipmentId>SHP-2026-0044</shipmentId><carrier scac="MAEU"/><carrier scac="HLCU"/></ShipmentEvent>
```

**`repeated.xml.json`**

```json
{"file":"repeated.xml","to":"shipments","reason":"KEY_REPEATED","message":"repeated key /carrier/scac"}
```
