# graxa-convert worked examples

Eight complete, tested configurations: each has its routes, Avro schemas, XML inputs and the
exact DryRun output. The settings are explained in [CONFIG.md](CONFIG.md); start there for a
specific key or DLQ reason.

| Example | Shows | DLQ reasons |
|---|---|---|
| [1. Direct route with capture](#1-direct-route-with-capture) | a direct route, `unknown-fields: capture` | none |
| [2. The same event without a matching case](#2-the-same-event-without-a-matching-case) | a split with no matching case | `SELECTOR_UNKNOWN` |
| [3. Split by prefix with a default](#3-split-by-prefix-with-a-default) | `prefix`, `default`, missing and repeated selectors | `SELECTOR_MISSING`, `SELECTOR_REPEATED` |
| [4. Envelope, renamed attribute and timestamp](#4-envelope-renamed-attribute-and-timestamp) | `recordPath`, `rename`, timestamps | `XML_MALFORMED`, `RECORD_PATH_NOT_FOUND`, `FIELD_MISSING`, `VALUE_INVALID` |
| [5. Element text with attributes](#5-element-text-with-attributes) | `"#text"` beside attributes | `SHAPE_INVALID` |
| [6. Strict mode](#6-strict-mode) | `unknown-fields: strict` | `UNKNOWN_FIELDS` |
| [7. Split a carrier feed by event type](#7-split-a-carrier-feed-by-event-type) | SuggestSchema per case of a split | none |
| [8. Kafka key from the XML](#8-kafka-key-from-the-xml) | `key` and `key-separator` | `KEY_MISSING`, `KEY_REPEATED` |

## Running them

With the [offline tools](CONFIG.md#offline-tools) ready, use a fresh directory per example.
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
repeated key value sends the message to the DLQ: by default a record of headers only that
names the original (its topic, partition and offset); with `dlqCopyRecord: true`, a copy
with the original's key and value.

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
