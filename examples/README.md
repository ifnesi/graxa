# Examples

Two realistic XML feeds, the routes that convert them and the Avro schemas they convert
to. They need no cluster: the [offline tools](../graxa-convert/README.md#offline-workflow)
and the tests (`ExamplesEndToEndTest`, `XsdSchemaTest`, `SuggestSchemaTest`) run on them.
The root [docker-compose.yml](../docker-compose.yml) creates the topics and registers the
schemas, so the same files also work against Confluent Platform. All names, codes, IBANs
and identifiers are invented.

```
examples/
  routes.yaml                        both routes (applicationId graxa-convert, DLQ graxa.dlq)
  schemas/<topic>-value.avsc         the registered Avro schemas
  logistics/xsd/                     shipment-event.xsd, extensions.xsd, common-types.xsd
  logistics/samples/  logistics/invalid/
  payments/samples/   payments/invalid/
```

## Logistics: shipment tracking events

`logistics.shipment-events.xml` carries carrier milestone events in the style of ocean,
rail and road tracking feeds: one `<ShipmentEvent>` per message, with an `eventType` attribute
such as `TRANSPORT.DEPA.ACT` (transport departure, actual) or `EQUIPMENT.LOAD.ACT`.
The format has an XSD: a base type extended by the event type, imported common types
(UN/LOCODE, SCAC, latitude ranges), an attribute group, simple content with attributes and
an open `<extensions>` element (`xs:any`) where carriers add vessel, seal, reefer
temperature, customs, delay and proof-of-delivery details, or anything of their own.

The route **splits by `/eventType`** with first-match cases:

| Case | Topic |
|---|---|
| `prefix: TRANSPORT.DEPA.` | `logistics.shipment-departures` |
| `equals: TRANSPORT.ARRI.ACT` | `logistics.shipment-arrivals` |
| `default: true` | `logistics.shipment-events` |

All three topics use the same schema, which was generated from the XSD and the samples
(`--xsd … --wildcard-elements single --array-fields seal --required-from-xsd`). It was then
trimmed so that vendor extras go to the `extras` map instead (`unknown-fields: capture:extras`).
Renames map `#text` element text and the hyphenated `handling-instructions`.
Every case sets **`key: /shipmentId`**, so all events of one shipment share a Kafka key
(and an output partition) whatever key the carrier's feed used.

| Sample | Shows |
|---|---|
| `01-vessel-departure-actual` | departure case; two seals (array), a planned route with nested repeated legs and ports |
| `02-truck-departure-estimated` | departure by prefix (`.EST`); delay details |
| `03-vessel-arrival-actual` | the `equals` case; customs hold with a timestamp |
| `04-vessel-arrival-estimated` | `TRANSPORT.ARRI.EST` falls to the default; an empty attribute (`flag=""`) |
| `05-reefer-loaded` | temperature with an unknown `humidity` attribute captured in `extras` |
| `06-gate-out-released` | equipment event, customs release |
| `07-delivered` | proof of delivery; a timestamp with a `+01:00` offset |
| `08-rail-departure` | an empty `<extensions/>` |
| `09-receipt-minimal` | only the required fields |
| `10-vendor-telematics` | a namespaced vendor element (`tx:geofence`) captured in `extras` |

| Invalid | DLQ reason |
|---|---|
| `missing-event-type` | `SELECTOR_MISSING` |
| `local-time-without-offset` | `VALUE_INVALID`: a timestamp without a zone is refused, never guessed |
| `missing-shipment-id` | `FIELD_MISSING` |
| `truncated` | `XML_MALFORMED` |

## Payments: ISO 20022 credit transfers

`payments.credit-transfers.xml` carries `pacs.008` FI-to-FI customer credit transfers in a
business message envelope: an `<AppHdr>` (with `MsgDefIdr`) beside a `<Document>`. There is
no XSD here; the schema was written by hand as the contract consumers want: readable field
names, an enum for the charge bearer, the amount as an exact Avro `decimal(18,5)` (the ISO 20022
limits), the settlement date as an Avro `date`, the UETR as a `uuid`, `acceptedAt` as
`timestamp-millis`, and IBAN or other account identifiers as optional alternatives.

The route **selects on `/AppHdr/MsgDefIdr`** (`prefix: pacs.008.`), converts the single
transaction at `recordPath: /Document/FIToFICstmrCdtTrf/CdtTrfTxInf` and maps the ISO tag
names with 27 renames (`IntrBkSttlmAmt` → `amount`, `Dbtr` → `debtor` …). It uses
`unknown-fields: strict`: a payment with content the schema does not cover goes to the DLQ
instead of being converted without it.

| Sample | Shows |
|---|---|
| `01-sepa-eur` | IBAN accounts, postal addresses, one remittance line |
| `02-domestic-chf` | a domestic transfer in another currency |
| `03-cross-border-usd` | a non-IBAN account (`Othr`), UETR, two remittance lines, `acceptedAt` |
| `04-urgent-gbp` | the optional parts left out: no addresses or remittance; charge bearer `DEBT` |

| Invalid | DLQ reason |
|---|---|
| `status-report-pacs002` | `SELECTOR_UNKNOWN`: a `pacs.002` has no case and no default |
| `purpose-code-not-in-schema` | `UNKNOWN_FIELDS`: `Purp.Cd` is not in the contract |
| `batch-two-transactions` | `SHAPE_INVALID`: the record path matches two transactions |
| `missing-amount` | `FIELD_MISSING` |
| `amount-too-many-decimals` | `VALUE_INVALID`: `1250.004375` has six decimal places, the schema allows five, and amounts are never rounded |

The Kafka key is the payment's **UETR** (`key: /Document/FIToFICstmrCdtTrf/CdtTrfTxInf/PmtId/UETR`,
a pointer from the root element like `select`, not from `recordPath`). The EndToEndId would be
a poor key: payers without a reference send the placeholder `NOTPROVIDED`, as `04-urgent-gbp` does.

## Try it

From `graxa-convert/` (JDK 21, Bash):

```bash
scripts/validate-routes.sh ../examples/routes.yaml --schemas ../examples/schemas
scripts/dry-run.sh ../examples/routes.yaml --schemas ../examples/schemas \
  --from logistics.shipment-events.xml ../examples/logistics/samples/05-reefer-loaded.xml
scripts/dry-run.sh ../examples/routes.yaml --schemas ../examples/schemas \
  --from payments.credit-transfers.xml --summary ../examples/payments
scripts/suggest-schema.sh --xsd ../examples/logistics/xsd/shipment-event.xsd --root ShipmentEvent \
  --wildcard-elements single --array-fields seal --unknown-fields capture:extras \
  --out "$(mktemp -d)" ../examples/logistics/samples
```

Against the local stack, `docker compose up -d --build` from the repository root, then
`examples/send.sh` to produce every sample (or `examples/send.sh samples` for the good ones
only) and read the outputs with `kafka-avro-console-consumer` or Control Center. Failed samples appear on `graxa.dlq`, where graxa-dlq can browse them.
