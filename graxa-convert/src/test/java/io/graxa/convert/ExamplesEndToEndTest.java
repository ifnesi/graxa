package io.graxa.convert;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.w3c.dom.Element;
import org.w3c.dom.Node;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.util.*;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

/**
 * The checked-in examples through the real topology: ../examples/routes.yaml with the schemas in
 * ../examples/schemas, and a schema generated from the logistics samples for exhaustive checks.
 */
class ExamplesEndToEndTest {
    static final Path EXAMPLES = Path.of("../examples");
    static final Path LOGISTICS = EXAMPLES.resolve("logistics/samples");
    private static final String FROM = "logistics.shipment-events.xml";
    private static final String TO = "logistics.shipment-events";
    private static final String CAPTURE = "capture:extras";
    private static final List<String> OUTPUTS = List.of("logistics.shipment-departures", "logistics.shipment-arrivals",
            "logistics.shipment-events", "payments.credit-transfers");
    @TempDir Path dir;
    private final KafkaAvroDeserializer decoder = new KafkaAvroDeserializer();
    private final Map<String, TestOutputTopic<String, byte[]>> outputs = new HashMap<>();
    private final Map<String, String> xmlToAvro = new HashMap<>();
    private final Set<String> textFields = new HashSet<>();
    private String scope;
    private TopologyTestDriver driver;
    private TestOutputTopic<String, String> dead;

    private void start(Routes routes, Map<String, Path> schemas) throws Exception {
        scope = "examples-" + UUID.randomUUID();
        var registry = MockSchemaRegistry.getClientForScope(scope);
        for (var entry : schemas.entrySet())
            registry.register(entry.getKey() + "-value", new AvroSchema(Files.readString(entry.getValue())));
        Map<String, Object> sr = Map.of("schema.registry.url", "mock://" + scope);
        decoder.configure(sr, false);
        var props = new Properties();
        props.put("application.id", scope);
        props.put("bootstrap.servers", "unused:9092");
        driver = new TopologyTestDriver(App.topology(routes, registry, sr, XmlToAvro::parse), props);
        for (String topic : schemas.keySet())
            outputs.put(topic, driver.createOutputTopic(topic, new StringDeserializer(), new ByteArrayDeserializer()));
        dead = driver.createOutputTopic(routes.dlqTopic(), new StringDeserializer(), new StringDeserializer());
    }

    /** The repository's example configuration with its checked-in schemas. */
    private void startExamples() throws Exception {
        var schemas = new LinkedHashMap<String, Path>();
        for (String topic : OUTPUTS) schemas.put(topic, EXAMPLES.resolve("schemas/" + topic + "-value.avsc"));
        start(Routes.load(EXAMPLES.resolve("routes.yaml").toString()), schemas);
    }

    /** One direct route, schema generated from the logistics samples, in the given unknown-fields mode. */
    private void startGenerated(String mode) throws Exception {
        SuggestSchema.run("--from", FROM, "--to", TO, "--timestamps", "--unknown-fields", CAPTURE,
                "--out", dir.toString(), LOGISTICS.toString());
        var yaml = new ObjectMapper(new YAMLFactory());
        var config = (ObjectNode) yaml.readTree(dir.resolve("routes.yaml").toFile());
        config.put("applicationId", "generated").put("dlqTopic", "dead").put("dlqCopyRecord", true);
        assertEquals("@root", config.at("/routes/0/select").asText());
        assertEquals("ShipmentEvent", config.at("/routes/0/cases/0/equals").asText());
        var route = (ObjectNode) config.at("/routes/0/cases/0");
        assertEquals(CAPTURE, route.get("unknown-fields").asText());
        if (!CAPTURE.equals(mode)) route.put("unknown-fields", mode);
        var file = dir.resolve("config.yaml");
        yaml.writeValue(file.toFile(), config);
        Routes routes = Routes.load(file.toString());
        routes.routes().getFirst().destinations().getFirst().rename().forEach((field, xml) -> {
            if (xml.equals("#text")) textFields.add(field);
            else xmlToAvro.put(xml, field);
        });
        start(routes, Map.of(TO, dir.resolve(TO + "-value.avsc")));
    }

    @AfterEach void close() {
        if (driver != null) driver.close();
        decoder.close();
        if (scope != null) MockSchemaRegistry.dropScope(scope);
    }

    private TestInputTopic<String, String> input(String topic) {
        return driver.createInputTopic(topic, new StringSerializer(), new StringSerializer());
    }

    private GenericRecord read(String topic, String key) {
        assertTrue(dead.isEmpty(), () -> dead.readRecord().headers().toString());
        var record = outputs.get(topic).readRecord();
        assertEquals(key, record.key());
        for (var other : outputs.values()) assertTrue(other.isEmpty());
        return (GenericRecord) decoder.deserialize(topic, record.value());
    }

    private String reason() {
        var record = dead.readRecord();
        for (var output : outputs.values()) assertTrue(output.isEmpty());
        return new String(record.headers().lastHeader(DeadLetter.PREFIX + "reason").value(), UTF_8);
    }

    @Test void everyExampleReachesItsTopicOrTheDlqWithTheDocumentedReason() throws Exception {
        startExamples();
        var expected = new TreeMap<String, String>(Map.ofEntries(
                Map.entry("logistics/samples/01-vessel-departure-actual.xml", "logistics.shipment-departures"),
                Map.entry("logistics/samples/02-truck-departure-estimated.xml", "logistics.shipment-departures"),
                Map.entry("logistics/samples/03-vessel-arrival-actual.xml", "logistics.shipment-arrivals"),
                Map.entry("logistics/samples/04-vessel-arrival-estimated.xml", "logistics.shipment-events"),
                Map.entry("logistics/samples/05-reefer-loaded.xml", "logistics.shipment-events"),
                Map.entry("logistics/samples/06-gate-out-released.xml", "logistics.shipment-events"),
                Map.entry("logistics/samples/07-delivered.xml", "logistics.shipment-events"),
                Map.entry("logistics/samples/08-rail-departure.xml", "logistics.shipment-departures"),
                Map.entry("logistics/samples/09-receipt-minimal.xml", "logistics.shipment-events"),
                Map.entry("logistics/samples/10-vendor-telematics.xml", "logistics.shipment-events"),
                Map.entry("logistics/invalid/missing-event-type.xml", "SELECTOR_MISSING"),
                Map.entry("logistics/invalid/local-time-without-offset.xml", "VALUE_INVALID"),
                Map.entry("logistics/invalid/missing-shipment-id.xml", "FIELD_MISSING"),
                Map.entry("logistics/invalid/truncated.xml", "XML_MALFORMED"),
                Map.entry("payments/samples/01-sepa-eur.xml", "payments.credit-transfers"),
                Map.entry("payments/samples/02-domestic-chf.xml", "payments.credit-transfers"),
                Map.entry("payments/samples/03-cross-border-usd.xml", "payments.credit-transfers"),
                Map.entry("payments/samples/04-urgent-gbp.xml", "payments.credit-transfers"),
                Map.entry("payments/invalid/status-report-pacs002.xml", "SELECTOR_UNKNOWN"),
                Map.entry("payments/invalid/purpose-code-not-in-schema.xml", "UNKNOWN_FIELDS"),
                Map.entry("payments/invalid/batch-two-transactions.xml", "SHAPE_INVALID"),
                Map.entry("payments/invalid/missing-amount.xml", "FIELD_MISSING"),
                Map.entry("payments/invalid/amount-too-many-decimals.xml", "VALUE_INVALID")));
        var files = new TreeSet<String>();
        for (Path file : XmlInputs.expand(List.of(EXAMPLES.resolve("logistics"), EXAMPLES.resolve("payments"))))
            if (!file.toString().contains("/xsd/")) files.add(EXAMPLES.relativize(file).toString());
        assertEquals(expected.keySet(), files, "every example file has an expected outcome");
        for (var entry : expected.entrySet()) {
            String from = entry.getKey().startsWith("logistics") ? FROM : "payments.credit-transfers.xml";
            String key = entry.getKey();
            input(from).pipeInput(key, Files.readString(EXAMPLES.resolve(key)));
            if (OUTPUTS.contains(entry.getValue())) {
                // examples/routes.yaml keys shipments by shipmentId and payments by UETR.
                var id = java.util.regex.Pattern.compile("<(?:shipmentId|UETR)>([^<]+)<")
                        .matcher(Files.readString(EXAMPLES.resolve(key)));
                assertTrue(id.find(), key);
                var record = read(entry.getValue(), id.group(1).strip());
                assertNotNull(record, key);
            } else {
                assertEquals(entry.getValue(), reason(), key);
            }
        }
    }

    @Test void examplesConvertTheInterestingParts() throws Exception {
        startExamples();
        input(FROM).pipeInput("NRSU4471203", Files.readString(LOGISTICS.resolve("01-vessel-departure-actual.xml")));
        var departure = read("logistics.shipment-departures", "NRSL2612000481"); // the shipmentId, not the input key
        assertEquals(OffsetDateTime.parse("2026-12-14T06:42:00Z").toInstant().toEpochMilli(), departure.get("occurredAt"));
        var references = (List<?>) departure.get("reference");
        assertEquals("NRSL224518873", ((GenericRecord) references.getFirst()).get("referenceText").toString());
        assertEquals(21480.5, ((GenericRecord) departure.get("grossWeight")).get("grossWeightText"));
        var extensions = (GenericRecord) departure.get("extensions");
        assertEquals(2, ((List<?>) extensions.get("seal")).size());
        var legs = (List<?>) ((GenericRecord) extensions.get("plannedRoute")).get("leg");
        assertEquals(3, ((List<?>) ((GenericRecord) legs.getFirst()).get("port")).size());
        assertEquals(Map.of(), departure.get("extras"));

        // Vendor additions outside the checked-in schema are captured, not lost.
        input(FROM).pipeInput("NRMU7730164", Files.readString(LOGISTICS.resolve("10-vendor-telematics.xml")));
        var telematics = read("logistics.shipment-events", "NRSL2612000502");
        assertEquals(Map.of("extensions.geofence.@zone", "SAI-GATE-3", "extensions.geofence.@dwellSeconds", "412"),
                strings((Map<?, ?>) telematics.get("extras")));
        input(FROM).pipeInput("reefer", Files.readString(LOGISTICS.resolve("05-reefer-loaded.xml")));
        var reefer = read("logistics.shipment-events", "NRSL2612000502");
        assertEquals(Map.of("extensions.temperature.@humidity", "88"), strings((Map<?, ?>) reefer.get("extras")));
        assertTrue(((GenericRecord) reefer.get("extensions")).get("handlingInstructions").toString().startsWith("Cherries"));

        input("payments.credit-transfers.xml").pipeInput("uetr", Files.readString(
                EXAMPLES.resolve("payments/samples/03-cross-border-usd.xml")));
        var payment = read("payments.credit-transfers", "e91d6c28-7b40-4a3f-85e2-0f9c3b16a7d5"); // the UETR
        var amount = (GenericRecord) payment.get("amount");
        assertEquals("USD", amount.get("currency").toString());
        var value = ((java.nio.ByteBuffer) amount.get("value")).duplicate();
        byte[] unscaled = new byte[value.remaining()];
        value.get(unscaled);
        assertEquals(new java.math.BigDecimal("48750.00000"),
                new java.math.BigDecimal(new java.math.BigInteger(unscaled), 5), "decimal(18,5), exact");
        assertEquals(java.time.LocalDate.parse("2026-12-17").toEpochDay(), ((Integer) payment.get("settlementDate")).longValue());
        assertEquals("e91d6c28-7b40-4a3f-85e2-0f9c3b16a7d5",
                ((GenericRecord) payment.get("paymentId")).get("uetr").toString());
        assertEquals("SHAR", payment.get("chargeBearer").toString());
        assertEquals(OffsetDateTime.parse("2026-12-16T10:39:51Z").toInstant().toEpochMilli(), payment.get("acceptedAt"));
        var account = (GenericRecord) ((GenericRecord) payment.get("creditorAccount")).get("id");
        assertNull(account.get("iban"));
        assertEquals("00-412-77810-04", ((GenericRecord) account.get("other")).get("id").toString());
        assertEquals(2, ((List<?>) ((GenericRecord) payment.get("remittance")).get("unstructured")).size());
    }

    private static Map<String, String> strings(Map<?, ?> map) {
        var result = new TreeMap<String, String>();
        map.forEach((k, v) -> result.put(k.toString(), v.toString()));
        return result;
    }

    // DOM, independent of the app's Jackson tree: every attribute and leaf text survives Avro serialization.
    private int check(Element element, Object value, Schema schema, String path) {
        schema = nonNull(schema);
        if (schema.getType() != Schema.Type.RECORD) {
            assertEquals(expected(schema, element.getTextContent()), plain(value), path);
            return 1;
        }
        var record = assertInstanceOf(GenericRecord.class, value, path);
        int count = 0;
        var attributes = element.getAttributes();
        for (int i = 0; i < attributes.getLength(); i++) {
            var attr = attributes.item(i);
            if (XMLConstants.XMLNS_ATTRIBUTE_NS_URI.equals(attr.getNamespaceURI())) continue;
            String field = xmlToAvro.getOrDefault(attr.getLocalName(), attr.getLocalName());
            var f = record.getSchema().getField(field);
            assertNotNull(f, path + ".@" + attr.getLocalName());
            assertEquals(expected(f.schema(), attr.getNodeValue()), plain(record.get(field)), path + ".@" + field);
            count++;
        }
        var groups = new LinkedHashMap<String, List<Element>>();
        String text = "";
        for (Node node = element.getFirstChild(); node != null; node = node.getNextSibling()) {
            if (node instanceof Element child) groups.computeIfAbsent(child.getLocalName(), k -> new ArrayList<>()).add(child);
            else if (node.getNodeType() == Node.TEXT_NODE) text += node.getNodeValue();
        }
        if (groups.isEmpty() && !text.isBlank()) {
            var textField = record.getSchema().getFields().stream()
                    .filter(f -> textFields.contains(f.name())).findFirst().orElseThrow(() -> new AssertionError(path));
            assertEquals(expected(textField.schema(), text), plain(record.get(textField.name())), path + ".#text");
            count++;
        }
        for (var group : groups.entrySet()) {
            String field = xmlToAvro.getOrDefault(group.getKey(), group.getKey());
            var f = record.getSchema().getField(field);
            assertNotNull(f, path + "." + field);
            Object child = record.get(field);
            Schema childSchema = nonNull(f.schema());
            if (childSchema.getType() == Schema.Type.ARRAY) {
                var list = (List<?>) child;
                assertEquals(group.getValue().size(), list.size(), path + "." + field);
                for (int i = 0; i < list.size(); i++)
                    count += check(group.getValue().get(i), list.get(i), childSchema.getElementType(), path + "." + field + "[" + i + "]");
            } else {
                assertEquals(1, group.getValue().size(), path + "." + field);
                count += check(group.getValue().getFirst(), child, childSchema, path + "." + field);
            }
        }
        return count;
    }

    private static Schema nonNull(Schema schema) {
        if (schema.getType() != Schema.Type.UNION) return schema;
        return schema.getTypes().stream().filter(t -> t.getType() != Schema.Type.NULL).findFirst().orElseThrow();
    }

    private static Object plain(Object value) {
        return value instanceof CharSequence ? value.toString() : value;
    }

    private static Object expected(Schema schema, String raw) {
        schema = nonNull(schema);
        if (schema.getLogicalType() instanceof LogicalTypes.TimestampMillis)
            return OffsetDateTime.parse(raw.strip()).toInstant().toEpochMilli();
        return switch (schema.getType()) {
            case DOUBLE -> Double.valueOf(raw.strip());
            case LONG -> Long.valueOf(raw.strip());
            case INT -> Integer.valueOf(raw.strip());
            case BOOLEAN -> Boolean.valueOf(raw.strip());
            default -> raw;
        };
    }

    @Test void everyOriginalValueSurvivesAvroSerialization() throws Exception {
        startGenerated(CAPTURE);
        var factory = DocumentBuilderFactory.newDefaultInstance();
        factory.setNamespaceAware(true);
        var parser = factory.newDocumentBuilder();
        Schema schema = new Schema.Parser().parse(dir.resolve(TO + "-value.avsc").toFile());
        int count = 0, files = 0;
        for (Path file : XmlInputs.expand(List.of(LOGISTICS))) {
            Element event = parser.parse(file.toFile()).getDocumentElement();
            String key = event.getAttribute("eventId");
            input(FROM).pipeInput(key, Files.readString(file));
            var record = read(TO, key);
            assertEquals(Map.of(), record.get("extras"), file::toString);
            count += check(event, record, schema, file.getFileName().toString());
            files++;
        }
        assertEquals(10, files);
        assertEquals(225, count, "attributes and leaf values checked");
    }

    private String modified() throws Exception {
        return Files.readString(LOGISTICS.resolve("01-vessel-departure-actual.xml"))
                .replace("<vessel ", "<vessel callSign='DNSA2' ")
                .replace("</extensions>", "<remark source='crew'>lashing checked</remark></extensions>");
    }

    @Test void aDocumentWithAnotherRootGoesToTheDlq() throws Exception {
        startGenerated(CAPTURE);
        input(FROM).pipeInput("key", "<Invoice id='x'/>");
        assertEquals("SELECTOR_UNKNOWN", reason());
    }

    @Test void captureKeepsExactlyTheThreeNewValues() throws Exception {
        startGenerated(CAPTURE);
        input(FROM).pipeInput("key", modified());
        assertEquals(Map.of("extensions.remark", "lashing checked", "extensions.remark.@source", "crew",
                "extensions.vessel.@callSign", "DNSA2"), strings((Map<?, ?>) read(TO, "key").get("extras")));
    }

    @Test void strictSendsOriginalXmlWithSortedPathsToDlq() throws Exception {
        startGenerated("strict");
        String xml = modified();
        input(FROM).pipeInput("key", xml);
        var record = dead.readRecord();
        assertEquals("key", record.key());
        assertEquals(xml, record.value());
        var headers = record.headers();
        assertEquals("UNKNOWN_FIELDS", new String(headers.lastHeader(DeadLetter.PREFIX + "reason").value(), UTF_8));
        assertEquals("Unknown fields: extensions.remark, extensions.remark.@source, extensions.vessel.@callSign",
                new String(headers.lastHeader(DeadLetter.SOURCE + "message").value(), UTF_8));
        assertTrue(dead.isEmpty());
        assertTrue(outputs.get(TO).isEmpty());
    }

    @Test @ResourceLock(Resources.SYSTEM_ERR)
    void dropLeavesAvroUnchangedAndLogsCount() throws Exception {
        startGenerated("drop");
        input(FROM).pipeInput("key", Files.readString(LOGISTICS.resolve("01-vessel-departure-actual.xml")));
        var original = read(TO, "key");
        var log = new ByteArrayOutputStream();
        var previous = System.err;
        try (var stream = new PrintStream(log, true, UTF_8)) {
            System.setErr(stream);
            input(FROM).pipeInput("key", modified());
        } finally {
            System.setErr(previous);
        }
        var result = read(TO, "key");
        assertEquals(original, result);
        assertNull(result.get("extras"));
        assertTrue(log.toString(UTF_8).contains("ShipmentEvent dropped 3 unknown fields"), log::toString);
    }
}
