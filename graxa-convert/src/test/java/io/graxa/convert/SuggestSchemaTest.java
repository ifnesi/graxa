package io.graxa.convert;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class SuggestSchemaTest {
    @TempDir Path dir;
    private static final String FIXTURES = "../examples/logistics/samples";
    private static final String SUBJECT = "shipments-xml-avro-value";
    private final ObjectMapper yaml = new ObjectMapper(new YAMLFactory());

    private String xml(String file, String content) throws IOException {
        return Files.writeString(dir.resolve(file), content).toString();
    }

    private String read(String name) throws IOException {
        return Files.readString(dir.resolve("out").resolve(name));
    }

    private Schema generate(String... args) throws IOException {
        var all = new ArrayList<>(List.of("--from", "shipments_xml", "--out", dir.resolve("out").toString()));
        all.addAll(List.of(args));
        SuggestSchema.run(all.toArray(String[]::new));
        return new Schema.Parser().parse(read(SUBJECT + ".avsc"));
    }

    private Routes.Destination destination() throws IOException {
        Path file = dir.resolve("full.yaml");
        Files.writeString(file, read("routes.yaml") + "applicationId: sample\ndlqTopic: dead\n");
        return Routes.load(file.toString()).routes().getFirst().destinations().getFirst();
    }

    private XmlToAvro converter(Schema schema) throws IOException {
        var d = destination();
        return new XmlToAvro(schema, d.recordPath(), d.rename(), d.unknownFields(), d.emptyAsNull());
    }

    private Schema optional(Schema record, String field) {
        var f = record.getField(field);
        assertTrue(f.hasDefaultValue(), field);
        assertEquals(Schema.Type.NULL, f.schema().getTypes().getFirst().getType());
        return f.schema().getTypes().getLast();
    }

    @Test void fixturesProduceDeterministicArtifacts() throws Exception {
        String[] args = {"--timestamps", "--unknown-fields", "capture:extras", "--cfk", FIXTURES};
        Schema event = generate(args);
        assertEquals("ShipmentEvent", event.getName());
        assertNull(event.getNamespace());
        assertEquals(Schema.Type.STRING, optional(event, "schemaVersion").getType(), "versions stay strings");
        assertEquals("timestamp-millis", optional(event, "occurredAt").getLogicalType().getName());
        var vessel = optional(optional(event, "extensions"), "vessel");
        assertEquals(Schema.Type.STRING, optional(vessel, "imo").getType());
        assertEquals(Schema.Type.DOUBLE, optional(optional(event, "location"), "lat").getType());
        assertEquals(Schema.Type.MAP, optional(event, "extras").getType());
        var d = destination();
        assertEquals("shipments-xml-avro", d.to());
        assertEquals(Map.of("referenceText", "#text", "grossWeightText", "#text",
                "handlingInstructions", "handling-instructions"), d.rename());
        assertEquals("capture:extras", d.unknownFields());
        assertFalse(d.emptyAsNull());
        assertTrue(read("report.txt").contains("location.lat 5/10 double"), read("report.txt"));
        assertFalse(read("report.txt").contains("incompatible"));
        try (var docs = yaml.readerFor(JsonNode.class).<JsonNode>readValues(read(SUBJECT + ".yaml"))) {
            var config = docs.next();
            var cr = docs.next();
            assertFalse(docs.hasNext());
            assertEquals("ConfigMap", config.get("kind").asText());
            assertEquals(read(SUBJECT + ".avsc"), config.at("/data/schema").asText());
            assertEquals("Schema", cr.get("kind").asText());
            assertEquals(SUBJECT, cr.at("/spec/name").asText());
            assertEquals(config.at("/metadata/name"), cr.at("/spec/data/configRef"));
            assertEquals("true", cr.at("/metadata/annotations/platform.confluent.io~1disable-hard-delete-schema").asText());
            assertTrue(cr.at("/spec/schemaRegistryRest").isMissingNode(), "no environment-specific endpoint");
        }
        Map<String, String> previous = new HashMap<>();
        for (String name : List.of(SUBJECT + ".avsc", SUBJECT + ".yaml", "routes.yaml", "report.txt"))
            previous.put(name, read(name));
        generate(args);
        for (var entry : previous.entrySet()) assertEquals(entry.getValue(), read(entry.getKey()));
    }

    @Test void writesTheCfkManifestOnlyWhenAsked() throws Exception {
        generate("--timestamps", FIXTURES);
        try (var files = Files.list(dir.resolve("out"))) {
            assertEquals(Set.of(SUBJECT + ".avsc", "routes.yaml", "report.txt"),
                    files.map(f -> f.getFileName().toString()).collect(java.util.stream.Collectors.toSet()));
        }
    }

    @Test void identifiersAndAdditionalStringsKeepLeadingZeros() throws Exception {
        String input = "<e id='01' uid='02' shipId='03' ship_id='04' mmsi='05' imo='06' callsign='07' code='08'>"
                + "<zip>09</zip><trackId>001</trackId><count>12</count></e>";
        var event = generate("--string-fields", "zip,code", "--required-if-always-present", xml("a.xml", input));
        var record = converter(event).convert(input);
        for (String name : List.of("id", "uid", "shipId", "ship_id", "mmsi", "imo", "callsign", "code", "zip", "trackId")) {
            assertEquals(Schema.Type.STRING, event.getField(name).schema().getType());
            assertTrue(record.get(name).toString().startsWith("0"));
            assertTrue(read("report.txt").contains(name + " 1/1 string (forced string)"));
        }
        assertEquals(12L, record.get("count"));
        assertEquals("drop", destination().unknownFields());
    }

    @Test void widensAcrossSamplesAndDistinguishesMissingAndEmpty() throws Exception {
        String a = "<e a='1' b='1' c='false' d='true' n='9223372036854775808' x='1' time='2026-12-16T15:27:16Z'/>";
        String b = "<e a='2.5' b='2.5' c='true' d='0' x='' />";
        String c = "<e a='3' b='three' c='false' d='1'/>";
        var event = generate("--required-if-always-present", xml("a", a), xml("b", b), xml("c", c));
        assertEquals(Schema.Type.DOUBLE, event.getField("a").schema().getType());
        assertEquals(Schema.Type.STRING, event.getField("b").schema().getType());
        assertEquals(Schema.Type.BOOLEAN, event.getField("c").schema().getType());
        assertEquals(Schema.Type.STRING, event.getField("d").schema().getType());
        assertEquals(Schema.Type.STRING, optional(event, "n").getType());
        assertEquals(Schema.Type.STRING, optional(event, "time").getType());
        assertTrue(read("report.txt").contains("widened [long, double, string] -> string"));
        assertEquals("", converter(event).convert(b).get("x"));
        assertNull(converter(event).convert(c).get("x"));
    }

    @Test void mergesRepeatedRecordsTextAndAttributesWithDistinctiveTextNames() throws Exception {
        String a = "<e value='keep'><remarks>plain</remarks></e>";
        String b = "<e><remarks source='AIS'>one</remarks><remarks source='GPS'>two</remarks></e>";
        var schema = generate("--unknown-fields", "strict", xml("a", a), xml("b", b));
        var items = optional(schema, "remarks").getElementType();
        assertEquals(Schema.Type.STRING, optional(items, "remarksText").getType());
        assertEquals(Map.of("remarksText", "#text"), destination().rename());
        assertEquals("strict", destination().unknownFields());
        assertEquals("keep", converter(schema).convert(a).get("value"));
        var remarks = (List<?>) converter(schema).convert(b).get("remarks");
        assertEquals("two", ((GenericRecord) remarks.getLast()).get("remarksText"));
        assertTrue(read("report.txt").contains("remarks.source 1/2"));
    }

    @Test void resolvesCollisionsAcrossRecordsAndCaptureField() throws Exception {
        String sample = "<e nav-status='1' nav.status='2' extras='v' __group='g' xmlns:a='urn:x'>"
                + "<s navStatus='literal' remarksText='keep'/><remarks source='a'>hello</remarks><a:b>7</a:b></e>";
        var schema = generate("--unknown-fields", "capture:extras", xml("a", sample));
        assertEquals("aB", SchemaInference.camel("a:b"));
        assertTrue(read("report.txt").contains("collision"));
        var record = converter(schema).convert(sample);
        assertEquals(1L, record.get("navStatus2"));
        assertEquals(2L, record.get("navStatus3"));
        assertEquals("g", record.get("__group"));
        assertEquals(7L, record.get("b"));
        assertEquals("v", record.get("extras2"));
        assertEquals(Map.of(), record.get("extras"));
        assertEquals("literal", ((GenericRecord) record.get("s")).get("navStatus"));
        assertEquals("hello", ((GenericRecord) record.get("remarks")).get("remarksText2"));
    }

    @Test void baseKeepsOldFieldsMetadataAndTypesAndOnlyAddsOptionalFields() throws Exception {
        String base = """
                {"type":"record","name":"Old","namespace":"custom","fields":[
                  {"name":"unused","type":"string","default":"kept","doc":"unchanged"},
                  {"name":"s","type":{"type":"record","name":"Sensor","fields":[{"name":"speed","type":"long"}]}}
                ]}""";
        var original = new Schema.Parser().parse(base);
        var evolved = generate("--base", xml("base.avsc", base), "--required-if-always-present",
                xml("a", "<e code='new'><s speed='2.5' extra='x'/></e>"));
        assertEquals("custom.Old", evolved.getFullName());
        assertEquals(original.getField("unused"), evolved.getField("unused"));
        assertEquals("unchanged", evolved.getField("unused").doc());
        var sensor = evolved.getField("s").schema();
        assertEquals(Schema.Type.LONG, sensor.getField("speed").schema().getType());
        optional(sensor, "extra");
        optional(evolved, "code");
        assertTrue(read("report.txt").contains("incompatible s.speed: kept long, inferred double"));
        assertEquals(SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE,
                SchemaCompatibility.checkReaderWriterCompatibility(evolved, original).getType());
    }

    @Test void rejectsAmbiguousOrEmptyInputsBeforeConnecting() {
        assertThrows(IllegalArgumentException.class, () -> SuggestSchema.run("--topic", "x", FIXTURES));
        assertThrows(IllegalArgumentException.class, () -> SuggestSchema.run("--topic", "x", "--count", "0"));
        assertThrows(IllegalArgumentException.class, () -> SuggestSchema.run("--unknown-fields", "invalid", FIXTURES));
        assertThrows(IllegalArgumentException.class, () -> SuggestSchema.run(dir.toString()));
    }

    @Test void baseResolvesQualifiedReferencesAndSkipsRenamesInBlockedSubtrees() throws Exception {
        String base = """
                {"type":"record","name":"Old","namespace":"ns","fields":[
                  {"name":"first","type":{"type":"record","name":"Sensor","fields":[{"name":"id","type":"string"}]}},
                  {"name":"second","type":"ns.Sensor"},
                  {"name":"remarks","type":"string"}
                ]}""";
        var schema = generate("--base", xml("base.avsc", base),
                xml("a", "<e><first id='a'/><second id='b' new-val='1'/><remarks source='AIS'>ok</remarks></e>"));
        optional(schema.getField("first").schema(), "newVal");
        assertEquals(Map.of("newVal", "new-val"), destination().rename());
        assertTrue(read("report.txt").contains("incompatible remarks: kept string, inferred record"));
        assertFalse(read("report.txt").contains("incompatible base route"));
    }

    @Test void repeatedScalarsKeepFirstSeenOrderAndStringIdentifiers() throws Exception {
        String input = "<e><id>007</id><id>008</id><n>1</n><n>2.5</n></e>";
        var schema = generate(xml("a", input));
        assertEquals(List.of("id", "n"), schema.getFields().stream().map(Schema.Field::name).toList());
        assertEquals(Schema.Type.STRING, optional(schema, "id").getElementType().getType());
        assertEquals(Schema.Type.DOUBLE, optional(schema, "n").getElementType().getType());
        assertEquals(List.of("007", "008"), converter(schema).convert(input).get("id"));
    }

    @Test void preservesKafkaSubjectAndSeparatesKubernetesAndAvroNames() throws Exception {
        String input = xml("versions.xml", "<event version='2.0' apiVersion='01' schema_version='3'/>");
        for (String topic : List.of("shipment_events_avro", "LOGISTICS.Shipment_Events", "--events", ".a..b_")) {
            SuggestSchema.run("--to", topic, "--name", "ShipmentEvent", "--namespace", "com.example",
                    "--cfk", "--out", dir.resolve("out").toString(), input);
            assertEquals(topic, destination().to());
            var record = new Schema.Parser().parse(read(topic + "-value.avsc"));
            assertEquals("com.example.ShipmentEvent", record.getFullName());
            for (String key : List.of("version", "apiVersion", "schema_version"))
                assertEquals(Schema.Type.STRING, optional(record, key).getType());
            try (var docs = yaml.readerFor(JsonNode.class).<JsonNode>readValues(read(topic + "-value.yaml"))) {
                var config = docs.next();
                var cr = docs.next();
                String resource = cr.at("/metadata/name").asText();
                if (topic.equals("shipment_events_avro")) assertEquals("shipment-events-avro-value", resource);
                if (topic.equals("LOGISTICS.Shipment_Events")) assertEquals("logistics.shipment-events-value", resource);
                assertEquals(topic + "-value", cr.at("/spec/name").asText());
                assertEquals("schema-" + resource, config.at("/metadata/name").asText());
                assertEquals("schema-" + resource, cr.at("/spec/data/configRef").asText());
            }
        }
    }

    @Test void requiredFieldsMustBePresentOnEveryArrayItem() throws Exception {
        var event = generate("--required-if-always-present",
                xml("one.xml", "<e><item id='1' flag='a'>one</item><item id='2'/></e>"),
                xml("two.xml", "<e><item id='3' flag='b'>two</item></e>"));
        var item = event.getField("item").schema().getElementType();
        assertEquals(Schema.Type.STRING, item.getField("id").schema().getType());
        for (String field : List.of("flag", "itemText")) {
            assertTrue(item.getField(field).schema().isNullable());
            assertTrue(item.getField(field).hasDefaultValue());
        }
    }

    @Test void acceptsMaximumKafkaLengthAndDiagnosesInvalidNames() throws Exception {
        var topic = "a".repeat(249);
        SuggestSchema.run("--to", topic, "--out", dir.resolve("out").toString(), FIXTURES);
        assertEquals(topic, destination().to());
        for (var pair : Map.of("", "empty", "a/b", "'/' at position 2", ".", "reserved",
                "..", "reserved", topic + "b", "at most 249", "sample-xml", "must differ").entrySet()) {
            var error = assertThrows(IllegalArgumentException.class,
                    () -> SuggestSchema.run("--to", pair.getKey(), FIXTURES));
            assertTrue(error.getMessage().contains("--to") && error.getMessage().contains(pair.getValue()), error::getMessage);
        }
        assertThrows(IllegalArgumentException.class, () -> SuggestSchema.run("--name", "a.b", FIXTURES));
        assertThrows(IllegalArgumentException.class, () -> SuggestSchema.run("--namespace", "a..b", FIXTURES));
    }

    @Test @ResourceLock(Resources.SYSTEM_OUT)
    void helpPrintsUsageAndExampleWithoutInputs() {
        var output = new ByteArrayOutputStream();
        var previous = System.out;
        try (var stream = new PrintStream(output)) {
            System.setOut(stream);
            SuggestSchema.main(new String[]{"--help"});
        } finally {
            System.setOut(previous);
        }
        assertTrue(output.toString().contains("Usage: suggest-schema.sh"));
        assertTrue(output.toString().contains("Example: scripts/suggest-schema.sh"));
    }

    @Test void filterUsesOrderedCasesAndExcludesBrokenSelectorsFromDefault() throws Exception {
        xml("one.xml", "<e type='x' first='1'/>");
        xml("two.xml", "<e type='xy' second='2'/>");
        xml("three.xml", "<e type='z' third='3'/>");
        xml("four.xml", "<e missing='4'/>");
        xml("five.xml", "<e><type>x</type><type>z</type></e>");
        var base = List.of("--out", dir.resolve("out").toString(), dir.toString(), "--select", "/type",
                "--equals", "x", "--matches", "x.*");
        var args = new ArrayList<>(base);
        SuggestSchema.run(args.toArray(String[]::new));
        String schema = read("sample-xml-avro-value.avsc");
        assertTrue(schema.contains("second") && !schema.contains("first") && !schema.contains("third"));
        args.add("--default");
        SuggestSchema.run(args.toArray(String[]::new));
        assertTrue(read("sample-xml-avro-value.avsc").contains("third"));
        String report = read("report.txt");
        for (String part : List.of("Selected 1 of 5", "SELECTOR_MISSING=1", "SELECTOR_REPEATED=1"))
            assertTrue(report.contains(part), report);
        args.addAll(List.of("--in", "z,b"));
        var error = assertThrows(IllegalArgumentException.class, () -> SuggestSchema.run(args.toArray(String[]::new)));
        assertTrue(error.getMessage().contains("Selected 0 of 5"));
    }

    @Test void rejectsIncompleteOrInvalidFiltersBeforeReadingSamples() {
        for (String options : List.of("--select /x", "--prefix x", "--select /x --default",
                "--select /x --in a,", "--select /x --matches [", "--select x --prefix a"))
            assertThrows(IllegalArgumentException.class, () -> SuggestSchema.run((options + " nonexistent.xml").split(" ")));
    }

    @Test void selectsOnHeaderBeforeInferringAndCheckingOnlyTheIndexedBody() throws Exception {
        String envelope = "<Envelope><Header kind=' Order '/><Body><Order id='01'/><Order id='02'/></Body></Envelope>";
        var schema = generate("--select", "/Header/kind", "--equals", "Order", "--record-path", "/Body/Order/1",
                "--unknown-fields", "strict", xml("order", envelope), xml("other", "<Envelope><Header kind='Other'/></Envelope>"));
        assertEquals("Order", schema.getName());
        assertEquals("/Body/Order/1", destination().recordPath());
        assertEquals(1, schema.getFields().size());
        assertEquals("02", converter(schema).convert(envelope).get("id"));
        assertFalse(read("report.txt").contains("incompatible"));
        var whole = generate("--unknown-fields", "strict", xml("all", envelope));
        var header = (GenericRecord) converter(whole).convert(envelope).get("Header");
        assertEquals(" Order ", header.get("kind"));
        var error = assertThrows(ConversionException.class, () -> converter(whole).convert(
                envelope.replace("<Header ", "<Header extra='x' ")));
        assertEquals(ConversionException.Reason.UNKNOWN_FIELDS, error.reason());
        assertTrue(error.getMessage().contains("Header.@extra"));
    }

    @Test void rejectsInvalidAbsentAndUnindexedRepeatedRecordPaths() throws Exception {
        String file = xml("events", "<e><a>one</a><a>two</a></e>");
        for (String path : List.of("a", "/~2", "/missing", "/a", "/a/2")) {
            var error = assertThrows(IllegalArgumentException.class, () -> generate("--record-path", path, file));
            assertTrue(error.getMessage().contains(path), error.getMessage());
        }
    }

    @Test void reportsRecordAndFieldChangesAndUsesLowerCamelForText() throws Exception {
        String source = "<Order><Order order-id='01'><Note lang='en'>ok</Note>"
                + "<REMARKS source='erp'>hello</REMARKS></Order></Order>";
        var schema = generate(xml("order", source));
        var order = (GenericRecord) converter(schema).convert(source).get("Order");
        assertEquals("Order2", order.getSchema().getName());
        assertEquals("ok", ((GenericRecord) order.get("Note")).get("noteText"));
        assertEquals("hello", ((GenericRecord) order.get("REMARKS")).get("remarksText"));
        String report = read("report.txt");
        for (var change : List.of("Order -> Order2", "Order.order-id -> orderId", "Order.Note.#text -> noteText"))
            assertTrue(report.contains(change), report);
    }

    @Test void reportsNestedRecordRenamedToAvoidAnExistingBaseName() throws Exception {
        String base = xml("base.avsc", """
                {"type":"record","name":"Order","fields":[]}
                """);
        var schema = generate("--base", base, xml("env", "<Envelope><Body><Order id='01'/></Body></Envelope>"));
        assertEquals("Order2", optional(optional(schema, "Body"), "Order").getName());
        assertTrue(read("report.txt").contains("Body.Order: Order -> Order2"));
    }

    @Test void everyMatcherReportsExclusionsAndWarnsBelowFiveSelectedSamples() throws Exception {
        String a = xml("a", "<e type='a'/>");
        String b = xml("b", "<e type='b'/>");
        for (String matcher : List.of("--equals", "--prefix", "--matches", "--in", "--default")) {
            var args = new ArrayList<>(List.of("--select", "/type", a, b));
            if (matcher.equals("--default")) args.addAll(List.of("--equals", "b", "--default"));
            else args.addAll(List.of(matcher, "a"));
            generate(args.toArray(String[]::new));
            String report = read("report.txt");
            assertTrue(report.contains("Selected 1 of 2 samples, excluded 1"), report);
            assertTrue(report.contains("WARN fewer than 5"), report);
            args.addAll(List.of(a, a, a, a));
            generate(args.toArray(String[]::new));
            assertTrue(read("report.txt").contains("Selected 5 of 6 samples, excluded 1"));
            assertFalse(read("report.txt").contains("WARN"));
        }
    }
}
