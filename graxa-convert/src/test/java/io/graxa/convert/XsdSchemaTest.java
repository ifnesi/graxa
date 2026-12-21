package io.graxa.convert;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** SuggestSchema --xsd: the structure comes from the XSD; samples only fill what it leaves open. */
class XsdSchemaTest {
    @TempDir Path dir;
    private static final String XSD = "../examples/logistics/xsd/shipment-event.xsd";
    private static final String SAMPLES = "../examples/logistics/samples";
    private static final String SUBJECT = "shipment-xml-avro-value";
    private static final String NS = "xmlns=\"urn:example:logistics:tracking:1\"";

    private Schema generate(String... args) throws IOException {
        var all = new ArrayList<>(List.of("--from", "shipment-xml", "--out", dir.resolve("out").toString()));
        all.addAll(List.of(args));
        SuggestSchema.run(all.toArray(String[]::new));
        return new Schema.Parser().parse(read(SUBJECT + ".avsc"));
    }

    private String read(String name) throws IOException {
        return Files.readString(dir.resolve("out").resolve(name));
    }

    private XmlToAvro converter(Schema schema) throws IOException {
        Path file = dir.resolve("full.yaml");
        Files.writeString(file, read("routes.yaml") + "applicationId: sample\ndlqTopic: dead\n");
        var d = Routes.load(file.toString()).routes().getFirst().destinations().getFirst();
        return new XmlToAvro(schema, d.recordPath(), d.rename(), d.unknownFields(), d.emptyAsNull());
    }

    private String xml(String name, String content) throws IOException {
        return Files.writeString(dir.resolve(name), content).toString();
    }

    /** The non-null branch of an optional field (asserting it is optional with a null default). */
    private static Schema optional(Schema record, String field) {
        var f = record.getField(field);
        assertNotNull(f, field);
        assertTrue(f.hasDefaultValue(), field);
        assertEquals(Schema.Type.NULL, f.schema().getTypes().getFirst().getType(), field);
        return f.schema().getTypes().getLast();
    }

    private static String sample(String name) { return SAMPLES + "/" + name; }

    @Test void xsdAloneGivesTypesArraysAndDocsWithoutSamples() throws Exception {
        Schema event = generate("--xsd", XSD, "--root", "ShipmentEvent");
        assertEquals("One milestone in the life of a shipment", event.getDoc());
        assertEquals(Schema.Type.DOUBLE, optional(event, "schemaVersion").getType());
        assertEquals("timestamp-millis", optional(event, "occurredAt").getLogicalType().getName());
        assertTrue(event.getField("occurredAt").doc().contains("time stamp"));
        assertEquals("XSD xs:decimal >= 1.0", event.getField("schemaVersion").doc());
        Schema location = optional(event, "location");
        for (String axis : List.of("lat", "lon")) assertEquals(Schema.Type.DOUBLE, optional(location, axis).getType());
        assertTrue(location.getField("lat").doc().contains(">= -90"), location.getField("lat").doc());
        // Imported from another namespace: the pattern facet becomes documentation.
        assertEquals(Schema.Type.STRING, optional(location, "unLocode").getType());
        Schema extensions = optional(event, "extensions");
        // The wildcard admits every carrier extension; how often each occurs is unknown, so arrays by default.
        for (String name : List.of("vessel", "seal", "temperature", "customs", "delay", "proofOfDelivery",
                "handlingInstructions", "plannedRoute"))
            assertEquals(Schema.Type.ARRAY, optional(extensions, name).getType(), name);
        assertNull(extensions.getField("ShipmentEvent"), "an ancestor is never admitted by a wildcard");
        Schema port = optional(optional(optional(extensions, "plannedRoute").getElementType(), "leg").getElementType(), "port");
        assertEquals(Schema.Type.ARRAY, port.getType());
        assertEquals(Schema.Type.ARRAY, optional(event, "reference").getType(), "maxOccurs unbounded");
        String report = read("report.txt");
        assertTrue(report.contains("xsd ShipmentEvent/extensions: wildcard admits 8 global elements as arrays"), report);
        assertTrue(report.contains("Samples: 0"), report);
    }

    @Test void singleWildcardElementsWithSealArraysConvertEverySample() throws Exception {
        // Schema from four samples; the other six only need to convert.
        Schema event = generate("--xsd", XSD, "--wildcard-elements", "single", "--array-fields", "seal",
                "--unknown-fields", "capture:extras", sample("01-vessel-departure-actual.xml"),
                sample("02-truck-departure-estimated.xml"), sample("03-vessel-arrival-actual.xml"),
                sample("04-vessel-arrival-estimated.xml"));
        Schema extensions = optional(event, "extensions");
        assertEquals(Schema.Type.RECORD, optional(extensions, "vessel").getType());
        assertEquals(Schema.Type.ARRAY, optional(extensions, "seal").getType());
        assertFalse(read("report.txt").contains("incompatible samples"), read("report.txt"));

        var converter = converter(event);
        Map<String, GenericRecord> out = new java.util.TreeMap<>();
        for (Path file : XmlInputs.expand(List.of(Path.of(SAMPLES))))
            out.put(file.getFileName().toString(), converter.convert(Files.readString(file)));
        assertEquals(10, out.size());
        var departure = out.get("01-vessel-departure-actual.xml");
        assertEquals(2, ((List<?>) ((GenericRecord) departure.get("extensions")).get("seal")).size());
        var reference = (GenericRecord) ((List<?>) departure.get("reference")).getFirst();
        assertEquals("BOL", reference.get("type").toString());
        assertEquals("NRSL224518873", reference.get("referenceText").toString());
        // schemaVersion="1.0" is a double because the XSD says xs:decimal, whatever the samples looked like.
        assertEquals(1.0, out.get("09-receipt-minimal.xml").get("schemaVersion"));
        assertEquals(java.time.Instant.parse("2026-12-12T08:00:00Z").toEpochMilli(), out.get("09-receipt-minimal.xml").get("occurredAt"));
        var rail = (GenericRecord) out.get("08-rail-departure.xml").get("extensions");
        assertNotNull(rail, "<extensions/> is an empty record");
        assertNull(rail.get("vessel"));
        var proof = (GenericRecord) ((GenericRecord) out.get("07-delivered.xml").get("extensions")).get("proofOfDelivery");
        assertEquals(java.time.Instant.parse("2026-12-17T09:11:38Z").toEpochMilli(), proof.get("signedAt"));
        // A vendor element the four samples never showed is captured, declared values are not.
        var extras = (Map<?, ?>) out.get("10-vendor-telematics.xml").get("extras");
        assertEquals("SAI-GATE-3", extras.get("extensions.geofence.@zone").toString());
        assertFalse(extras.keySet().stream().anyMatch(k -> k.toString().startsWith("extensions.temperature")), extras.toString());
    }

    @Test void samplesFillOnlyWhatTheXsdLeavesOpen() throws Exception {
        String sample = xml("a.xml", """
                <ShipmentEvent %s eventId="e1" schemaVersion="1.2" eventType="TRANSPORT.DEPA.ACT" occurredAt="2026-11-06T10:00:00Z">
                  <shipmentId>S1</shipmentId><carrier scac="NRSL"/>
                  <location unLocode="NLRTM" extra="x"/>
                  <extensions><geofence zone="z"/><temperature actual="1" vendor="v"/></extensions>
                </ShipmentEvent>""".formatted(NS));
        Schema event = generate("--xsd", XSD, "--wildcard-elements", "single", sample);
        assertNull(optional(event, "location").getField("extra"), "location is closed in the XSD");
        assertNotNull(optional(optional(event, "extensions"), "geofence").getField("zone"));
        // temperature was admitted by the extensions wildcard; its xs:anyAttribute leaves it open.
        assertNotNull(optional(optional(event, "extensions"), "temperature").getField("vendor"));
        String report = read("report.txt");
        assertTrue(report.contains("not in XSD location @extra (1x, left to unknown-fields)"), report);
    }

    @Test void requiredFromXsdFollowsUseAndMinOccurs() throws Exception {
        Schema event = generate("--xsd", XSD, "--root", "ShipmentEvent", "--wildcard-elements", "single", "--required-from-xsd");
        for (String name : List.of("eventId", "eventType", "schemaVersion", "occurredAt", "shipmentId", "carrier", "location"))
            assertNotEquals(Schema.Type.UNION, event.getField(name).schema().getType(), name);
        Schema carrier = event.getField("carrier").schema();
        assertEquals(Schema.Type.STRING, carrier.getField("scac").schema().getType(), "scac is use=required");
        optional(carrier, "name");
        Schema extensions = optional(event, "extensions");
        Schema temperature = optional(extensions, "temperature");
        assertEquals(Schema.Type.DOUBLE, temperature.getField("actual").schema().getType(), "actual is use=required");
        assertEquals(Schema.Type.DOUBLE, optional(temperature, "setpoint").getType());
        Schema leg = optional(extensions, "plannedRoute").getField("leg").schema();
        assertEquals(Schema.Type.ARRAY, leg.getType(), "leg has the default minOccurs 1");
        assertEquals(Schema.Type.ARRAY, leg.getElementType().getField("port").schema().getType(), "port has minOccurs 2");
        optional(event, "recordedAt");
    }

    @Test void mapsGenericXsdConstructs() throws Exception {
        xml("common.xsd", """
                <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
                  <xs:complexType name="Base">
                    <xs:sequence><xs:element name="id" type="xs:unsignedLong"/></xs:sequence>
                    <xs:attribute name="active" type="xs:boolean" default="true"/>
                  </xs:complexType>
                </xs:schema>""");
        String xsd = xml("order.xsd", """
                <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
                  <xs:include schemaLocation="common.xsd"/>
                  <xs:element name="Order">
                    <xs:annotation><xs:documentation>An order &amp; its lines</xs:documentation></xs:annotation>
                    <xs:complexType>
                      <xs:complexContent>
                        <xs:extension base="Base">
                          <xs:sequence>
                            <xs:element name="placed" type="xs:dateTime"/>
                            <xs:element name="day" type="xs:date" minOccurs="0"/>
                            <xs:choice>
                              <xs:element name="email" type="xs:string"/>
                              <xs:element name="phone" type="xs:string"/>
                            </xs:choice>
                            <xs:element name="Line" maxOccurs="unbounded">
                              <xs:complexType>
                                <xs:sequence>
                                  <xs:element name="qty" type="xs:int"/>
                                  <xs:element name="price">
                                    <xs:complexType><xs:simpleContent>
                                      <xs:extension base="xs:decimal"><xs:attribute name="currency" type="xs:string"/></xs:extension>
                                    </xs:simpleContent></xs:complexType>
                                  </xs:element>
                                  <xs:element ref="Note" minOccurs="0"/>
                                </xs:sequence>
                              </xs:complexType>
                            </xs:element>
                            <xs:element name="tags"><xs:simpleType><xs:list itemType="xs:int"/></xs:simpleType></xs:element>
                            <xs:element name="status">
                              <xs:simpleType><xs:restriction base="xs:string">
                                <xs:enumeration value="open"/><xs:enumeration value="closed"/>
                              </xs:restriction></xs:simpleType>
                            </xs:element>
                            <xs:element name="size"><xs:simpleType><xs:union memberTypes="xs:int xs:double"/></xs:simpleType></xs:element>
                          </xs:sequence>
                        </xs:extension>
                      </xs:complexContent>
                    </xs:complexType>
                  </xs:element>
                  <xs:element name="Note">
                    <xs:complexType mixed="true">
                      <xs:sequence><xs:element ref="Note" minOccurs="0"/></xs:sequence>
                    </xs:complexType>
                  </xs:element>
                </xs:schema>""");
        Schema order = generate("--xsd", xsd, "--required-from-xsd");
        assertEquals("An order & its lines", order.getDoc());
        assertEquals(Schema.Type.LONG, order.getField("id").schema().getType(), "inherited from Base");
        assertEquals(Schema.Type.BOOLEAN, optional(order, "active").getType());
        assertEquals("XSD default true", order.getField("active").doc());
        assertEquals("timestamp-millis", order.getField("placed").schema().getLogicalType().getName());
        assertEquals("date", optional(order, "day").getLogicalType().getName(), "xs:date is an Avro date");
        optional(order, "email"); // a choice branch is never required
        optional(order, "phone");
        Schema line = order.getField("Line").schema().getElementType();
        assertEquals(Schema.Type.INT, line.getField("qty").schema().getType());
        Schema price = line.getField("price").schema();
        assertEquals(Schema.Type.DOUBLE, optional(price, "priceText").getType());
        assertEquals(Schema.Type.STRING, optional(price, "currency").getType());
        // Note contains Note: the recursion is cut where the type repeats.
        Schema note = optional(line, "Note");
        assertEquals(Schema.Type.STRING, optional(note, "noteText").getType());
        assertNull(note.getField("Note"));
        assertEquals(Schema.Type.STRING, order.getField("tags").schema().getType());
        assertEquals(Schema.Type.STRING, order.getField("status").schema().getType());
        assertEquals("XSD xs:string one of open|closed", order.getField("status").doc());
        assertEquals(Schema.Type.DOUBLE, order.getField("size").schema().getType());
        String report = read("report.txt");
        assertTrue(report.contains("xsd Order/id: unbounded xs:integer mapped to long"), report);
        assertTrue(report.contains("recursive type cut here"), report);

        var record = converter(order).convert("""
                <Order active="false"><id>7</id><placed>2026-01-01T00:00:00Z</placed><phone>1</phone>
                  <Line><qty>2</qty><price currency="CHF">9.5</price><Note>n</Note></Line>
                  <tags>1 2</tags><status>open</status><size>3</size></Order>""");
        var first = (GenericRecord) ((List<?>) record.get("Line")).getFirst();
        assertEquals(9.5, ((GenericRecord) first.get("price")).get("priceText"));
        assertEquals("n", ((GenericRecord) first.get("Note")).get("noteText").toString());
    }

    @Test void exactDecimalsDatesAndTimesFromXsdAndSamples() throws Exception {
        String xsd = xml("payment.xsd", """
                <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
                  <xs:simpleType name="Amount">
                    <xs:restriction base="xs:decimal"><xs:totalDigits value="18"/><xs:fractionDigits value="5"/></xs:restriction>
                  </xs:simpleType>
                  <xs:element name="Payment">
                    <xs:complexType>
                      <xs:sequence>
                        <xs:element name="amount" type="Amount"/>
                        <xs:element name="units"><xs:simpleType>
                          <xs:restriction base="xs:decimal"><xs:totalDigits value="4"/></xs:restriction>
                        </xs:simpleType></xs:element>
                        <xs:element name="rate" type="xs:decimal"/>
                        <xs:element name="settles" type="xs:date"/>
                        <xs:element name="cutOff" type="xs:time"/>
                      </xs:sequence>
                    </xs:complexType>
                  </xs:element>
                </xs:schema>""");
        Schema payment = generate("--xsd", xsd, "--required-from-xsd");
        var amount = (org.apache.avro.LogicalTypes.Decimal) payment.getField("amount").schema().getLogicalType();
        assertEquals(18, amount.getPrecision());
        assertEquals(5, amount.getScale());
        assertEquals(0, ((org.apache.avro.LogicalTypes.Decimal) payment.getField("units").schema().getLogicalType()).getScale());
        assertEquals(Schema.Type.DOUBLE, payment.getField("rate").schema().getType(), "no totalDigits: precision unknown");
        assertTrue(read("report.txt").contains("xs:decimal without totalDigits mapped to double"), read("report.txt"));
        assertEquals("date", payment.getField("settles").schema().getLogicalType().getName());
        assertEquals("time-millis", payment.getField("cutOff").schema().getLogicalType().getName());
        var record = converter(payment).convert("""
                <Payment><amount>1250.5</amount><units>12</units><rate>0.25</rate>
                  <settles>2026-12-16</settles><cutOff>16:30:00</cutOff></Payment>""");
        assertEquals((int) java.time.LocalDate.parse("2026-12-16").toEpochDay(), record.get("settles"));
        assertEquals(59_400_000, record.get("cutOff"));

        String sample = xml("dated.xml", "<Payment><settles>2026-12-16</settles><note>2026-99-99</note></Payment>");
        Schema inferred = generate("--timestamps", sample);
        assertEquals("date", optional(inferred, "settles").getLogicalType().getName());
        assertEquals(Schema.Type.STRING, optional(inferred, "note").getType(), "not a real date");
    }

    @Test void recordPathWalksTheDeclaredEnvelope() throws Exception {
        String xsd = xml("env.xsd", """
                <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
                  <xs:element name="Envelope"><xs:complexType><xs:sequence>
                    <xs:element name="Body"><xs:complexType><xs:sequence>
                      <xs:element name="Order"><xs:complexType>
                        <xs:attribute name="id" type="xs:string"/>
                      </xs:complexType></xs:element>
                    </xs:sequence></xs:complexType></xs:element>
                  </xs:sequence></xs:complexType></xs:element>
                </xs:schema>""");
        Schema order = generate("--xsd", xsd, "--record-path", "/Body/Order");
        assertEquals("Order", order.getName());
        assertNotNull(order.getField("id"));
        var error = assertThrows(IllegalArgumentException.class, () -> generate("--xsd", xsd, "--record-path", "/Body/Nope"));
        assertTrue(error.getMessage().contains("Envelope/Body declares no element Nope"), error.getMessage());
    }

    @Test void refusesSchemasOutsideLocalFiles() throws Exception {
        String xsd = xml("remote.xsd", """
                <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
                  <xs:include schemaLocation="http://example.invalid/other.xsd"/>
                  <xs:element name="a" type="xs:string"/>
                </xs:schema>""");
        var error = assertThrows(IllegalArgumentException.class, () -> generate("--xsd", xsd));
        assertTrue(error.getMessage().contains("refusing non-local schema location http://example.invalid/other.xsd"), error.getMessage());
    }

    @Test void validatesXsdOptions() throws Exception {
        String sample = xml("a.xml", "<a/>");
        assertTrue(assertThrows(IllegalArgumentException.class, () -> generate("--root", "ShipmentEvent", sample))
                .getMessage().contains("need --xsd"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> generate("--array-fields", "x", "--single-fields", "x", sample))
                .getMessage().contains("both --array-fields and --single-fields"));
        assertThrows(IllegalArgumentException.class, () -> generate("--xsd", XSD, "--wildcard-elements", "some"));
        var roots = assertThrows(IllegalArgumentException.class, () -> generate("--xsd", XSD));
        assertTrue(roots.getMessage().contains("--root is required") && roots.getMessage().contains("ShipmentEvent"), roots.getMessage());
        var unknown = assertThrows(IllegalArgumentException.class, () -> generate("--xsd", XSD, "--root", "ShipmentEvnt"));
        assertTrue(unknown.getMessage().contains("not a global element"), unknown.getMessage());
        assertThrows(IllegalArgumentException.class, () -> generate("--xsd", dir.resolve("missing.xsd").toString(), "--root", "a"));
    }

    @Test void brokenAndForeignSamplesAreSkippedAndCounted() throws Exception {
        String broken = xml("broken.xml", "<ShipmentEvent eventId=\"x\"><location");
        String other = xml("other.xml", "<other/>");
        // The first sample that parses gives the root.
        Schema event = generate("--xsd", XSD, "--wildcard-elements", "single", broken, SAMPLES, other);
        assertEquals("ShipmentEvent", event.getName());
        String report = read("report.txt");
        assertTrue(report.contains("Excluded 2 of 12 samples (malformed=1, other root than the XSD's=1)"), report);
        assertTrue(report.contains("WARN skipped malformed sample 1: XML parsing failed"), report);
        assertTrue(report.contains("Samples: 10"), report);
        // Without an XSD a broken sample is skipped too; conflicting roots still stop the run.
        generate(broken, SAMPLES);
        assertTrue(read("report.txt").contains("Excluded 1 of 11 samples (malformed=1)"), read("report.txt"));
        assertThrows(IllegalArgumentException.class, () -> generate(other, SAMPLES));
        assertThrows(IllegalArgumentException.class, () -> generate(broken));
    }

    @Test void anEmptyElementAddsNoTextField() throws Exception {
        Schema withXsd = generate("--xsd", XSD, "--wildcard-elements", "single", SAMPLES);
        assertNull(optional(withXsd, "extensions").getField("extensionsText"), "<extensions/> is an empty record");
        Schema samplesOnly = generate(SAMPLES);
        assertNull(optional(samplesOnly, "extensions").getField("extensionsText"));
        assertNotNull(converter(samplesOnly).convert(Files.readString(Path.of(sample("08-rail-departure.xml")))).get("extensions"));
    }

    @Test void arrayAndSingleOverridesWorkWithoutXsd() throws Exception {
        // Each of these samples has a single seal; the override still makes it an array.
        Schema event = generate("--array-fields", "seal", "--single-fields", "nothing",
                sample("05-reefer-loaded.xml"), sample("06-gate-out-released.xml"));
        Schema extensions = optional(event, "extensions");
        assertEquals(Schema.Type.ARRAY, optional(extensions, "seal").getType());
        var record = converter(event).convert(Files.readString(Path.of(sample("05-reefer-loaded.xml"))));
        assertEquals(1, ((List<?>) ((GenericRecord) record.get("extensions")).get("seal")).size());
        assertTrue(read("report.txt").contains("WARN override nothing matched no field"), read("report.txt"));
    }

    @Test void routeAndManifestStayDeployable() throws Exception {
        generate("--xsd", XSD, "--root", "ShipmentEvent", "--unknown-fields", "capture:extras", "--cfk");
        assertTrue(Files.exists(dir.resolve("out").resolve(SUBJECT + ".yaml")), "--cfk writes the manifest");
        var routes = new ObjectMapper(new YAMLFactory()).readTree(read("routes.yaml"));
        assertEquals("@root", routes.at("/routes/0/select").asText());
        assertEquals("ShipmentEvent", routes.at("/routes/0/cases/0/equals").asText(), "even without samples, from --root");
        var route = routes.at("/routes/0/cases/0");
        assertEquals("capture:extras", route.get("unknown-fields").asText());
        assertEquals("handling-instructions", route.at("/rename/handlingInstructions").asText());
        Path config = dir.resolve("config.yaml");
        Files.writeString(config, read("routes.yaml") + "applicationId: sample\ndlqTopic: dead\n");
        var err = new java.io.ByteArrayOutputStream();
        assertEquals(0, ValidateRoutes.run(new String[]{config.toString(), "--schemas", dir.resolve("out").toString()},
                new java.io.PrintStream(new java.io.ByteArrayOutputStream()), new java.io.PrintStream(err)), err::toString);
    }
}
