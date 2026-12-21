package io.graxa.convert;

import io.confluent.connect.avro.AvroData;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

/** Typed conversion (plan section 10, tests 1, 2 and 6). */
class ConvertXmlTypedTest {
    static final String XSD = ConvertXmlConfigTest.XSD;
    static final Path SAMPLES = Path.of("../examples/logistics/samples");
    static final Path INVALID = Path.of("../examples/logistics/invalid");

    @TempDir Path dir;

    static ConvertXml<SourceRecord> logistics() {
        var smt = new ConvertXml.Value<SourceRecord>();
        smt.configure(Map.of(ConvertXml.XSD_FILE, XSD, ConvertXml.XSD_ROOT, "ShipmentEvent"));
        return smt;
    }

    static SourceRecord record(Object value) {
        return new SourceRecord(null, null, "t", null, null, null, Schema.OPTIONAL_BYTES_SCHEMA, value);
    }

    static String sample(String name) throws IOException {
        return Files.readString(SAMPLES.resolve(name));
    }

    static List<Path> samples() throws IOException {
        try (Stream<Path> files = Files.list(SAMPLES)) {
            var xml = files.filter(f -> f.toString().endsWith(".xml")).sorted().toList();
            assertEquals(10, xml.size(), "the 10 logistics samples");
            return xml;
        }
    }

    /** The DataException's message, which must start with a conversion reason. */
    static String failure(ConvertXml<SourceRecord> smt, Object value, ConversionException.Reason reason) {
        var e = assertThrows(DataException.class, () -> smt.apply(record(value)));
        assertTrue(e.getMessage().startsWith(reason + ": "), e.getMessage());
        assertInstanceOf(ConversionException.class, e.getCause());
        assertEquals(reason + ": " + ((ConversionException) e.getCause()).detail(), e.getMessage(), "one code, as before");
        return e.getMessage();
    }

    // Test 1: the value schema is AvroData's view of suggest-schema's XSD-only schema, same fixed options.
    @Test void samplesConvertWithTheXsdOnlySchema() throws IOException {
        SuggestSchema.run("--xsd", XSD, "--root", "ShipmentEvent", "--required-from-xsd", "--out", dir.toString());
        var avsc = new org.apache.avro.Schema.Parser().parse(dir.resolve("sample-xml-avro-value.avsc").toFile());
        Schema expected = new AvroData(16).toConnectSchema(avsc);

        var smt = logistics();
        for (Path file : samples()) {
            SourceRecord out = smt.apply(record(Files.readAllBytes(file)));
            assertEquals(expected, out.valueSchema(), file.toString());
            assertInstanceOf(Struct.class, out.value());
            ((Struct) out.value()).validate();
        }
        Struct first = (Struct) smt.apply(record(sample("01-vessel-departure-actual.xml"))).value();
        assertEquals("NRSL2612000481", first.get("shipmentId"));
        assertEquals("NRSL", first.getStruct("carrier").get("scac"));
    }

    @Test void wildcardExtensionsAreAccepted() throws IOException {
        var smt = logistics();
        Struct reefer = (Struct) smt.apply(record(sample("05-reefer-loaded.xml"))).value();
        assertFalse(reefer.getStruct("extensions").getArray("temperature").isEmpty());
        // A vendor element the XSD doesn't declare is dropped (unknown.fields=drop), not an error.
        assertNotNull(smt.apply(record(sample("10-vendor-telematics.xml"))).value());
    }

    @Test void invalidSamplesFailWithTheirReasonFirst() throws IOException {
        var smt = logistics();
        var expected = Map.of(
                "local-time-without-offset.xml", ConversionException.Reason.VALUE_INVALID,
                "missing-event-type.xml", ConversionException.Reason.FIELD_MISSING,
                "missing-shipment-id.xml", ConversionException.Reason.FIELD_MISSING,
                "truncated.xml", ConversionException.Reason.XML_MALFORMED);
        expected.forEach((name, reason) -> {
            try { failure(smt, Files.readAllBytes(INVALID.resolve(name)), reason); }
            catch (IOException e) { throw new AssertionError(e); }
        });
    }

    // Test 2: root and naming.
    @Test void anotherRootFailsEvenWithTheRightChildren() throws IOException {
        String xml = sample("01-vessel-departure-actual.xml").replace("ShipmentEvent", "Invoice");
        String message = failure(logistics(), xml, ConversionException.Reason.SHAPE_INVALID);
        assertTrue(message.contains("expected root <ShipmentEvent>, found <Invoice>"), message);
    }

    @Test void theRootIsComparedByLocalNameOnly() throws IOException {
        String xml = sample("01-vessel-departure-actual.xml").replace("urn:example:logistics:tracking:1", "urn:another");
        assertInstanceOf(Struct.class, logistics().apply(record(xml)).value());
    }

    @Test void anEnvelopeNamesTheRecordAfterTheSelectedElement() {
        var smt = new ConvertXml.Value<SourceRecord>();
        smt.configure(Map.of(ConvertXml.XSD_FILE, "src/test/resources/xsd/envelope.xsd",
                ConvertXml.RECORD_PATH, "/Body/Order"));
        String order = "<Order><orderId>A1</orderId><quantity>3</quantity></Order>";
        SourceRecord out = smt.apply(record("<Envelope><Header sender=\"x\"/><Body>" + order + "</Body></Envelope>"));
        assertEquals("Order", out.valueSchema().name());
        assertEquals("A1", ((Struct) out.value()).get("orderId"));
        assertEquals(3, ((Struct) out.value()).get("quantity"));
        // The root check still uses the envelope.
        String message = failure(smt, order, ConversionException.Reason.SHAPE_INVALID);
        assertTrue(message.contains("expected root <Envelope>, found <Order>"), message);
    }

    // Test 6: parser integration, through the SMT.
    @Test void parserEdgeCases() throws IOException {
        var smt = logistics();
        String xml = sample("01-vessel-departure-actual.xml");
        byte[] bad = {'<', 'a', '>', (byte) 0xC3, (byte) 0x28, '<', '/', 'a', '>'};
        failure(smt, bad, ConversionException.Reason.XML_MALFORMED);
        assertNotNull(smt.apply(record(("\uFEFF" + xml).getBytes(UTF_8))).value(), "a BOM is accepted");
        failure(smt, xml.replace("encoding=\"UTF-8\"", "encoding=\"ISO-8859-1\""), ConversionException.Reason.XML_MALFORMED);
        failure(smt, xml + "<ShipmentEvent/>", ConversionException.Reason.XML_MALFORMED);
        String deep = "<x>".repeat(201) + "</x>".repeat(201);
        failure(smt, xml.replace("<extensions>", "<extensions>" + deep), ConversionException.Reason.XML_MALFORMED);
    }

    @Test void aLargeShallowDocumentConverts() throws IOException {
        String big = "N".repeat(5 * 1024 * 1024);
        String xml = sample("01-vessel-departure-actual.xml").replace("NRSL2612000481", big);
        Struct out = (Struct) logistics().apply(record(xml.getBytes(UTF_8))).value();
        assertEquals(big.length(), out.getString("shipmentId").length());
    }
}
