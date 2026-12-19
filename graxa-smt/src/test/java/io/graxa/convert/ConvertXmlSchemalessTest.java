package io.graxa.convert;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static io.graxa.convert.ConversionException.Reason.RECORD_PATH_NOT_FOUND;
import static io.graxa.convert.ConversionException.Reason.SHAPE_INVALID;
import static io.graxa.convert.ConvertXmlTypedTest.failure;
import static io.graxa.convert.ConvertXmlTypedTest.record;
import static org.junit.jupiter.api.Assertions.*;

/** Schemaless mode, the exact fixtures of plan section 4.6 (section 10, tests 11 and the schemaless part of 9). */
class ConvertXmlSchemalessTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    private static ConvertXml<SourceRecord> schemaless(String recordPath) {
        var smt = new ConvertXml.Value<SourceRecord>();
        smt.configure(recordPath.isEmpty() ? Map.of() : Map.of(ConvertXml.RECORD_PATH, recordPath));
        return smt;
    }

    /** The converted value, written by JsonConverter with schemas.enable=false. */
    private static String json(String recordPath, String xml) {
        SourceRecord out = schemaless(recordPath).apply(record(xml));
        assertNull(out.valueSchema(), "schemaless");
        assertInstanceOf(Map.class, out.value());
        return new String(converter(false).fromConnectData("t", out.valueSchema(), out.value()));
    }

    private static JsonConverter converter(boolean isKey) {
        var converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", "false"), isKey);
        return converter;
    }

    @Test void theMappingOfSection46() {
        assertEquals("{\"a\":\"\"}", json("", "<r><a/></r>"));
        assertEquals("{\"a\":null}", json("",
                "<r xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\"><a xsi:nil=\"true\"/></r>"));
        assertEquals("{\"a\":[\"1\",\"2\"]}", json("", "<r><a>1</a><a>2</a></r>"));
        assertEquals("{\"a\":[\"x\",\"y\"]}", json("", "<r a=\"x\"><a>y</a></r>"));
        assertEquals("{}", json("", "<r/>"));
        assertEquals("{\"#text\":\"hey\"}", json("", "<r>hey</r>"));
        assertEquals("{\"a\":{\"#text\":[\"before\",\"after\"],\"b\":\"\"}}", json("", "<r><a>before<b/>after</a></r>"));
        assertEquals("{\"a\":[{\"id\":\"1\",\"#text\":\"x\"},{\"id\":\"2\",\"#text\":\"y\"}]}",
                json("", "<r><a id=\"1\">x</a><a id=\"2\">y</a></r>"));
        assertEquals("{\"a\":\" x \"}", json("", "<r><a> x </a></r>"), "leaf text not trimmed");
        assertEquals("{\"#text\":\"12\"}", json("", "<amount>12</amount>"), "the whole document");
    }

    @Test void payments() throws IOException {
        String xml = Files.readString(Path.of("../examples/payments/samples/01-sepa-eur.xml"));
        SourceRecord out = schemaless("/Document/FIToFICstmrCdtTrf/CdtTrfTxInf").apply(record(xml));
        @SuppressWarnings("unchecked") var value = (Map<String, Object>) out.value();
        assertEquals(Map.of("InstrId", "INSTR-0098812", "EndToEndId", "INV-2026-4471",
                "UETR", "4f8c2a71-93d0-4e5b-b6a2-1c7e09d35f48"), value.get("PmtId"));
        assertEquals(Map.of("Ccy", "EUR", "#text", "1250.00"), value.get("IntrBkSttlmAmt"));

        var written = JSON.readTree(converter(false).fromConnectData("t", null, value));
        assertEquals(JSON.valueToTree(value), written);
        assertEquals("Köln", written.at("/Cdtr/PstlAdr/TwnNm").asText());
    }

    @Test void theSelectedNodeMustHaveFields() {
        assertTrue(failure(schemaless("/amount"), "<r><amount>12</amount></r>", SHAPE_INVALID).contains("at recordPath /amount, found a value without fields"));
        failure(schemaless("/a"), "<r><a/></r>", SHAPE_INVALID);
        assertTrue(failure(schemaless("/a"), "<r><a><b>1</b></a><a><b>2</b></a></r>", SHAPE_INVALID).contains("a repeated element"));
        failure(schemaless("/missing"), "<r><a/></r>", RECORD_PATH_NOT_FOUND);
    }

    @Test void schemalessKeySerializesThroughJson() {
        var smt = new ConvertXml.Key<SourceRecord>();
        smt.configure(Map.of());
        SourceRecord out = smt.apply(new SourceRecord(null, null, "t", null,
                Schema.STRING_SCHEMA, "<k><id>7</id></k>", Schema.STRING_SCHEMA, "v"));
        assertNull(out.keySchema());
        assertEquals("{\"id\":\"7\"}", new String(converter(true).fromConnectData("t", out.keySchema(), out.key())));
        assertEquals("v", out.value());
    }
}
