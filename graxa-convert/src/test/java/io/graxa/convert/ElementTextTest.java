package io.graxa.convert;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.graxa.convert.ConversionException.Reason.*;
import static org.junit.jupiter.api.Assertions.*;

class ElementTextTest {
    private static final Schema EVENT = new Schema.Parser().parse("""
            {"type":"record","name":"Event","fields":[
              {"name":"remarks","type":{"type":"array","items":{"type":"record","name":"Remark","fields":[
                {"name":"source","type":["null","string"]},
                {"name":"value","type":["null","string"]}
              ]}}},
              {"name":"extras","type":["null",{"type":"map","values":"string"}],"default":null}
            ]}""");

    private XmlToAvro converter(String mode) {
        return new XmlToAvro(EVENT, null, Map.of("value", "#text"), mode);
    }

    @Test void repeatedElementsCanHaveTextAttributesOrBoth() {
        var record = converter("strict").convert("""
                <event><remarks source="AIS"> one &amp; two </remarks>
                <remarks>plain</remarks><remarks source="GPS"/></event>""");
        var remarks = (List<?>) record.get("remarks");
        var first = (GenericRecord) remarks.getFirst();
        assertEquals("AIS", first.get("source"));
        assertEquals(" one & two ", first.get("value"));
        assertEquals("plain", ((GenericRecord) remarks.get(1)).get("value"));
        assertNull(((GenericRecord) remarks.get(2)).get("value"));
    }

    @Test void captureAndStrictOnlyReportUnusedValues() {
        String xml = "<event><remarks source='AIS' lang='en'>hello<other>x</other></remarks></event>";
        assertEquals(Map.of("remarks.@lang", "en", "remarks.other", "x"),
                converter("capture:extras").convert(xml).get("extras"));
        var error = assertThrows(ConversionException.class, () -> converter("strict").convert(xml));
        assertEquals(UNKNOWN_FIELDS, error.reason());
        assertEquals("Unknown fields: remarks.@lang, remarks.other", error.getMessage());
    }

    @Test void rootTextUsesSchemaTypeAndNormalMissingRules() {
        var schema = new Schema.Parser().parse("""
                {"type":"record","name":"Reading","fields":[{"name":"amount","type":"int"}]}""");
        var converter = new XmlToAvro(schema, null, Map.of("amount", "#text"));
        assertEquals(42, converter.convert("<reading unit='m'>42</reading>").get("amount"));
        var error = assertThrows(ConversionException.class, () -> converter.convert("<reading unit='m'/>"));
        assertEquals(FIELD_MISSING, error.reason());
        assertTrue(error.getMessage().contains("Reading.amount"));
    }

    @Test void rejectsSplitText() {
        var error = assertThrows(ConversionException.class, () -> converter(null).convert(
                "<event><remarks source='AIS'>left<x/>right</remarks></event>"));
        assertEquals(SHAPE_INVALID, error.reason());
        assertTrue(error.getMessage().contains("Event.remarks[].value"));
    }

    @Test void onlyExactReservedNameAndScalarTargetsAreAccepted() {
        for (String name : List.of("", " ", " #text", "#text ", "#Text", "#other", "#text2"))
            assertThrows(IllegalArgumentException.class, () -> new XmlToAvro(EVENT, null, Map.of("value", name)));
        assertThrows(IllegalArgumentException.class, () -> new XmlToAvro(EVENT, null, Map.of("remarks", "#text")));
    }
}
