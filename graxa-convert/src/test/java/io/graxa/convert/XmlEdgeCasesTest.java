package io.graxa.convert;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class XmlEdgeCasesTest {
    private static final Schema EVENT = new Schema.Parser().parse("""
            {"type":"record","name":"event","fields":[
              {"name":"uid","type":["null","string"],"default":null},
              {"name":"detail","type":["null",{"type":"record","name":"Detail","fields":[
                {"name":"contact","type":["null",{"type":"record","name":"Contact","fields":[
                  {"name":"callsign","type":["null","string"],"default":null}]}],"default":null},
                {"name":"link","type":["null",{"type":"array","items":{"type":"record","name":"Link","fields":[
                  {"name":"uid","type":["null","string"],"default":null}]}}],"default":null}]}],"default":null},
              {"name":"extras","type":["null",{"type":"map","values":"string"}],"default":null}]}""");

    @Test void anEmptyElementIsARecordWithAllFieldsAbsent() {
        // empty-as-null false, as SuggestSchema generates: <detail/> used to fail with SHAPE_INVALID.
        for (String mode : new String[]{"drop", "strict", "capture:extras"}) {
            var converter = new XmlToAvro(EVENT, null, Map.of(), mode, false);
            GenericRecord record = converter.convert("<event uid=\"u\"><detail/></event>");
            var detail = (GenericRecord) record.get("detail");
            assertNotNull(detail, mode);
            assertNull(detail.get("contact"), mode);
            assertNull(detail.get("link"), mode);
            if (mode.startsWith("capture")) assertEquals(Map.of(), record.get("extras"), "<detail/> is not an unknown field");
            var nested = (GenericRecord) ((GenericRecord) converter.convert("<event><detail><contact/></detail></event>")
                    .get("detail")).get("contact");
            assertNull(nested.get("callsign"), mode);
        }
        // With empty-as-null (the route default) an empty element is still null.
        assertNull(new XmlToAvro(EVENT, null, Map.of(), "drop", true).convert("<event><detail/></event>").get("detail"));
    }

    @Test void anElementWithTextIsStillNotARecord() {
        var error = assertThrows(ConversionException.class,
                () -> new XmlToAvro(EVENT, null, Map.of(), "drop", false).convert("<event><detail>text</detail></event>"));
        assertEquals(ConversionException.Reason.SHAPE_INVALID, error.reason());
    }

    @Test void entitiesAreNeverExpandedAndAPlainDoctypeIsHarmless() {
        var converter = new XmlToAvro(EVENT, null, Map.of());
        // External entity (XXE): Jackson's XML factory disables DTD support, so it stays undeclared.
        var external = assertThrows(ConversionException.class, () -> converter.convert(
                "<?xml version=\"1.0\"?><!DOCTYPE event [<!ENTITY x SYSTEM \"file:///etc/hosts\">]><event uid=\"&x;\"/>"));
        assertEquals(ConversionException.Reason.XML_MALFORMED, external.reason());
        assertTrue(external.getMessage().contains("Undeclared general entity"), external.getMessage());
        // Internal entity expansion (billion laughs) fails the same way, before any expansion.
        var internal = assertThrows(ConversionException.class, () -> converter.convert(
                "<!DOCTYPE event [<!ENTITY a \"aaaa\"><!ENTITY b \"&a;&a;&a;&a;\">]><event uid=\"&b;\"/>"));
        assertEquals(ConversionException.Reason.XML_MALFORMED, internal.reason());
        assertEquals("plain", converter.convert("<!DOCTYPE event><event uid=\"plain\"/>").get("uid").toString());
    }
}
