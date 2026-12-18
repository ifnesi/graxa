package io.graxa.convert;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class XmlToAvroTest {

    private static final Schema SCHEMA = new Schema.Parser().parse("""
            {"type": "record", "name": "Order", "namespace": "com.example", "fields": [
              {"name": "orderId", "type": "string"},
              {"name": "amount",  "type": "double"},
              {"name": "note",    "type": ["null", "string"], "default": null},
              {"name": "status",  "type": {"type": "enum", "name": "Status", "symbols": ["NEW", "DONE"]}},
              {"name": "items",   "type": {"type": "array", "items": {"type": "record", "name": "Item", "fields": [
                  {"name": "sku", "type": "string"}, {"name": "qty", "type": "int"}]}}}
            ]}""");

    @Test
    void convertsNestedXmlWithRenameAndRecordPath() {
        String xml = """
                <Envelope><Order>
                  <OrderID>A-1</OrderID><amount>12.50</amount><status>NEW</status>
                  <items><sku>X</sku><qty>2</qty></items>
                  <items><sku>Y</sku><qty>1</qty></items>
                </Order></Envelope>""";
        GenericRecord r = new XmlToAvro(SCHEMA, "/Order", Map.of("orderId", "OrderID")).convert(xml);
        assertEquals("A-1", r.get("orderId").toString());
        assertEquals(12.5, r.get("amount"));
        assertNull(r.get("note"));
        assertEquals("NEW", r.get("status").toString());
        assertEquals(2, ((List<?>) r.get("items")).size());
    }

    @Test
    void singleRepeatedElementBecomesOneItemArray() {
        String xml = "<Order><orderId>B</orderId><amount>1</amount><status>DONE</status><items><sku>Z</sku><qty>3</qty></items></Order>";
        GenericRecord r = new XmlToAvro(SCHEMA, null, null).convert(xml);
        assertEquals(1, ((List<?>) r.get("items")).size());
    }

    @Test
    void missingRequiredFieldIsRejected() {
        String xml = "<Order><amount>1</amount><status>NEW</status></Order>";
        assertThrows(ConversionException.class, () -> new XmlToAvro(SCHEMA, null, null).convert(xml));
    }

    @Test
    void badNumberNamesTheField() {
        String xml = "<Order><orderId>C</orderId><amount>abc</amount><status>NEW</status></Order>";
        ConversionException e = assertThrows(ConversionException.class, () -> new XmlToAvro(SCHEMA, null, null).convert(xml));
        assertEquals("Order.amount: not a double: \"abc\"", e.getMessage());
    }

    @Test
    void unknownEnumSymbolIsRejected() {
        String xml = "<Order><orderId>D</orderId><amount>1</amount><status>MAYBE</status></Order>";
        ConversionException e = assertThrows(ConversionException.class, () -> new XmlToAvro(SCHEMA, null, null).convert(xml));
        assertTrue(e.getMessage().startsWith("Order.status: \"MAYBE\" is not one of"), e.getMessage());
    }

    @Test
    void booleanIsStrict() {
        Schema s = new Schema.Parser().parse(
                "{\"type\":\"record\",\"name\":\"F\",\"fields\":[{\"name\":\"flag\",\"type\":\"boolean\"}]}");
        assertEquals(true, new XmlToAvro(s, null, null).convert("<F><flag>1</flag></F>").get("flag"));
        assertEquals(false, new XmlToAvro(s, null, null).convert("<F><flag>FALSE</flag></F>").get("flag"));
        assertThrows(ConversionException.class, () -> new XmlToAvro(s, null, null).convert("<F><flag>yes</flag></F>"));
    }

    @Test
    void malformedXmlIsRejected() {
        assertThrows(ConversionException.class, () -> new XmlToAvro(SCHEMA, null, null).convert("<Order><oops>"));
    }
}
