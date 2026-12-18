package io.graxa.convert;

import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class UnknownFieldsTest {
    private static final Schema SCHEMA = new Schema.Parser().parse("""
            {"type":"record","name":"Event","fields":[
              {"name":"id","type":"string"},
              {"name":"extras","type":["null",{"type":"map","values":"string"}],"default":null}
            ]}
            """);

    private XmlToAvro converter(String mode) {
        return new XmlToAvro(SCHEMA, null, Map.of("id", "uid"), mode);
    }

    @Test void capturesOnlyUnconsumedValuesRelativeToRecord() {
        var converter = new XmlToAvro(SCHEMA, "/event", Map.of("id", "uid"), "capture:extras");
        var result = converter.convert("""
                <doc ignored="x" xmlns:m="urn:test"><event uid="A" extras="original">
                  <detail><m:ship m:draft=""/><remarks source="AIS">text</remarks>
                    <sensor fov="1"/><sensor fov="2"/><a.b/><a><b>value</b></a></detail>
                  <uid2 attr="x">before<x/>after</uid2>
                </event></doc>""");
        assertEquals("A", result.get("id"));
        var extras = (Map<?, ?>) result.get("extras");
        assertEquals(Map.ofEntries(
                Map.entry("@extras", "original"), Map.entry("detail.ship.@draft", ""),
                Map.entry("detail.remarks", "text"), Map.entry("detail.remarks.@source", "AIS"),
                Map.entry("detail.sensor[0].@fov", "1"), Map.entry("detail.sensor[1].@fov", "2"),
                Map.entry("detail.a\\.b", ""), Map.entry("detail.a.b", "value"),
                Map.entry("uid2", "beforeafter"), Map.entry("uid2.@attr", "x"), Map.entry("uid2.x", "")), extras);
        assertEquals(extras.keySet().stream().map(Object::toString).sorted().toList(), new ArrayList<>(extras.keySet()));
    }

    @Test void separatesAttributesAndTextEvenWhenNamesCollide() {
        var result = converter("capture:extras").convert("<e uid='A' n='one'><n>two</n></e>");
        assertEquals(Map.of("@n", "one", "n", "two"), result.get("extras"));
        assertEquals(Map.of(), converter("capture:extras").convert("<e uid='A'/>").get("extras"));
    }

    @Test void tracksNestedRecordsArraysMapsAndScalarText() {
        var schema = new Schema.Parser().parse("""
                {"type":"record","name":"R","fields":[
                  {"name":"sensor","type":{"type":"array","items":{"type":"record","name":"Sensor",
                    "fields":[{"name":"id","type":"int"}]}}},
                  {"name":"labels","type":{"type":"map","values":"string"}},
                  {"name":"extras","type":{"type":"map","values":"string"}}
                ]}""");
        var result = new XmlToAvro(schema, null, null, "capture:extras").convert("""
                <e><sensor id="1" fov="x"/><sensor id="2">other</sensor>
                <labels><key attr="v">mapped</key></labels></e>""");
        assertEquals(Map.of("sensor[0].@fov", "x", "sensor[1]", "other", "labels.key.@attr", "v"),
                result.get("extras"));
    }

    @Test void strictSortsPathsAndOmitsValues() {
        var strict = converter("strict");
        assertEquals("A", strict.convert("<e uid='A'/>").get("id"));
        var error = assertThrows(ConversionException.class,
                () -> strict.convert("<e uid='A'><z>secret</z><a b='hidden'>text</a></e>"));
        assertEquals(ConversionException.Reason.UNKNOWN_FIELDS, error.reason());
        assertEquals("Unknown fields: a, a.@b, z", error.getMessage());
    }

    @Test void strictCountsOmittedPathsWithinUtf8Budget() {
        String xml = "<e uid='A'><a/><" + "船".repeat(340) + "/><海/></e>";
        var error = assertThrows(ConversionException.class, () -> converter("strict").convert(xml));
        assertTrue(error.getMessage().getBytes(StandardCharsets.UTF_8).length <= 1024);
        assertEquals("Unknown fields: a, 海 … and 1 more", error.getMessage());
    }

    @Test void rejectInvalidCaptureFields() {
        for (String name : new String[]{"id", "absent"}) {
            var error = assertThrows(IllegalArgumentException.class, () -> converter("capture:" + name));
            assertTrue(error.getMessage().contains(name));
        }
    }

    @Test void realExampleCapturesEmptyAttributesAndIgnoresIndentation() throws Exception {
        var xml = Files.readString(Path.of("../examples/logistics/samples/04-vessel-arrival-estimated.xml"));
        var converter = new XmlToAvro(SCHEMA, null, Map.of("id", "eventId"), "capture:extras");
        var extras = (Map<?, ?>) converter.convert(xml).get("extras");
        assertEquals("", extras.get("extensions.vessel.@flag"));
        assertEquals("NORDSEE AURORA", extras.get("extensions.vessel.@name"));
        assertEquals("NRSL224518873", extras.get("reference"));
        assertFalse(extras.containsKey("@eventId"));
        assertFalse(extras.containsKey("extensions"));
        assertFalse(extras.containsKey("#text"));
    }

    @Test void recordPathIndexesRepeatedRootsAndPreservesWhitespace() {
        var converter = new XmlToAvro(SCHEMA, "/e/1", Map.of("id", "uid"), "capture:extras");
        var result = converter.convert("<d><e uid='1' a='1'/><e uid='2'>  </e></d>");
        assertEquals("2", result.get("id"));
        assertEquals(Map.of("#text", "  "), result.get("extras"));
    }

    @Test void failedUnionBranchDoesNotConsumeFields() {
        var schema = new Schema.Parser().parse("""
                {"type":"record","name":"R","fields":[
                  {"name":"item","type":[
                    {"type":"record","name":"A","fields":[{"name":"a","type":"int"},{"name":"missing","type":"int"}]},
                    {"type":"record","name":"B","fields":[{"name":"b","type":"int"}]}]},
                  {"name":"extras","type":{"type":"map","values":"string"}}
                ]}""");
        var result = new XmlToAvro(schema, null, null, "capture:extras").convert("<e><item a='1' b='2'/></e>");
        assertEquals(Map.of("item.@a", "1"), result.get("extras"));
    }
}
