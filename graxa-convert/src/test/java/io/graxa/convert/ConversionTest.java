package io.graxa.convert;

import org.apache.avro.Schema;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;

import static io.graxa.convert.ConversionException.Reason.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class ConversionTest {
    private Schema schema(String type) {
        return new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[{"name":"labels","type":%s}]}
                """.formatted(type));
    }

    private final XmlToAvro maps = new XmlToAvro(schema("""
            {"type":"map","values":"string"}
            """), null, null);

    @ParameterizedTest
    @ValueSource(strings = {"1e309", "NaN", "-Infinity", "0x1.0p2", "3f", "1.5d"})
    void doubleRequiresFiniteDecimal(String input) {
        var converter = new XmlToAvro(schema("\"double\""), null, null);
        var error = assertThrows(ConversionException.class,
                () -> converter.convert("<E><labels>" + input + "</labels></E>"));
        assertEquals(VALUE_INVALID, error.reason());
    }

    @ParameterizedTest
    @ValueSource(strings = {"true", "1", "false", "0"})
    void schemaBooleanNilFormsPreserveNonNilEmptyStrings(String flag) {
        var converter = new XmlToAvro(schema("[\"null\",\"string\"]"), "", Map.of(), "strict", false);
        var xml = "<R xmlns:xsi='http://www.w3.org/2001/XMLSchema-instance'><labels xsi:nil='%s'/></R>";
        var value = converter.convert(xml.formatted(flag)).get("labels");
        if (flag.equals("true") || flag.equals("1")) assertNull(value);
        else assertEquals("", value);
    }

    @Test void schemaInstanceMetadataIsSeparateFromOrdinaryAttributes() {
        Schema s = new Schema.Parser().parse("""
                {"type":"record","name":"E","fields":[
                  {"name":"name","type":"string"},
                  {"name":"opt","type":["string","null"],"default":"fallback"},
                  {"name":"extras","type":{"type":"map","values":"string"}}]}""");
        var converter = new XmlToAvro(s, null, null, "capture:extras", false);
        var record = converter.convert("""
                <E xmlns:i="http://www.w3.org/2001/XMLSchema-instance" i:type="Event" type="ordinary">
                  <name lang="en"/><opt note="keep" i:nil="true"/>
                </E>""");
        assertEquals("", record.get("name"));
        assertNull(record.get("opt"));
        assertEquals(Map.of("@type", "ordinary", "name.@lang", "en", "opt.@note", "keep"), record.get("extras"));
    }

    @Test void trimsTypedValuesAndUsesNonNullDefaultsBeforeNull() {
        var schema = new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[
                  {"name":"n","type":"int"},{"name":"x","type":"double"},
                  {"name":"state","type":{"type":"enum","name":"State","symbols":["ON","OFF"]}},
                  {"name":"active","type":"boolean"},
                  {"name":"name","type":["string","null"],"default":"fallback"}]}""");
        var rename = new java.util.HashMap<>(Map.of("name", "alias"));
        var converter = new XmlToAvro(schema, "", rename);
        rename.clear();
        var result = converter.convert("<e name='ignored' n=' -3 ' x=' 1.25 ' state=' ON ' active=' 0 '/>");
        assertEquals(-3, result.get("n"));
        assertEquals(1.25, result.get("x"));
        assertEquals("ON", result.get("state").toString());
        assertEquals(false, result.get("active"));
        assertEquals("fallback", result.get("name").toString());
    }

    @Test void missingFieldsUseWriterDefaultsButExplicitValuesWin() {
        var schema = new Schema.Parser().parse("""
                {"type":"record","name":"R","fields":[
                  {"name":"count","type":"int","default":42},
                  {"name":"active","type":["boolean","null"],"default":true},
                  {"name":"optional","type":["null","string"]}]}""");
        var converter = new XmlToAvro(schema, "", Map.of());
        var defaults = converter.convert("<R ignored='x'/>");
        assertEquals(42, defaults.get("count"));
        assertEquals(true, defaults.get("active"));
        assertNull(defaults.get("optional"));
        var explicit = converter.convert("<R count='0' active='false'/>");
        assertEquals(0, explicit.get("count"));
        assertEquals(false, explicit.get("active"));
    }

    @Test void preEpochMicrosRoundDownWithoutIntermediateOverflow() {
        String micros = "timestamp-micros";
        assertEquals(-1L, XmlToAvro.parseTimestamp("1969-12-31T23:59:59.999999999Z", micros));
        assertEquals(-1_750_000L, XmlToAvro.parseTimestamp("1969-12-31T23:59:58.250Z", micros));
        assertEquals(0L, XmlToAvro.parseTimestamp("1970-01-01T00:00:00Z", micros));
        var earliest = java.time.Instant.EPOCH.plus(Long.MIN_VALUE, java.time.temporal.ChronoUnit.MICROS);
        assertEquals(Long.MIN_VALUE, XmlToAvro.parseTimestamp(earliest.toString(), micros));
        assertThrows(ArithmeticException.class,
                () -> XmlToAvro.parseTimestamp(earliest.minusNanos(1_000).toString(), micros));
    }

    @Test void mapsAcceptChildrenAndEmptyElements() {
        assertEquals(Map.of("x", "y"), maps.convert("<E><labels><x>y</x></labels></E>").get("labels"));
        assertEquals(Map.of(), maps.convert("<E><labels/></E>").get("labels"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"<labels>blue</labels>", "<labels/><labels/>"})
    void rejectsInvalidMapShapes(String labels) {
        var e = assertThrows(ConversionException.class, () -> maps.convert("<E>" + labels + "</E>"));
        assertEquals(SHAPE_INVALID, e.reason());
        assertTrue(e.getMessage().contains("Event.labels"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{'type':'fixed','name':'Size','size':2}",
            "{'type':'fixed','name':'Amt','size':8,'logicalType':'decimal','precision':10,'scale':2}",
            "{'type':'bytes','logicalType':'decimal'}",
            "{'type':'bytes','logicalType':'decimal','precision':2,'scale':3}",
            "{'type':'long','logicalType':'date'}",
            "{'type':'string','logicalType':'money'}",
            "['null',{'type':'array','items':{'type':'map','values':{'type':'long','logicalType':'timestamp-nanos'}}}]"
    })
    void rejectsUnsupportedSchema(String type) {
        Schema s = schema(type.replace('\'', '"'));
        var e = assertThrows(IllegalArgumentException.class, () -> new XmlToAvro(s, null, null));
        assertTrue(e.getMessage().contains("Event.labels"));
    }

    @Test void nestedRenameValidationHandlesRecursion() {
        Schema s = schema("""
                ["null",{"type":"array","items":{"type":"map","values":{"type":"record","name":"Item",
                "fields":[{"name":"child","type":["null","Item"]}]}}}]
                """);
        new XmlToAvro(s, null, Map.of("child", "Child"));
        assertThrows(IllegalArgumentException.class, () -> new XmlToAvro(s, null, Map.of("typo", "Child")));
    }

    @Test void nullableMapDistinguishesMissingFromEmpty() {
        var converter = new XmlToAvro(schema("""
                ["null",{"type":"map","values":"int"}]
                """), null, null);
        assertNull(converter.convert("<E><other>1</other></E>").get("labels"));
        assertEquals(Map.of(), converter.convert("<E><labels/></E>").get("labels"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "  ", "<E/><E/>", "<E/>garbage", "invalid"})
    void malformedXml(String xml) {
        assertEquals(XML_MALFORMED, assertThrows(ConversionException.class, () -> maps.convert(xml)).reason());
    }

    @Test void missingPath() {
        var c = new XmlToAvro(schema("\"int\""), "/Body", null);
        assertEquals(RECORD_PATH_NOT_FOUND, assertThrows(ConversionException.class,
                () -> c.convert("<E><x>v</x></E>")).reason());
    }

    @Test void limitsRawValues() {
        var c = new XmlToAvro(schema("\"int\""), null, null);
        var e = assertThrows(ConversionException.class,
                () -> c.convert("<E><labels>" + "a".repeat(101) + "</labels></E>"));
        assertEquals(VALUE_INVALID, e.reason());
        assertTrue(e.getMessage().contains("a".repeat(100) + "…"));
    }

    @Test void boundsUtf8HeadersAndRemovesStaleTarget() throws Exception {
        String large = "a" + "🙂".repeat(3000);   // the ASCII prefix makes both limits fall inside a 4-byte character
        // Every DLQ writer's headers on the input are dropped: graxa's, a share group's, Connect's and Kafka Streams'.
        var original = new RecordHeaders().add(DeadLetter.PREFIX + "target.topic", new byte[1])
                .add(DeadLetter.PREFIX + "topic", "stale".getBytes(UTF_8)).add("__dlq.errors.topic", "q".getBytes(UTF_8))
                .add("__connect.errors.topic", "c".getBytes(UTF_8)).add("__streams.errors.topic", "s".getBytes(UTF_8))
                .add("producer", "kept".getBytes(UTF_8));
        var error = new ConversionException(SELECTOR_UNKNOWN, large);
        var result = new DeadLetter.Result(null, null, large.getBytes(UTF_8), error);
        var headers = DeadLetter.headers(original, result, large, "in", 0, 1, Long.MAX_VALUE);
        assertArrayEquals(Long.toString(Long.MAX_VALUE).getBytes(UTF_8),
                headers.lastHeader(DeadLetter.PREFIX + "original.timestamp").value());
        assertNull(headers.lastHeader(DeadLetter.PREFIX + "target.topic"));
        assertArrayEquals("in".getBytes(UTF_8), headers.lastHeader(DeadLetter.PREFIX + "topic").value());
        assertEquals(1, java.util.stream.StreamSupport.stream(headers.headers(DeadLetter.PREFIX + "topic").spliterator(), false).count());
        assertArrayEquals("kept".getBytes(UTF_8), headers.lastHeader("producer").value());
        assertNull(headers.lastHeader("__dlq.errors.topic"));
        assertNull(headers.lastHeader("__connect.errors.topic"));
        assertNull(headers.lastHeader("__streams.errors.topic"));
        for (var h : headers) UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(h.value()));   // valid UTF-8
        assertEquals(1 + 255 * 4, headers.lastHeader(DeadLetter.PREFIX + "message").value().length);   // 1,024-byte limit
        assertEquals(1 + 127 * 4, headers.lastHeader(DeadLetter.PREFIX + "group").value().length);     // 512-byte limit
    }

    @Test void rejectsMapWithAttributesAndText() {
        var e = assertThrows(ConversionException.class, () -> maps.convert("<E><labels a='x'>text</labels></E>"));
        assertEquals(SHAPE_INVALID, e.reason());
        assertTrue(e.getMessage().contains("Event.labels"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", " x", "x "})
    void rejectsBlankOrPaddedRenameValues(String xmlName) {
        var e = assertThrows(IllegalArgumentException.class,
                () -> new XmlToAvro(schema("\"string\""), null, Map.of("labels", xmlName)));
        assertTrue(e.getMessage().contains("labels"));
    }

    @Test void rejectsTextSplitByElements() {
        var strings = new XmlToAvro(schema("\"string\""), null, null);
        assertEquals("text", strings.convert("<E><labels a='x'>text</labels></E>").get("labels").toString());
        var e = assertThrows(ConversionException.class, () -> strings.convert("<E><labels>left<x/>right</labels></E>"));
        assertEquals(SHAPE_INVALID, e.reason());
        assertTrue(e.getMessage().contains("Event.labels"));
    }

    @Test void preservingEmptyStringsDoesNotChangeMissingWhitespaceOrCapture() {
        var event = new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[
                  {"name":"callsign","type":["null","string"]},
                  {"name":"extras","type":{"type":"map","values":"string"}}
                ]}""");
        for (boolean emptyAsNull : new boolean[]{true, false}) {
            var converter = new XmlToAvro(event, null, null, "capture:extras", emptyAsNull);
            var record = converter.convert("<e callsign='' x=''/>");
            assertEquals(emptyAsNull ? null : "", record.get("callsign"));
            assertEquals(Map.of("@x", ""), record.get("extras"));
            assertNull(converter.convert("<e x=''/>").get("callsign"));
            assertEquals("  ", converter.convert("<e callsign='  '/>").get("callsign"));
        }
    }

    @Test void emptyAsNullFalseUsesNormalParsingForNullableTypes() {
        var number = new XmlToAvro(schema("[\"null\",\"int\"]"), null, null, null, false);
        assertEquals(VALUE_INVALID, assertThrows(ConversionException.class,
                () -> number.convert("<e labels=''/>")).reason());
        var map = new XmlToAvro(schema("""
                ["null",{"type":"map","values":"string"}]
                """), null, null, null, false);
        assertEquals(Map.of(), map.convert("<e><labels/></e>").get("labels"));
    }
}
