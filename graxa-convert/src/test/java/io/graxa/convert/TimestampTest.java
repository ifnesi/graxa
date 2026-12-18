package io.graxa.convert;

import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static io.graxa.convert.ConversionException.Reason.VALUE_INVALID;
import static org.junit.jupiter.api.Assertions.*;

class TimestampTest {
    private XmlToAvro converter(String type, String logical) {
        var schema = new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[
                  {"name":"time","type":["null",{"type":"%s","logicalType":"%s"}]}
                ]}""".formatted(type, logical));
        return new XmlToAvro(schema, null, null);
    }

    @Test void millisAcceptsCotTimeAndEquivalentOffsets() {
        var converter = converter("long", "timestamp-millis");
        for (String time : new String[]{"2026-12-16T15:27:16.650Z", "2026-12-16T16:27:16.650+01:00",
                "2026-12-16T10:27:16.650999999-05:00"}) {
            assertEquals(1_797_434_836_650L, converter.convert("<e time='" + time + "'/>").get("time"));
        }
        assertNull(converter.convert("<e time=''/>").get("time"));
    }

    @Test void microsPreservesSixDigitsAndHandlesPreEpochTimes() {
        var converter = converter("long", "timestamp-micros");
        assertEquals(1_797_434_836_650123L,
                converter.convert("<e><time>2026-12-16T15:27:16.650123999Z</time></e>").get("time"));
        assertEquals(-1L, converter.convert("<e time='1969-12-31T23:59:59.999999999Z'/>").get("time"));
        assertEquals(0L, converter.convert("<e time='1970-01-01T01:00:00+01:00'/>").get("time"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"2026-12-16T15:27:16", "2026-02-30T15:27:16Z", "12345", "+999999999-01-01T00:00:00Z"})
    void invalidOrOverflowingTimestampsNameField(String raw) {
        for (String logical : new String[]{"timestamp-millis", "timestamp-micros"}) {
            var converter = converter("long", logical);
            var error = assertThrows(ConversionException.class, () -> converter.convert("<e time='" + raw + "'/>"));
            assertEquals(VALUE_INVALID, error.reason());
            assertTrue(error.getMessage().contains("Event.time"));
        }
    }

    @Test void rejectsTimestampOnWrongBaseTypeAndUnknownLogicalTypes() {
        assertThrows(IllegalArgumentException.class, () -> converter("string", "timestamp-millis"));
        assertThrows(IllegalArgumentException.class, () -> converter("int", "timestamp-micros"));
        assertThrows(IllegalArgumentException.class, () -> converter("long", "timestamp-other"));
    }
}
