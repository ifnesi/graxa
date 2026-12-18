package io.graxa.convert;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;

import static io.graxa.convert.ConversionException.Reason.VALUE_INVALID;
import static org.junit.jupiter.api.Assertions.*;

class LogicalTypesTest {
    private static XmlToAvro converter(String type) {
        return new XmlToAvro(new Schema.Parser().parse("""
                {"type":"record","name":"Payment","fields":[{"name":"v","type":%s}]}
                """.formatted(type)), null, null);
    }

    private static Object convert(String type, String text) {
        return converter(type).convert("<Payment><v>" + text + "</v></Payment>").get("v");
    }

    private static ConversionException invalid(String type, String text) {
        var e = assertThrows(ConversionException.class, () -> convert(type, text));
        assertEquals(VALUE_INVALID, e.reason());
        assertTrue(e.getMessage().startsWith("Payment.v: "), e.getMessage());
        return e;
    }

    private static BigDecimal decimal(Object value, int scale) {
        var buffer = ((ByteBuffer) value).duplicate();
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return new BigDecimal(new BigInteger(bytes), scale);
    }

    static final String AMOUNT = "{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":18,\"scale\":5}";

    @ParameterizedTest
    @CsvSource({
            "1250.5,          1250.50000",
            "' 1250.50 ',     1250.50000",
            "-0.00001,        -0.00001",
            "+7,              7.00000",
            ".5,              0.50000",
            "12.,             12.00000",
            "1.2345600000,    1.23456",          // trailing zeros beyond the scale are exact
            "0,               0.00000",
            "9999999999999.99999, 9999999999999.99999"})
    void decimalIsExact(String text, String expected) {
        assertEquals(new BigDecimal(expected), decimal(convert(AMOUNT, text), 5));
    }

    @Test void decimalNeverRoundsOrOverflows() {
        assertTrue(invalid(AMOUNT, "1.234567").getMessage().contains("more than 5 decimal places (no rounding)"));
        assertTrue(invalid(AMOUNT, "10000000000000").getMessage()
                .contains("does not fit decimal(18,5): at most 13 digits before the point"));
        for (String bad : new String[]{"1e3", "1,5", "12 EUR", "NaN", "", "- 1", "0x10"})
            assertTrue(invalid(AMOUNT, bad).getMessage().contains("invalid decimal"), bad);
    }

    @Test void decimalRoundTripsThroughAvroWithItsConversion() throws IOException {
        var converter = converter(AMOUNT);
        GenericRecord record = converter.convert("<Payment><v>-42.10</v></Payment>");
        var out = new ByteArrayOutputStream();
        var encoder = EncoderFactory.get().binaryEncoder(out, null);
        new GenericDatumWriter<GenericRecord>(record.getSchema()).write(record, encoder);
        encoder.flush();
        var data = new GenericData();
        data.addLogicalTypeConversion(new org.apache.avro.Conversions.DecimalConversion());
        GenericRecord read = new GenericDatumReader<GenericRecord>(record.getSchema(), record.getSchema(), data)
                .read(null, DecoderFactory.get().binaryDecoder(out.toByteArray(), null));
        assertEquals(new BigDecimal("-42.10000"), read.get("v"));
    }

    @Test void nullableDecimalTakesEmptyAsNull() {
        assertNull(convert("[\"null\"," + AMOUNT + "]", ""));
        assertEquals(new BigDecimal("3.00000"), decimal(convert("[\"null\"," + AMOUNT + "]", "3"), 5));
    }

    @Test void dateIsDaysSinceEpoch() {
        String date = "{\"type\":\"int\",\"logicalType\":\"date\"}";
        assertEquals(20_438, convert(date, "2025-12-16"));
        assertEquals(0, convert(date, " 1970-01-01 "));
        assertEquals(-1, convert(date, "1969-12-31"));
        for (String bad : new String[]{"2026-02-30", "16/12/2026", "2026-12-16Z", "2026-12-16+01:00", "2026-12-16T00:00:00"})
            assertTrue(invalid(date, bad).getMessage().contains("expected YYYY-MM-DD"), bad);
    }

    @Test void timesAreSinceMidnight() {
        assertEquals(34_200_250, convert("{\"type\":\"int\",\"logicalType\":\"time-millis\"}", "09:30:00.250"));
        assertEquals(34_200_250_001L, convert("{\"type\":\"long\",\"logicalType\":\"time-micros\"}", "09:30:00.250001999"));
        assertEquals(34_200_000, convert("{\"type\":\"int\",\"logicalType\":\"time-millis\"}", "09:30"));
        for (String bad : new String[]{"25:00:00", "09:30:00Z", "09:30:00+01:00", "9:30"})
            invalid("{\"type\":\"int\",\"logicalType\":\"time-millis\"}", bad);
    }

    @Test void localTimestampsHaveNoOffset() {
        String millis = "{\"type\":\"long\",\"logicalType\":\"local-timestamp-millis\"}";
        assertEquals(1_797_413_400_000L, convert(millis, "2026-12-16T09:30:00"));
        assertEquals(1_797_413_400_123_456L,
                convert("{\"type\":\"long\",\"logicalType\":\"local-timestamp-micros\"}", "2026-12-16T09:30:00.123456"));
        assertTrue(invalid(millis, "2026-12-16T09:30:00Z").getMessage().contains("without offset"));
        String instant = "{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}";
        assertTrue(invalid(instant, "2026-12-16T09:30:00").getMessage().contains("with Z or an offset"));
    }

    @Test void uuidIsCheckedAndKeptAsSent() {
        String uuid = "{\"type\":\"string\",\"logicalType\":\"uuid\"}";
        assertEquals("E91D6C28-7b40-4a3f-85e2-0f9c3b16a7d5", convert(uuid, " E91D6C28-7b40-4a3f-85e2-0f9c3b16a7d5 ").toString());
        for (String bad : new String[]{"e91d6c28", "e91d6c287b404a3f85e20f9c3b16a7d5", "{e91d6c28-7b40-4a3f-85e2-0f9c3b16a7d5}"})
            assertTrue(invalid(uuid, bad).getMessage().contains("8-4-4-4-12"), bad);
    }

    @Test void attributesConvertToo() {
        var converter = new XmlToAvro(new Schema.Parser().parse("""
                {"type":"record","name":"Amt","fields":[
                  {"name":"Ccy","type":"string"},
                  {"name":"value","type":%s}]}""".formatted(AMOUNT)), null, java.util.Map.of("value", "#text"));
        var record = converter.convert("<Amt Ccy=\"EUR\">1250.50</Amt>");
        assertEquals("EUR", record.get("Ccy").toString());
        assertEquals(new BigDecimal("1250.50000"), decimal(record.get("value"), 5));
    }

    @Test void startupNamesTheProblem() {
        var e = assertThrows(IllegalArgumentException.class, () -> converter("{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":2,\"scale\":3}"));
        assertTrue(e.getMessage().contains("decimal needs precision >= 1 and 0 <= scale <= precision"), e.getMessage());
        e = assertThrows(IllegalArgumentException.class, () -> converter("{\"type\":\"long\",\"logicalType\":\"date\"}"));
        assertTrue(e.getMessage().contains("logicalType date must annotate int, not long"), e.getMessage());
        e = assertThrows(IllegalArgumentException.class, () -> converter("{\"type\":\"long\",\"logicalType\":\"timestamp-nanos\"}"));
        assertTrue(e.getMessage().contains("unsupported logicalType timestamp-nanos"), e.getMessage());
    }

    @Test void displayIsReadable() {
        var s = new Schema.Parser().parse(AMOUNT);
        assertEquals("-0.00001", Logical.display(s, ByteBuffer.wrap(BigInteger.valueOf(-1).toByteArray())));
        assertEquals("2026-12-16", Logical.display(new Schema.Parser().parse("{\"type\":\"int\",\"logicalType\":\"date\"}"), 20_803));
        assertEquals("1969-12-31T23:59:59.999999Z",
                Logical.display(new Schema.Parser().parse("{\"type\":\"long\",\"logicalType\":\"timestamp-micros\"}"), -1L));
    }
}
