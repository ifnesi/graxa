package io.graxa.convert;

import io.confluent.connect.avro.AvroConverter;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.storage.Converter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Map;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

/** What the SMT does to the record around the conversion (plan section 10, tests 7 and 9). */
class ConvertXmlRecordTest {
    private static final String SCOPE = "graxa-smt-record-test";
    private static final Map<String, String> TYPED =
            Map.of(ConvertXml.XSD_FILE, ConvertXmlTypedTest.XSD, ConvertXml.XSD_ROOT, "ShipmentEvent");

    private static String xml() throws IOException {
        return ConvertXmlTypedTest.sample("01-vessel-departure-actual.xml");
    }

    private static <R extends ConnectRecord<R>> ConvertXml<R> value() {
        ConvertXml<R> smt = new ConvertXml.Value<>();
        smt.configure(TYPED);
        return smt;
    }

    private static <R extends ConnectRecord<R>> ConvertXml<R> key() {
        ConvertXml<R> smt = new ConvertXml.Key<>();
        smt.configure(TYPED);
        return smt;
    }

    private static ConnectHeaders headers() {
        var headers = new ConnectHeaders();
        headers.addString("file.name", "01.xml");
        return headers;
    }

    private static SourceRecord source(Schema keySchema, Object key, Schema valueSchema, Object value, Integer partition) {
        return new SourceRecord(Map.of("file", "01.xml"), Map.of("offset", 7L), "topic", partition,
                keySchema, key, valueSchema, value, 1_700_000_000_000L, headers());
    }

    /** Sink coordinates that differ from the original ones, as after a topic-renaming SMT. */
    private static SinkRecord sink(Schema keySchema, Object key, Schema valueSchema, Object value) {
        return new SinkRecord("renamed", 2, keySchema, key, valueSchema, value, 42L, 1_700_000_000_000L,
                TimestampType.LOG_APPEND_TIME, headers(), "original", 5, 99L);
    }

    /** Everything a ConnectRecord carries, except the operating side. */
    private static void sameRecordMetadata(ConnectRecord<?> in, ConnectRecord<?> out) {
        assertEquals(in.topic(), out.topic());
        assertEquals(in.kafkaPartition(), out.kafkaPartition());
        assertEquals(in.timestamp(), out.timestamp());
        assertEquals(in.headers(), out.headers());
    }

    private static void sameSourceMetadata(SourceRecord in, SourceRecord out) {
        sameRecordMetadata(in, out);
        assertEquals(in.sourcePartition(), out.sourcePartition());
        assertEquals(in.sourceOffset(), out.sourceOffset());
    }

    private static void sameSinkMetadata(SinkRecord in, SinkRecord out) {
        sameRecordMetadata(in, out);
        assertEquals(42L, out.kafkaOffset());
        assertEquals(TimestampType.LOG_APPEND_TIME, out.timestampType());
        assertEquals("original", out.originalTopic());
        assertEquals(5, out.originalKafkaPartition());
        assertEquals(99L, out.originalKafkaOffset());
    }

    @AfterEach void dropMockRegistry() { MockSchemaRegistry.dropScope(SCOPE); }

    // Test 7: everything outside the operating side is unchanged.
    @Test void valueSideOfASourceRecord() throws IOException {
        SourceRecord in = source(Schema.STRING_SCHEMA, "k", Schema.BYTES_SCHEMA, xml().getBytes(UTF_8), 3);
        SourceRecord out = ConvertXmlRecordTest.<SourceRecord>value().apply(in);
        sameSourceMetadata(in, out);
        assertSame(in.keySchema(), out.keySchema());
        assertEquals(in.key(), out.key());
        assertEquals("ShipmentEvent", out.valueSchema().name());
        assertInstanceOf(Struct.class, out.value());
    }

    @Test void valueSideOfASinkRecord() throws IOException {
        SinkRecord in = sink(Schema.STRING_SCHEMA, "k", Schema.BYTES_SCHEMA, xml().getBytes(UTF_8));
        SinkRecord out = ConvertXmlRecordTest.<SinkRecord>value().apply(in);
        sameSinkMetadata(in, out);
        assertSame(in.keySchema(), out.keySchema());
        assertEquals(in.key(), out.key());
        assertInstanceOf(Struct.class, out.value());
    }

    @Test void keySideOfASinkRecord() throws IOException {
        SinkRecord in = sink(Schema.STRING_SCHEMA, xml(), Schema.STRING_SCHEMA, "v");
        SinkRecord out = ConvertXmlRecordTest.<SinkRecord>key().apply(in);
        sameSinkMetadata(in, out);
        assertEquals("ShipmentEvent", out.keySchema().name());
        assertInstanceOf(Struct.class, out.key());
        assertSame(in.valueSchema(), out.valueSchema());
        assertEquals("v", out.value());
    }

    @Test void keySideOfASourceRecord() throws IOException {
        SourceRecord in = source(Schema.STRING_SCHEMA, xml(), Schema.STRING_SCHEMA, "v", 3);
        SourceRecord out = ConvertXmlRecordTest.<SourceRecord>key().apply(in);
        sameSourceMetadata(in, out);
        assertEquals("ShipmentEvent", out.keySchema().name());
        assertInstanceOf(Struct.class, out.key());
        assertSame(in.valueSchema(), out.valueSchema());
        assertEquals("v", out.value());
    }

    // Test 9: input types, whatever the operating schema says.
    @Test void stringBytesAndByteBuffersGiveTheSameResult() throws IOException {
        ConvertXml<SourceRecord> smt = value();
        byte[] bytes = xml().getBytes(UTF_8);
        Object expected = smt.apply(source(null, null, Schema.STRING_SCHEMA, xml(), 0)).value();
        assertEquals(expected, smt.apply(source(null, null, Schema.BYTES_SCHEMA, bytes, 0)).value());

        byte[] padded = new byte[bytes.length + 10];
        System.arraycopy(bytes, 0, padded, 5, bytes.length);
        ByteBuffer heap = ByteBuffer.wrap(padded, 5, bytes.length);                 // non-zero position
        ByteBuffer direct = ByteBuffer.allocateDirect(bytes.length).put(bytes).flip();
        ByteBuffer sliced = ByteBuffer.wrap(padded).position(5).slice().limit(bytes.length);
        ByteBuffer readOnly = ByteBuffer.wrap(bytes).asReadOnlyBuffer();
        for (ByteBuffer buffer : new ByteBuffer[]{heap, direct, sliced, readOnly}) {
            int position = buffer.position(), limit = buffer.limit();
            assertEquals(expected, smt.apply(source(null, null, Schema.BYTES_SCHEMA, buffer, 0)).value());
            assertEquals(position, buffer.position(), "the caller's position is untouched");
            assertEquals(limit, buffer.limit());
        }
    }

    @Test void theOperatingSchemaIsIgnoredAndReplaced() throws IOException {
        ConvertXml<SourceRecord> smt = value();
        byte[] bytes = xml().getBytes(UTF_8);
        for (Schema schema : new Schema[]{Schema.BYTES_SCHEMA, Schema.OPTIONAL_BYTES_SCHEMA, Schema.STRING_SCHEMA,
                Schema.OPTIONAL_STRING_SCHEMA, null, Schema.INT32_SCHEMA}) {
            SourceRecord out = smt.apply(source(null, null, schema, bytes, 0));
            assertEquals("ShipmentEvent", out.valueSchema().name(), String.valueOf(schema));
        }
    }

    @Test void anUnsupportedTypeFails() {
        Schema schema = SchemaBuilder.struct().field("xml", Schema.STRING_SCHEMA).build();
        var struct = new Struct(schema).put("xml", "<ShipmentEvent/>");
        var e = assertThrows(DataException.class,
                () -> ConvertXmlRecordTest.<SourceRecord>value().apply(source(null, null, schema, struct, 0)));
        assertEquals("SHAPE_INVALID: expected XML as String, byte[] or ByteBuffer, found " + Struct.class.getName(),
                e.getMessage());
        assertInstanceOf(ConversionException.class, e.getCause());
    }

    @Test void aNullOperatingSidePassesThrough() throws IOException {
        SourceRecord tombstone = source(Schema.STRING_SCHEMA, "k", null, null, 0);
        assertSame(tombstone, ConvertXmlRecordTest.<SourceRecord>value().apply(tombstone));
        SourceRecord noKey = source(null, null, Schema.STRING_SCHEMA, xml(), 0);
        assertSame(noKey, ConvertXmlRecordTest.<SourceRecord>key().apply(noKey));
    }

    @Test void keyOfATombstoneIsConvertedAndTheTombstoneStays() throws IOException {
        SourceRecord out = ConvertXmlRecordTest.<SourceRecord>key().apply(source(Schema.STRING_SCHEMA, xml(), null, null, 0));
        assertInstanceOf(Struct.class, out.key());
        assertNull(out.value());
        assertNull(out.valueSchema());
    }

    @Test void keyWithoutAPartitionKeepsNone() throws IOException {
        SourceRecord out = ConvertXmlRecordTest.<SourceRecord>key().apply(source(Schema.STRING_SCHEMA, xml(), null, null, null));
        assertNull(out.kafkaPartition());
    }

    @Test void convertedKeySerializesThroughAvroAndJson() throws IOException {
        SourceRecord out = ConvertXmlRecordTest.<SourceRecord>key().apply(source(Schema.STRING_SCHEMA, xml(), null, null, 0));
        var avro = new AvroConverter();
        avro.configure(Map.of("schema.registry.url", "mock://" + SCOPE), true);
        var json = new JsonConverter();
        json.configure(Map.of("converter.type", "key"), true);
        for (Converter converter : new Converter[]{avro, json}) {
            byte[] bytes = converter.fromConnectData("topic", out.keySchema(), out.key());
            SchemaAndValue back = converter.toConnectData("topic", bytes);
            // Lossless: the key read back serializes to the same data. AvroConverter's schema read back
            // carries the registry version, so it registers as a new schema id: compare after Avro's
            // 5-byte header (magic byte, schema id).
            String name = converter.getClass().getSimpleName();
            byte[] again = converter.fromConnectData("topic", back.schema(), back.value());
            int header = converter instanceof AvroConverter ? 5 : 0;
            assertArrayEquals(Arrays.copyOfRange(bytes, header, bytes.length),
                    Arrays.copyOfRange(again, header, again.length), name);
            assertEquals(out.key().toString(), back.value().toString(), name);
        }
    }
}
