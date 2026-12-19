package io.graxa.convert;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.confluent.connect.avro.AvroConverter;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Time;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The SMT's Struct through AvroConverter and the Schema Registry of docker-compose.yml (plan section
 * 4.3; section 10, tests 3, 4 and 12). Each test has its own topics, so no subject state leaks.
 */
@Tag(ComposeSchemaRegistry.TAG)
class ConvertXmlAvroTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private ComposeSchemaRegistry registry;

    @TempDir Path dir;

    @BeforeEach void connect() { registry = new ComposeSchemaRegistry(); }

    @AfterEach void deleteSubjects() throws Exception { if (registry != null) registry.close(); }

    private AvroConverter converter(boolean autoRegister, boolean useLatest) {
        return registry.converter(false, autoRegister, useLatest);
    }

    private static SourceRecord converted() throws Exception {
        return ConvertXmlTypedTest.logistics().apply(
                ConvertXmlTypedTest.record(ConvertXmlTypedTest.sample("01-vessel-departure-actual.xml")));
    }

    private static int schemaId(byte[] payload) {
        assertEquals(0, payload[0], "Confluent wire format magic byte");
        return ByteBuffer.wrap(payload, 1, 4).getInt();
    }

    /** The schema the converter derives and registers, captured by auto-registering on its own topic. */
    private String converterSchema(SourceRecord out) throws Exception {
        String topic = registry.topic("capture");
        converter(true, false).fromConnectData(topic, out.valueSchema(), out.value());
        return registry.client.getLatestSchemaMetadata(topic + "-value").getSchema();
    }

    /** Same values, whatever registry version the schema read back carries. */
    private static void sameValues(Object expected, SchemaAndValue back) {
        assertEquals(expected.toString(), back.value().toString());
    }

    // 3a.
    @Test void autoRegisterRoundTrip() throws Exception {
        SourceRecord out = converted();
        String topic = registry.topic("auto");
        AvroConverter converter = converter(true, false);
        byte[] payload = converter.fromConnectData(topic, out.valueSchema(), out.value());
        assertEquals(List.of(1), registry.client.getAllVersions(topic + "-value"));
        assertEquals(registry.client.getLatestSchemaMetadata(topic + "-value").getId(), schemaId(payload));
        sameValues(out.value(), converter.toConnectData(topic, payload));
    }

    // 3b, positive: register the converter-produced schema; lookup finds it.
    @Test void preRegisteredConverterSchemaIsFound() throws Exception {
        SourceRecord out = converted();
        String schema = converterSchema(out);
        var avro = new org.apache.avro.Schema.Parser().parse(schema);
        assertEquals("ShipmentEvent", avro.getProp("connect.name"));
        assertEquals("One milestone in the life of a shipment", avro.getDoc());

        String topic = registry.topic("pre");
        int id = registry.client.register(topic + "-value", new AvroSchema(schema));
        AvroConverter converter = converter(false, false);
        byte[] payload = converter.fromConnectData(topic, out.valueSchema(), out.value());
        assertEquals(id, schemaId(payload));
        assertEquals(List.of(1), registry.client.getAllVersions(topic + "-value"), "nothing new registered");
        sameValues(out.value(), converter.toConnectData(topic, payload));
    }

    // 3b, negative: the suggest-schema --xsd file is not what the converter looks up.
    @Test void preRegisteredSuggestSchemaOutputIsNotFound() throws Exception {
        SuggestSchema.run("--xsd", ConvertXmlTypedTest.XSD, "--root", "ShipmentEvent", "--required-from-xsd",
                "--out", dir.toString());
        String avsc = Files.readString(dir.resolve("sample-xml-avro-value.avsc"));
        String topic = registry.topic("suggest");
        registry.client.register(topic + "-value", new AvroSchema(avsc));
        SourceRecord out = converted();
        AvroConverter converter = converter(false, false);
        var e = assertThrows(DataException.class, () -> converter.fromConnectData(topic, out.valueSchema(), out.value()));
        assertEquals(40403, registryErrorCode(e), "schema not found");
        assertEquals(List.of(1), registry.client.getAllVersions(topic + "-value"), "nothing new registered");
    }

    // 4: use.latest.version with two same-type fields reordered, top level and nested. The converter's
    // serializer resolves fields by name (AvroSchemaUtils.NameAwareGenericData), so values stay put.
    @Test void latestVersionWithReorderedFieldsKeepsValuesByName() throws Exception {
        SourceRecord out = converted();
        var schema = (ObjectNode) JSON.readTree(converterSchema(out));
        swapFields(schema, "eventType", "eventId");
        swapFields(fieldType(schema, "location"), "facility", "name");
        String topic = registry.topic("latest");
        int id = registry.client.register(topic + "-value", new AvroSchema(JSON.writeValueAsString(schema)));

        AvroConverter converter = converter(false, true);
        byte[] payload = converter.fromConnectData(topic, out.valueSchema(), out.value());
        assertEquals(id, schemaId(payload), "written with the registered (latest) schema");

        Struct in = (Struct) out.value();
        Struct back = (Struct) converter.toConnectData(topic, payload).value();
        assertEquals(in.schema().field("eventId").index(), back.schema().field("eventType").index(), "decoded in the registered order");
        assertEquals(in.schema().field("eventType").index(), back.schema().field("eventId").index());
        Schema inLocation = in.schema().field("location").schema(), backLocation = back.schema().field("location").schema();
        assertEquals(inLocation.field("name").index(), backLocation.field("facility").index());
        assertEquals(inLocation.field("facility").index(), backLocation.field("name").index());
        assertNotEquals(in.get("eventType"), in.get("eventId"));
        assertEquals(in.get("eventType"), back.get("eventType"));
        assertEquals(in.get("eventId"), back.get("eventId"));
        assertNotEquals(in.getStruct("location").get("facility"), in.getStruct("location").get("name"));
        assertEquals(in.getStruct("location").get("facility"), back.getStruct("location").get("facility"));
        assertEquals(in.getStruct("location").get("name"), back.getStruct("location").get("name"));
    }

    /** The Schema Registry error code in the exception's cause chain. */
    private static int registryErrorCode(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause())
            if (t instanceof RestClientException rest) return rest.getErrorCode();
        throw new AssertionError("no RestClientException in the chain", e);
    }

    /** Swaps two fields' positions; same type, so only names tell them apart. */
    private static void swapFields(ObjectNode record, String first, String second) {
        var fields = (ArrayNode) record.get("fields");
        int i = position(fields, first), j = position(fields, second);
        assertEquals(fields.get(i).get("type"), fields.get(j).get("type"), "same type");
        var a = fields.get(i);
        fields.set(i, fields.get(j));
        fields.set(j, a);
    }

    private static int position(ArrayNode fields, String name) {
        for (int i = 0; i < fields.size(); i++) if (fields.get(i).get("name").asText().equals(name)) return i;
        throw new AssertionError("no field " + name);
    }

    /** The record type of a field: the type itself, or the record branch of a [null, T] union. */
    private static ObjectNode fieldType(ObjectNode record, String name) {
        for (var field : record.get("fields"))
            if (field.get("name").asText().equals(name)) {
                var type = field.get("type");
                if (type.isObject()) return (ObjectNode) type;
                for (var branch : type) if (branch.isObject()) return (ObjectNode) branch;
            }
        throw new AssertionError("no record field " + name);
    }

    // 12: logical types, as Connect types, Java values and through Avro.
    @Test void logicalTypes() throws Exception {
        var smt = new ConvertXml.Value<SourceRecord>();
        smt.configure(Map.of(ConvertXml.XSD_FILE, "src/test/resources/xsd/logical-types.xsd"));
        String xml = "<Payment><amount>1234.50</amount><valueDate>2026-12-14</valueDate>"
                + "<cutOff>15:30:00</cutOff><createdAt>2026-12-14T06:42:00Z</createdAt></Payment>";
        SourceRecord out = smt.apply(ConvertXmlTypedTest.record(xml));
        Schema schema = out.valueSchema();
        assertEquals(Decimal.LOGICAL_NAME, schema.field("amount").schema().name());
        assertEquals("2", schema.field("amount").schema().parameters().get(Decimal.SCALE_FIELD));
        assertEquals(Date.LOGICAL_NAME, schema.field("valueDate").schema().name());
        assertEquals(Time.LOGICAL_NAME, schema.field("cutOff").schema().name());
        assertEquals(Timestamp.LOGICAL_NAME, schema.field("createdAt").schema().name());

        Struct value = (Struct) out.value();
        assertEquals(new BigDecimal("1234.50"), value.get("amount"));
        assertEquals(java.util.Date.from(Instant.parse("2026-12-14T00:00:00Z")), value.get("valueDate"));
        assertEquals(java.util.Date.from(Instant.parse("1970-01-01T15:30:00Z")), value.get("cutOff"));
        assertEquals(java.util.Date.from(Instant.parse("2026-12-14T06:42:00Z")), value.get("createdAt"));

        String topic = registry.topic("logical");
        AvroConverter converter = converter(true, false);
        byte[] payload = converter.fromConnectData(topic, schema, value);
        Struct back = (Struct) converter.toConnectData(topic, payload).value();
        for (String field : List.of("amount", "valueDate", "cutOff", "createdAt"))
            assertEquals(value.get(field), back.get(field), field);
    }
}
