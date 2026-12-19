package io.graxa.convert;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.transforms.ExtractField;
import org.apache.kafka.connect.transforms.Transformation;
import org.apache.kafka.connect.transforms.predicates.Predicate;
import org.apache.kafka.connect.transforms.predicates.TopicNameMatches;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Map;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

/** The SMT with Connect's predicates and transformations (plan section 10, test 10). */
class ConvertXmlCompositionTest {

    /** As Connect's TransformationStage with negate=false: the transformation applies only when the predicate holds. */
    private static SourceRecord stage(Predicate<SourceRecord> predicate, Transformation<SourceRecord> smt, SourceRecord record) {
        return predicate.test(record) ? smt.apply(record) : record;
    }

    private static SourceRecord value(String topic, Schema schema, Object value) {
        return new SourceRecord(null, null, topic, null, schema, value);
    }

    @Test void behindATopicNameMatchesPredicate() throws IOException {
        var xmlTopics = new TopicNameMatches<SourceRecord>();
        xmlTopics.configure(Map.of("pattern", "xml\\..*"));
        var smt = ConvertXmlTypedTest.logistics();
        String xml = ConvertXmlTypedTest.sample("01-vessel-departure-actual.xml");

        SourceRecord matched = stage(xmlTopics, smt, value("xml.shipments", Schema.STRING_SCHEMA, xml));
        assertInstanceOf(Struct.class, matched.value());
        assertEquals("ShipmentEvent", matched.valueSchema().name());

        SourceRecord other = value("json.shipments", Schema.STRING_SCHEMA, "{\"not\":\"xml\"}");
        assertSame(other, stage(xmlTopics, smt, other), "not matched: untouched, no conversion attempted");
    }

    @Test void afterExtractField() throws IOException {
        String xml = ConvertXmlTypedTest.sample("01-vessel-departure-actual.xml");
        var expected = (Struct) ConvertXmlTypedTest.logistics().apply(ConvertXmlTypedTest.record(xml)).value();
        Map<Schema, Object> fields = Map.of(
                Schema.STRING_SCHEMA, xml,
                Schema.BYTES_SCHEMA, xml.getBytes(UTF_8),
                Schema.OPTIONAL_BYTES_SCHEMA, ByteBuffer.wrap(xml.getBytes(UTF_8)));
        for (var field : fields.entrySet()) {
            SourceRecord out = extractThenConvert(field.getKey(), field.getValue());
            assertEquals(expected, out.value(), field.getKey().toString());
        }
        SourceRecord none = extractThenConvert(Schema.OPTIONAL_STRING_SCHEMA, null);
        assertNull(none.value(), "a null field passes through");
        assertEquals(Schema.OPTIONAL_STRING_SCHEMA, none.valueSchema());
    }

    /** A connector's Struct {source, xml}; ExtractField$Value keeps xml, then the SMT converts it. */
    private static SourceRecord extractThenConvert(Schema xmlSchema, Object xml) {
        Schema envelope = SchemaBuilder.struct().field("source", Schema.STRING_SCHEMA).field("xml", xmlSchema).build();
        var record = value("t", envelope, new Struct(envelope).put("source", "ftp").put("xml", xml));
        var extract = new ExtractField.Value<SourceRecord>();
        extract.configure(Map.of("field", "xml"));
        return ConvertXmlTypedTest.logistics().apply(extract.apply(record));
    }
}
