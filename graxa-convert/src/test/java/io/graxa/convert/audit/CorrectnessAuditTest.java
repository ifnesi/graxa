// Lives in src/test/java/.../audit/ but uses the production package to reach package-private API.
package io.graxa.convert;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import org.apache.avro.Schema;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Properties;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class CorrectnessAuditTest {
    private static final String SCOPE = "audit-correctness";
    private TopologyTestDriver driver;

    @AfterEach void close() {
        if (driver != null) driver.close();
        MockSchemaRegistry.dropScope(SCOPE);
    }

    private void start() throws Exception {
        var registry = MockSchemaRegistry.getClientForScope(SCOPE);
        registry.register("orders-value", new AvroSchema(
                "{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}"));
        var routes = new Routes("app", "dead", List.of(new Routes.Route("direct", "orders", null, null, null, null)));
        routes.validate();
        Properties props = new Properties();
        props.put("application.id", "app");
        props.put("bootstrap.servers", "unused:9092");
        DeadLetter.settings(props, "dead", DeadLetter.DEFAULT_STACKTRACE_MAX_BYTES);
        driver = new TopologyTestDriver(App.topology(routes, registry,
                Map.of("schema.registry.url", "mock://" + SCOPE), XmlToAvro::parse), props);
    }

    // Kafka v2 record batch: 61 bytes batch header + record body (key, value, header bytes + varints).
    // Lower bound: only the raw bytes + batch header. Upper bound adds 5 bytes per varint.
    private static int lower(byte[] key, byte[] value, Header[] headers) {
        int n = 61 + key.length + value.length;
        for (Header h : headers) n += h.key().getBytes(UTF_8).length + h.value().length;
        return n;
    }
    private static int upper(byte[] key, byte[] value, Header[] headers) {
        return lower(key, value, headers) + 21 + 10 * headers.length + 5;
    }

    // F (fixed; the original finding): Woodstox lazy parsing throws WstxLazyException (RuntimeException), not XMLStreamException.
    // parse() catches only IOException | XMLStreamException, so one message kills the stream thread
    // (shutdown) instead of going to the DLQ: a poison pill that crash-loops the pod.
    @Test void undeclaredEntityGoesToDlqInsteadOfKillingTheApp() throws Exception {
        start();
        var in = driver.createInputTopic("direct", new StringSerializer(), new StringSerializer());
        var dead = driver.createOutputTopic("dead", new StringDeserializer(), new StringDeserializer());
        String xml = "<Order><id>1 &bogus; </id></Order>";
        assertDoesNotThrow(() -> in.pipeInput("k", xml), "message must not kill the stream thread");
        var record = dead.readRecord();
        assertEquals("XML_MALFORMED", DlqRecords.reason(record.headers()));
    }

    // F (fixed; the original finding, before KIP-1034): DLQ record = original XML + original headers + up to ~4 KB graxa headers. An input that
    // fits the producer's max.request.size (1 MiB default, nothing overrides it, no
    // ProductionExceptionHandler) produces a DLQ record that does not: RecordTooLargeException ->
    // FAIL -> shutdown -> same offset again after restart.
    @Test void dlqRecordFitsWhenInputFits() throws Exception {
        start();
        int limit = 1_048_576;
        var headers = new RecordHeaders().add("source", "original".getBytes(UTF_8));
        byte[] key = "k".getBytes(UTF_8);
        String head = "<Order><id>not-a-number</id><pad>", tail = "</pad></Order>";
        int base = upper(key, (head + tail).getBytes(UTF_8), headers.toArray());
        String xml = head + "A".repeat(limit - base - 16) + tail;
        int inputSize = upper(key, xml.getBytes(UTF_8), headers.toArray());
        assertTrue(inputSize <= limit, "input fits: " + inputSize);
        var in = driver.createInputTopic("direct", new StringSerializer(), new StringSerializer());
        in.pipeInput(new TestRecord<>("k", xml, headers));
        var out = driver.createOutputTopic("dead", new StringDeserializer(), new ByteArrayDeserializer()).readRecord();
        int dlqSize = lower(key, out.value(), out.headers().toArray());
        assertTrue(dlqSize <= App.producerMaxRequestSize(), "input " + inputSize + " bytes fits max.request.size " + limit
                + " but its DLQ record is " + dlqSize + " bytes");
    }

    private static String convert(String schema, String xml, String mode) {
        try {
            return "OK " + new XmlToAvro(new Schema.Parser().parse(schema), null, Map.of(), mode).convert(xml);
        } catch (ConversionException e) { return e.reason() + " " + e.getMessage(); }
    }

    // F: CONFIG.md "A scalar reads only its text" / "Empty attributes and empty leaf elements keep an
    // empty string" / "Value is empty: usually null for nullable fields". An empty element that
    // carries an attribute is SHAPE_INVALID instead (Jackson gives {"unit":"m"} without "" key).
    @Test void emptyElementWithAttributeIsEmptyOrNull() {
        String s = "{\"type\":\"record\",\"name\":\"E\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"},"
                + "{\"name\":\"opt\",\"type\":[\"null\",\"double\"],\"default\":null}]}";
        assertEquals("OK {\"name\": \"\", \"opt\": null}", convert(s, "<E><name lang=\"en\"/></E>", "drop"));
        assertEquals("OK {\"name\": \"a\", \"opt\": null}", convert(s, "<E><name>a</name><opt unit=\"m\"></opt></E>", "drop"));
    }

    // F: Jackson turns xsi:nil="true" into null, but XmlContent records the nil attribute as an
    // unconsumed child, so strict mode rejects a valid nil and capture stores "opt.@nil".
    @Test void xsiNilIsNotAnUnknownField() {
        String s = "{\"type\":\"record\",\"name\":\"E\",\"fields\":[{\"name\":\"opt\",\"type\":[\"null\",\"string\"],\"default\":null}]}";
        String xml = "<E xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\"><opt xsi:nil=\"true\"/></E>";
        assertEquals("OK {\"opt\": null}", convert(s, xml, "strict"));
    }

    // F: float/double use Float.valueOf/Double.valueOf: out-of-range silently becomes Infinity,
    // and Java suffixes ("1.5d", "2f") and hex floats are accepted.
    @Test void floatOverflowIsRejected() {
        String s = "{\"type\":\"record\",\"name\":\"E\",\"fields\":[{\"name\":\"f\",\"type\":\"float\"}]}";
        assertTrue(convert(s, "<E><f>1e40</f></E>", "drop").startsWith("VALUE_INVALID"), convert(s, "<E><f>1e40</f></E>", "drop"));
        assertTrue(convert(s, "<E><f>1.5d</f></E>", "drop").startsWith("VALUE_INVALID"), convert(s, "<E><f>1.5d</f></E>", "drop"));
    }
}
