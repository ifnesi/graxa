// Lives in src/test/java/.../audit/ but uses the production package to reach package-private API.
package io.graxa.convert;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.ToIntFunction;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Audit round 1 (December 2026): one message must never stop the stream or be changed on its way.
 * Deep nesting (C1), output larger than the destination accepts (C2), binary keys (C3), nil with content (C4).
 */
class RobustnessAuditTest {
    private static final String SCOPE = "robustness-audit";
    private static final String XSI = "xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\"";
    private TopologyTestDriver driver;

    @AfterEach void close() {
        if (driver != null) driver.close();
        MockSchemaRegistry.dropScope(SCOPE);
    }

    private void start(String schema, String unknownFields, ToIntFunction<String> limits) throws Exception {
        var registry = MockSchemaRegistry.getClientForScope(SCOPE);
        registry.register("out-value", new AvroSchema(schema));
        Map<String, Object> config = Map.of("schema.registry.url", "mock://" + SCOPE);
        var routes = new Routes("app", "dead", List.of(new Routes.Route("in", "out", null, null, null, null, unknownFields)));
        Properties props = new Properties();
        props.put("application.id", "app");
        props.put("bootstrap.servers", "unused:9092");
        driver = new TopologyTestDriver(App.topology(routes, registry, config, XmlToAvro::parse, new GenericAvroSerde(registry), limits), props);
    }

    private void send(byte[] key, String xml) {
        driver.createInputTopic("in", new ByteArraySerializer(), new ByteArraySerializer())
                .pipeInput(new TestRecord<>(key, xml.getBytes(UTF_8), new RecordHeaders(), Instant.now()));
    }

    private org.apache.kafka.streams.test.TestRecord<byte[], byte[]> dead() {
        return driver.createOutputTopic("dead", new ByteArrayDeserializer(), new ByteArrayDeserializer()).readRecord();
    }

    private static String reason(org.apache.kafka.streams.test.TestRecord<byte[], byte[]> r) {
        return new String(r.headers().lastHeader("__dlq.graxa.errors.reason").value(), UTF_8);
    }

    private static XmlToAvro converter(String schema, String mode, int outputLimit) {
        return new XmlToAvro(new org.apache.avro.Schema.Parser().parse(schema), null, null, mode, true, outputLimit);
    }

    private static final String ORDER = """
            {"type":"record","name":"Order","fields":[{"name":"id","type":"int"}]}""";
    private static final String CAPTURE = """
            {"type":"record","name":"R","fields":[{"name":"v","type":["null","string"],"default":null},
              {"name":"extras","type":{"type":"map","values":"string"}}]}""";

    @Test void binaryKeysPassThroughUnchangedToTheDlqAndTheOutput() throws Exception {
        start(ORDER, null, topic -> 1_000_000);
        byte[] key = {0x00, 0x00, 0x00, 0x00, 0x01, (byte) 0x81, (byte) 0xff};   // a wire-format key, not UTF-8
        send(key, "<Order><id>x</id></Order>");
        send(key, "<Order><id>1</id></Order>");
        assertArrayEquals(key, dead().key());
        assertArrayEquals(key, driver.createOutputTopic("out", new ByteArrayDeserializer(), new ByteArrayDeserializer())
                .readRecord().key());
    }

    @Test void xmlDeeperThanTheLimitGoesToTheDlq() throws Exception {
        start(CAPTURE, "capture:extras", topic -> 1_000_000);
        int depth = XmlToAvro.MAX_DEPTH + 1;
        send(null, "<R>" + "<n>".repeat(depth - 1) + "</n>".repeat(depth - 1) + "</R>");
        var dead = dead();
        assertEquals("XML_MALFORMED", reason(dead));
    }

    /** At the depth limit, capture's recursion fits even a small (512 KiB) thread stack. */
    @Test void captureAtTheDepthLimitFitsASmallStack() throws Exception {
        int depth = XmlToAvro.MAX_DEPTH;
        String xml = "<R><v>x</v>" + "<n a=\"1\">".repeat(depth - 1) + "</n>".repeat(depth - 1) + "</R>";
        Throwable[] escaped = new Throwable[1];
        Object[] result = new Object[1];
        Thread t = new Thread(null, () -> {
            try { result[0] = converter(CAPTURE, "capture:extras", Integer.MAX_VALUE).convert(xml); }
            catch (Throwable e) { escaped[0] = e; }
        }, "small-stack", 512 * 1024);
        t.start();
        t.join();
        assertNull(escaped[0], () -> "escaped: " + escaped[0]);
        assertNotNull(result[0]);
    }

    /** 19 KB of deep XML would capture 3.2 MB of paths: rejected while collecting, never built in memory. */
    @Test void captureStopsCollectingAtTheOutputLimit() {
        String xml = "<R><v>x</v>" + "<n>".repeat(190) + "<y/>".repeat(4000) + "</n>".repeat(190) + "</R>";
        var e = assertThrows(ConversionException.class, () -> converter(CAPTURE, "capture:extras", 1_000_000).convert(xml));
        assertEquals(ConversionException.Reason.OUTPUT_TOO_LARGE, e.reason());
    }

    @Test void deepWideCaptureGoesToTheDlqInsteadOfStoppingTheApp() throws Exception {
        start(CAPTURE, "capture:extras", topic -> 1_179_648);
        String xml = "<R><v>x</v>" + "<n>".repeat(190) + "<y/>".repeat(4000) + "</n>".repeat(190) + "</R>";
        send(null, xml);
        var dead = dead();
        assertEquals("OUTPUT_TOO_LARGE", reason(dead));
        assertEquals(xml, new String(dead.value(), UTF_8), "the original XML, unchanged");
    }

    /** Also without capture: a destination that accepts less than the converted record. */
    @Test void outputLargerThanTheDestinationAcceptsGoesToTheDlq() throws Exception {
        start(CAPTURE, "capture:extras", topic -> 300);
        send(null, "<R><v>" + "x".repeat(400) + "</v></R>");
        assertEquals("OUTPUT_TOO_LARGE", reason(dead()));
        send(null, "<R><v>small</v></R>");
        assertTrue(driver.createOutputTopic("dead", new ByteArrayDeserializer(), new ByteArrayDeserializer()).isEmpty());
        assertFalse(driver.createOutputTopic("out", new ByteArrayDeserializer(), new ByteArrayDeserializer()).isEmpty());
    }

    @Test void strictModeListsUnknownFieldsEvenWhenThereAreTooManyToCollect() {
        var schema = """
                {"type":"record","name":"R","fields":[{"name":"v","type":["null","string"],"default":null}]}""";
        String xml = "<R><v>x</v>" + "<y/>".repeat(2000) + "</R>";
        var e = assertThrows(ConversionException.class, () -> converter(schema, "strict", 1000).convert(xml));
        assertEquals(ConversionException.Reason.UNKNOWN_FIELDS, e.reason());
        assertTrue(e.getMessage().startsWith("Unknown fields: too many to list, starting with y[0]"), e.getMessage());
    }

    @Test void nilElementWithContentIsRejectedNotSilentlyEmptied() {
        var schema = """
                {"type":"record","name":"R","fields":[{"name":"v","type":["null","string"],"default":null}]}""";
        for (String xml : List.of(
                "<R " + XSI + "><v>a</v><iban xsi:nil=\"true\">DE89370400440532013000</iban></R>",
                "<R " + XSI + "><v xsi:nil=\"true\">DE89370400440532013000</v></R>",
                "<R " + XSI + "><v xsi:nil=\"true\"><x/></v></R>")) {
            var e = assertThrows(ConversionException.class, () -> converter(schema, "strict", Integer.MAX_VALUE).convert(xml), xml);
            assertEquals(ConversionException.Reason.VALUE_INVALID, e.reason(), xml);
        }
        // Empty nil elements are still null, also with XML Schema's whitespace around the flag.
        assertNull(converter(schema, "strict", Integer.MAX_VALUE).convert("<R " + XSI + "><v xsi:nil=\" true \"/></R>").get("v"));
        assertNull(converter(schema, "strict", Integer.MAX_VALUE).convert("<R " + XSI + "><v xsi:nil=\"1\">  </v></R>").get("v"));
    }

    @Test void topicSampleThatIsNotUtf8IsSkippedNotFatal() {
        assertNull(TopicSamples.sample(new byte[]{'<', 'a', '>', (byte) 0xff, '<', '/', 'a', '>'}));
        assertEquals("<a/>", TopicSamples.sample("<a/>".getBytes(UTF_8)));
    }

    @Test void stackTraceHeaderShowsWhereTheOriginalErrorHappened() {
        var wrapped = new ConversionException(ConversionException.Reason.VALUE_INVALID, "Conversion failed");
        var origin = new IllegalStateException("boom");
        wrapped.initCause(origin);
        String trace = new String(DeadLetter.headers(new RecordHeaders(), new DeadLetter.Result(null, "out", new byte[0], wrapped),
                "app", "in", 0, 0, 0, 0).lastHeader("__dlq.graxa.errors.exception.stacktrace").value(), UTF_8);
        assertTrue(trace.startsWith(origin.getStackTrace()[0].toString()), trace);
    }
}
