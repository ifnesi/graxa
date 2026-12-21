// Audit round 2: lives under audit/ but uses the production package for package-private API.
package io.graxa.convert;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import org.apache.avro.generic.GenericRecord;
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

class Round2FindingsTest {
    private static final String SCOPE = "round2-findings";
    private static final String XSI = "xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\"";
    private static final String R = """
            {"type":"record","name":"R","fields":[{"name":"v","type":["null","string"],"default":null}]}""";
    private TopologyTestDriver driver;

    @AfterEach void close() {
        if (driver != null) driver.close();
        MockSchemaRegistry.dropScope(SCOPE);
    }

    private static XmlToAvro converter(String schema, String mode, int outputLimit) {
        return new XmlToAvro(new org.apache.avro.Schema.Parser().parse(schema), null, null, mode, true, outputLimit);
    }

    private void start(String schema, String unknownFields, ToIntFunction<String> limits) throws Exception {
        var registry = MockSchemaRegistry.getClientForScope(SCOPE);
        registry.register("out-value", new AvroSchema(schema));
        Map<String, Object> config = Map.of("schema.registry.url", "mock://" + SCOPE);
        var routes = new Routes("app", "dead", List.of(new Routes.Route("in", "out", null, null, null, null, unknownFields)));
        Properties props = new Properties();
        props.put("application.id", "app");
        props.put("bootstrap.servers", "unused:9092");
        DeadLetter.settings(props, "dead", DeadLetter.DEFAULT_STACKTRACE_MAX_BYTES);
        driver = new TopologyTestDriver(App.topology(routes, registry, config, XmlToAvro::parse, new GenericAvroSerde(registry), limits), props);
    }

    // F1: strict mode silently drops an unknown field whose path+text alone exceeds the output limit.
    @Test void strictModeMustRejectAnUnknownFieldLargerThanTheOutputLimit() {
        String xml = "<R><v>x</v><attachment>" + "A".repeat(2000) + "</attachment></R>";
        var e = assertThrows(ConversionException.class, () -> converter(R, "strict", 1000).convert(xml),
                "strict mode converted the record and dropped <attachment>");
        assertEquals(ConversionException.Reason.UNKNOWN_FIELDS, e.reason());
    }

    // F1 through the topology, with the broker's default max.message.bytes (1048588) as output limit.
    @Test void strictTopologyMustNotWriteARecordWithoutItsLargeUnknownField() throws Exception {
        start(R, "strict", topic -> 1_048_588);
        String xml = "<R><v>x</v><attachment>" + "A".repeat(1_100_000) + "</attachment></R>";
        driver.createInputTopic("in", new ByteArraySerializer(), new ByteArraySerializer())
                .pipeInput(new TestRecord<>(null, xml.getBytes(UTF_8), new RecordHeaders(), Instant.now()));
        var out = driver.createOutputTopic("out", new ByteArrayDeserializer(), new ByteArrayDeserializer());
        assertTrue(out.isEmpty(), "strict route wrote the record to the output without <attachment> ("
                + (out.isEmpty() ? 0 : out.readRecord().value().length) + " bytes)");
    }

    // F2: content that Java's isBlank() treats as whitespace but XML does not is lost next to xsi:nil.
    @Test void nilElementWithNonXmlWhitespaceContentIsRejected() {
        String xml = "<R " + XSI + "><v xsi:nil=\"true\">\u3000</v></R>";
        var e = assertThrows(ConversionException.class, () -> converter(R, "strict", Integer.MAX_VALUE).convert(xml),
                "U+3000 content was silently replaced by null");
        assertEquals(ConversionException.Reason.VALUE_INVALID, e.reason());
    }

    // F2b: strict mode does not report mixed text that is U+3000 next to child elements.
    @Test void strictModeReportsNonXmlWhitespaceMixedText() {
        var schema = """
                {"type":"record","name":"R","fields":[{"name":"v","type":["null",
                  {"type":"record","name":"V","fields":[{"name":"b","type":["null","string"],"default":null}]}],"default":null}]}""";
        String xml = "<R><v>\u2003<b>x</b></v></R>";
        assertThrows(ConversionException.class, () -> converter(schema, "strict", Integer.MAX_VALUE).convert(xml),
                "the em-space text of <v> was dropped in strict mode without UNKNOWN_FIELDS");
    }

    // F3: CPU amplification. Paths of skipped (nil) nodes are built but never charged to the budget.
    @Test void collectingUnknownFieldsIsBoundedInTime() {
        String name = "n".repeat(1000);
        int depth = XmlToAvro.MAX_DEPTH - 10;
        String leaf = "<a xsi:nil=\"1\"/>";
        StringBuilder xml = new StringBuilder("<R " + XSI + "><v>x</v>");
        for (int i = 0; i < depth; i++) xml.append('<').append(name).append('>');
        int leaves = (1_000_000 - 2 * depth * (name.length() + 3)) / leaf.length();
        xml.append(leaf.repeat(leaves));
        for (int i = 0; i < depth; i++) xml.append("</").append(name).append('>');
        xml.append("</R>");
        String input = xml.toString();
        System.out.println("F3 input bytes " + input.getBytes(UTF_8).length + " leaves " + leaves);
        var c = converter(R, "strict", 1_048_588);
        long parseStart = System.nanoTime();
        var document = XmlToAvro.parse(input);
        long parseMs = (System.nanoTime() - parseStart) / 1_000_000;
        long start = System.nanoTime();
        try { c.convert(document, null); } catch (ConversionException expected) { }
        long ms = (System.nanoTime() - start) / 1_000_000;
        System.out.println("F3 parse took " + parseMs + " ms, strict collect " + ms + " ms");
        // Relative to parsing the same input on the same machine, so emulated or slow CI builds
        // pass. Building the path of every skipped nil leaf costs leaves x path length (about
        // 7 GB of copying here), ten times the parse or more; skipping them costs almost nothing.
        assertTrue(ms < 2 * parseMs + 200,"one 1 MB message took " + ms + " ms to check for unknown fields, parsing "
                + parseMs + " ms");
    }

    // C6: Confluent's serde logs its config (schema.registry.url) itself, outside ClientConfig.redacted.

    // C6: a password containing '@' (legal for java.net.URL: userinfo ends at the last '@') leaks its tail.
    @Test void redactionHidesAPasswordContainingAt() {
        var safe = io.graxa.common.ClientConfig.redacted(Map.of("schema.registry.url", "https://user:p@ssw0rd@sr.example.com"));
        assertFalse(safe.get("schema.registry.url").toString().contains("ssw0rd"), safe.toString());
    }

    // C1 boundary: exactly MAX_DEPTH converts (strict, nested records), one more is XML_MALFORMED.
    @Test void depthLimitBoundaryWithARecursiveSchemaOnA1MiBStack() throws Exception {
        var schema = """
                {"type":"record","name":"N","fields":[{"name":"n","type":["null","N"],"default":null},
                  {"name":"t","type":["null","string"],"default":null}]}""";
        int depth = XmlToAvro.MAX_DEPTH;
        String ok = "<n>".repeat(depth) + "</n>".repeat(depth);
        String over = "<n>".repeat(depth + 1) + "</n>".repeat(depth + 1);
        Object[] result = new Object[2];
        Thread t = new Thread(null, () -> {
            try {
                var c = new XmlToAvro(new org.apache.avro.Schema.Parser().parse(schema), null, null, "strict", true, 1_000_000);
                GenericRecord r = c.convert(ok);
                var serde = new GenericAvroSerde(MockSchemaRegistry.getClientForScope(SCOPE));
                MockSchemaRegistry.getClientForScope(SCOPE).register("out-value", new AvroSchema(schema));
                serde.configure(Map.of("schema.registry.url", "mock://" + SCOPE, "auto.register.schemas", false), false);
                result[0] = serde.serializer().serialize("out", r).length;
            } catch (Throwable e) { result[0] = e; }
            try { result[1] = converter(schema, "strict", 1_000_000).convert(over); }
            catch (Throwable e) { result[1] = e; }
        }, "linux-x64-default-stack", 1024 * 1024);
        t.start();
        t.join();
        assertInstanceOf(Integer.class, result[0], () -> "depth " + depth + ": " + result[0]);
        assertInstanceOf(ConversionException.class, result[1]);
        assertEquals(ConversionException.Reason.XML_MALFORMED, ((ConversionException) result[1]).reason());
    }

    // C6: the SR client's own error messages carry the URL, credentials included (logged by onStreamFailure).
    @Test void schemaRegistryErrorsDoNotCarryUrlCredentials() {
        var client = new io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient(
                "http://svc-user:s3cret-pw@127.0.0.1:1", 10, Map.of("basic.auth.credentials.source", "URL"), Map.of());
        var e = assertThrows(Exception.class, () -> client.getLatestSchemaMetadata("x-value"));
        StringBuilder all = new StringBuilder();
        for (Throwable t = e; t != null; t = t.getCause()) all.append(t).append('\n');
        System.out.println("SR error chain: " + all);
        assertFalse(all.toString().contains("s3cret-pw"), all.toString());
    }
}
