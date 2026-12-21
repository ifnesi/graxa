package io.graxa.convert;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Function;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class AppTest {
    @Test void deploymentProbesFollowStreamsState(@TempDir Path dir) throws Exception {
        var container = new com.fasterxml.jackson.dataformat.yaml.YAMLMapper()
                .readTree(Path.of("../deploy/k8s/graxa-convert/deployment.yaml").toFile())
                .at("/spec/template/spec/containers/0");
        var command = new ArrayList<String>();
        container.at("/startupProbe/exec/command").forEach(arg -> command.add(arg.asText()));
        assertEquals("/tmp/graxa-state", command.removeLast());
        var file = dir.resolve("graxa-state");
        command.add(file.toString());
        var probe = new ProcessBuilder(command);
        assertNotEquals(0, probe.start().waitFor());
        for (var state : KafkaStreams.State.values()) {
            App.publishState(file, state);
            assertEquals(state.name(), Files.readString(file).strip());
            boolean healthy = state == KafkaStreams.State.RUNNING || state == KafkaStreams.State.REBALANCING;
            assertEquals(healthy, probe.start().waitFor() == 0, state.name());
        }
    }

    private static final Instant WALL_CLOCK = Instant.ofEpochMilli(System.currentTimeMillis());
    private static final Instant INPUT_TIME = WALL_CLOCK.minusSeconds(60);
    private static final String SCOPE = "graxa-test";
    private static final String V1 = """
            {"type":"record","name":"Order","fields":[{"name":"id","type":"int"}]}
            """;
    private static final Routes ROUTES = new Routes("app", "dead", true, List.of(
            new Routes.Route("direct", "orders", null, null, null, null),
            new Routes.Route("events", null, null, null, "/Header/Kind", List.of(
                    new Routes.Destination("order", "orders", "/Body", Map.of("id", "OrderID")),
                    new Routes.Destination("cancel", "cancelled", "/Body", null))),
            new Routes.Route("roots", null, null, null, "@root", List.of(
                    new Routes.Destination("Order", "orders", null, null)))));
    private final Map<String, TestOutputTopic<String, byte[]>> outputs = new HashMap<>();
    private final KafkaAvroDeserializer decoder = new KafkaAvroDeserializer();
    private TopologyTestDriver driver;
    private int id;

    private void start(Function<String, XmlToAvro.Document> parser) throws Exception {
        start(parser, ROUTES);
    }

    private void start(Function<String, XmlToAvro.Document> parser, Routes routes) throws Exception {
        routes.validate();
        var registry = MockSchemaRegistry.getClientForScope(SCOPE);
        id = registry.register("orders-value", new AvroSchema(V1));
        registry.register("cancelled-value", new AvroSchema("""
                {"type":"record","name":"Cancel","fields":[{"name":"code","type":"string"}]}
                """));
        registry.register("captured-value", new AvroSchema("""
                {"type":"record","name":"Captured","fields":[{"name":"id","type":"int"},
                  {"name":"callsign","type":["null","string"],"default":null},
                  {"name":"extras","type":{"type":"map","values":"string"}}]}
                """));
        Map<String, Object> config = Map.of("schema.registry.url", "mock://" + SCOPE);
        decoder.configure(config, false);
        Properties props = new Properties();
        props.put("application.id", "app");
        props.put("bootstrap.servers", "unused:9092");
        driver = new TopologyTestDriver(App.topology(routes, registry, config, parser), props, WALL_CLOCK);
        for (String topic : List.of("orders", "cancelled", "captured", "dead"))
            outputs.put(topic, driver.createOutputTopic(topic, new StringDeserializer(), new ByteArrayDeserializer()));
    }

    @AfterEach void close() {
        if (driver != null) driver.close();
        decoder.close();
        MockSchemaRegistry.dropScope(SCOPE);
    }

    private void send(String source, int offset, String xml) {
        var input = driver.createInputTopic(source, new StringSerializer(), new StringSerializer());
        var headers = new RecordHeaders().add("source", "original".getBytes(UTF_8));
        input.pipeInput(new TestRecord<>("key-" + offset, xml, headers, INPUT_TIME));
    }

    private TestRecord<String, byte[]> outcome(String topic, int offset) {
        var record = outputs.get(topic).readRecord();
        outputs.forEach((name, output) -> assertTrue(output.isEmpty(), name));
        assertEquals("key-" + offset, record.key());
        assertEquals("original", header(record.headers(), "source"));
        return record;
    }

    private String header(Headers h, String key) {
        return new String(h.lastHeader(key).value(), UTF_8);
    }

    private void good(String source, int offset, String xml, String topic, String field, String value) {
        send(source, offset, xml);
        byte[] bytes = outcome(topic, offset).value();
        if (topic.equals("orders")) assertEquals(id, ByteBuffer.wrap(bytes).getInt(1));
        var decoded = (GenericRecord) decoder.deserialize(topic, bytes);
        assertEquals(value, decoded.get(field).toString());
    }

    private void bad(String source, int offset, String xml, String reason, String target) {
        send(source, offset, xml);
        var record = outcome("dead", offset);
        assertEquals(xml, new String(record.value(), UTF_8));
        var h = record.headers();
        String prefix = DeadLetter.PREFIX;
        assertEquals(WALL_CLOCK.toEpochMilli(), record.timestamp());
        assertEquals(Long.toString(INPUT_TIME.toEpochMilli()), header(h, prefix + "original.timestamp"));
        // The source record, under graxa's own prefix
        assertEquals(source, header(h, prefix + "topic"));
        assertEquals("0", header(h, prefix + "partition"));
        assertEquals(String.valueOf(offset), header(h, prefix + "offset"));
        assertEquals(ROUTES.applicationId(), header(h, prefix + "group"));
        assertNull(h.lastHeader(prefix + "delivery.count"));
        assertNull(h.lastHeader(prefix + "application.id"));
        assertEquals(reason, header(h, prefix + "reason"));
        assertFalse(header(h, prefix + "message").isBlank());
        // graxa adds only these: no exception class, stack trace, failure time or second message
        var graxa = new java.util.TreeSet<String>();
        h.forEach(header -> { if (header.key().startsWith(prefix)) graxa.add(header.key().substring(prefix.length())); });
        var expected = new java.util.TreeSet<>(java.util.Set.of("topic", "partition", "offset", "group", "message",
                "original.timestamp", "reason"));
        if (target != null) expected.add("target.topic");
        assertEquals(expected, graxa);
        if (target != null) assertEquals(target, header(h, prefix + "target.topic"));
    }

    @Test void rejectsInvalidCaseRenameBeforeProcessing() throws Exception {
        var registry = MockSchemaRegistry.getClientForScope(SCOPE);
        registry.register("orders-value", new AvroSchema(V1));
        var routes = new Routes("app", "dead", true, List.of(
                new Routes.Route("events", null, null, null, "@root", List.of(
                        new Routes.Destination("Order", "orders", null, null),
                        new Routes.Destination("Other", "orders", null, Map.of("typo", "ID"))))));
        routes.validate();
        var error = assertThrows(IllegalArgumentException.class, () -> App.topology(routes, registry,
                Map.of("schema.registry.url", "mock://" + SCOPE), XmlToAvro::parse));
        assertTrue(error.getMessage().contains("events -> orders"));
        assertTrue(error.getMessage().contains("typo"));
    }

    @Test void repeatedParentCannotSilentlyChooseFirstCase() throws Exception {
        start(XmlToAvro::parse);
        bad("events", 0, "<E><Header><Kind>order</Kind></Header><Header><Kind>order</Kind></Header></E>",
                "SELECTOR_REPEATED", null);
    }

    @Test void rejectsInvalidUtf8AndConflictingDeclarationsWithoutChangingBytes() throws Exception {
        start(XmlToAvro::parse);
        var input = driver.createInputTopic("direct", new StringSerializer(), new ByteArraySerializer());
        String xml = "<E><id>2</id></E>";
        for (var bytes : List.of(new byte[]{(byte) 0xc3, 0x28},
                ("<?xml version='1.0' encoding='ISO-8859-1'?>" + xml).getBytes(UTF_8))) {
            input.pipeInput("key", bytes);
            var dead = outputs.get("dead").readRecord();
            assertArrayEquals(bytes, dead.value());
            assertEquals("XML_MALFORMED", header(dead.headers(), DeadLetter.PREFIX + "reason"));
            assertTrue(header(dead.headers(), DeadLetter.PREFIX + "message").contains("UTF-8"));
        }
        good("direct", 2, "\uFEFF<?xml version='1.0' encoding='utf-8'?>" + xml, "orders", "id", "2");
    }

    @Test void directRecoversAfterMalformedRecord() throws Exception {
        start(XmlToAvro::parse);
        good("direct", 0, "<E><id>1</id></E>", "orders", "id", "1");
        bad("direct", 1, "<E>" + "x".repeat(12000), "XML_MALFORMED", "orders");
        good("direct", 2, "<E><id>2</id></E>", "orders", "id", "2");
    }

    @Test void routesBeforeConversion() throws Exception {
        start(XmlToAvro::parse);
        good("events", 0, "<E><Header><Kind> order </Kind></Header><Body><OrderID>7</OrderID></Body></E>",
                "orders", "id", "7");
        good("events", 1, "<E><Header><Kind>cancel</Kind></Header><Body><code>C</code></Body></E>",
                "cancelled", "code", "C");
        bad("events", 2, "<E><Header><Kind>Order</Kind></Header></E>", "SELECTOR_UNKNOWN", null);
        bad("events", 3, "<E/>", "SELECTOR_MISSING", null);
        bad("events", 4, "<E><Header><Kind>order</Kind><Kind>cancel</Kind></Header></E>", "SELECTOR_REPEATED", null);
        bad("events", 5, "<E><Header><Kind>order</Kind></Header><Body><x>1</x></Body></E>", "FIELD_MISSING", "orders");
        bad("events", 6, "<E><Header><Kind>cancel</Kind></Header></E>", "RECORD_PATH_NOT_FOUND", "cancelled");
        bad("events", 7, "<E>", "XML_MALFORMED", null);
    }

    @Test void selectsRootByLocalName() throws Exception {
        start(XmlToAvro::parse);
        good("roots", 0, "<x:Order xmlns:x='urn:test'><x:id>3</x:id></x:Order>", "orders", "id", "3");
        bad("roots", 1, "<Other><id>3</id></Other>", "SELECTOR_UNKNOWN", null);
    }

    @Test void unexpectedRuntimeFailureDoesNotStopTheNextRecord() throws Exception {
        start(xml -> {
            if ("<E/>".equals(xml)) throw new IllegalStateException("bug");
            return XmlToAvro.parse(xml);
        });
        bad("direct", 0, "<E/>", "VALUE_INVALID", "orders");
        good("direct", 1, "<E><id>2</id></E>", "orders", "id", "2");
    }

    @Test void retainsStartupSchemaWhenRegistryChangesBeforeFirstWrite() throws Exception {
        start(XmlToAvro::parse);
        int v2 = MockSchemaRegistry.getClientForScope(SCOPE).register("orders-value", new AvroSchema("""
                {"type":"record","name":"Order","fields":[{"name":"id","type":"int"},
                {"name":"extra","type":"int","default":0}]}
                """));
        assertNotEquals(id, v2);
        good("direct", 0, "<E><id>8</id></E>", "orders", "id", "8");
    }

    @Test void differentUnknownFieldsModesPerCase() throws Exception {
        var routes = new Routes("app", "dead", true, List.of(
                new Routes.Route("events", null, null, null, "@root", List.of(
                        new Routes.Destination("D", "orders", null, null, "drop"),
                        new Routes.Destination("C", "captured", null, null, "capture:extras"),
                        new Routes.Destination("S", "orders", null, null, "strict")))));
        start(XmlToAvro::parse, routes);
        good("events", 0, "<D id='1' x='v'/>", "orders", "id", "1");
        good("events", 1, "<C id='1' x='v'/>", "captured", "extras", "{@x=v}");
        String xml = "<S id='1' x='v'/>";
        send("events", 2, xml);
        var record = outcome("dead", 2);
        assertEquals(xml, new String(record.value(), UTF_8));
        assertEquals("UNKNOWN_FIELDS", header(record.headers(), DeadLetter.PREFIX + "reason"));
        assertEquals("Unknown fields: @x", header(record.headers(), DeadLetter.PREFIX + "message"));
        assertEquals("orders", header(record.headers(), DeadLetter.PREFIX + "target.topic"));
    }

    @Test void invalidCaptureNamesRoute() {
        var routes = new Routes("app", "dead", true, List.of(
                new Routes.Route("events", "orders", null, null, null, null, "capture:id")));
        var error = assertThrows(IllegalArgumentException.class, () -> start(XmlToAvro::parse, routes));
        assertTrue(error.getMessage().contains("events -> orders"));
    }

    @Test void emptyAsNullPerRouteAndCase(@TempDir Path dir) throws Exception {
        var file = Files.writeString(dir.resolve("routes.yaml"), """
                applicationId: app
                dlqTopic: dead
                routes:
                  - from: direct
                    to: captured
                    unknown-fields: capture:extras
                    empty-as-null: false
                  - from: events
                    select: '@root'
                    cases:
                      - {equals: Keep, to: captured, unknown-fields: capture:extras, empty-as-null: false}
                      - {equals: Nullify, to: captured, unknown-fields: capture:extras, empty-as-null: true}
                      - {equals: Default, to: captured, unknown-fields: capture:extras}
                """);
        start(XmlToAvro::parse, Routes.load(file.toString()));
        good("direct", 0, "<e id='1' callsign=''/>", "captured", "callsign", "");
        good("events", 0, "<Keep id='1'><callsign/></Keep>", "captured", "callsign", "");
        for (int offset = 1; offset <= 2; offset++) {
            String root = offset == 1 ? "Nullify" : "Default";
            send("events", offset, "<" + root + " id='1' callsign=''/>");
            var record = (GenericRecord) decoder.deserialize("captured", outcome("captured", offset).value());
            assertNull(record.get("callsign"));
        }
    }

    @Test void orderedMatchersChooseOneCaseBeforeConversion(@TempDir Path dir) throws Exception {
        var file = Files.writeString(dir.resolve("routes.yaml"), """
                applicationId: app
                dlqTopic: dead
                dlqCopyRecord: true
                routes:
                  - from: events
                    select: /type
                    cases:
                      - equals: TRANSPORT.DEPA.ACT
                        to: orders
                        recordPath: /vessel
                        rename: {id: imo}
                        unknown-fields: strict
                      - prefix: TRANSPORT.DEPA.
                        to: cancelled
                        rename: {code: type}
                      - in: [TRANSPORT.ARRI.ACT, TRANSPORT.ARRI.EST]
                        to: captured
                        recordPath: /vessel
                        unknown-fields: capture:extras
                        empty-as-null: false
                      - matches: 'TRANSPORT\\.ARRI\\.[A-Z]{3}'
                        to: orders
                      - default: true
                        to: cancelled
                        rename: {code: uid}
                """);
        start(XmlToAvro::parse, Routes.load(file.toString()));
        good("events", 0, "<ShipmentEvent type=' TRANSPORT.DEPA.ACT '><vessel imo='7'/></ShipmentEvent>", "orders", "id", "7");
        good("events", 1, "<ShipmentEvent type='TRANSPORT.DEPA.ACT-extra'/>", "cancelled", "code", "TRANSPORT.DEPA.ACT-extra");
        good("events", 2, "<ShipmentEvent type='TRANSPORT.ARRI.EST'><vessel id='8' callsign='' x='1'/></ShipmentEvent>", "captured", "callsign", "");
        good("events", 3, "<ShipmentEvent type='TRANSPORT.ARRI.ACT'><vessel id='9' x='2'/></ShipmentEvent>", "captured", "extras", "{@x=2}");
        good("events", 4, "<ShipmentEvent type='TRANSPORT.ARRI.PLN' id='10'/>", "orders", "id", "10");
        good("events", 5, "<ShipmentEvent type='TRANSPORT.ARRI.PLNX' uid='fallback'/>", "cancelled", "code", "fallback");
        good("events", 6, "<ShipmentEvent uid='element'><type>other</type></ShipmentEvent>", "cancelled", "code", "element");
        bad("events", 7, "<ShipmentEvent uid='missing'/>", "SELECTOR_MISSING", null);
        bad("events", 8, "<ShipmentEvent><type>a</type><type>b</type></ShipmentEvent>", "SELECTOR_REPEATED", null);
        bad("events", 9, "<ShipmentEvent type='TRANSPORT.DEPA.ACT'><vessel imo='7' x='1'/></ShipmentEvent>", "UNKNOWN_FIELDS", "orders");
    }

    @Test void productionDefaultsAndLocalOverride() {
        var p = App.streamSettings("orders", null, 1179648);
        p.put("bootstrap.servers", "unused:9092");
        var config = new StreamsConfig(p);
        assertEquals("orders", config.getString("application.id"));
        assertEquals("exactly_once_v2", config.getString("processing.guarantee"));
        assertEquals(-1, config.getInt("replication.factor"), "the broker's default.replication.factor");
        assertEquals(3, App.streamSettings("orders", null, 1179648, 3).get("replication.factor"));
        assertEquals(1179648, config.getProducerConfigs("orders").get("max.request.size"));
        assertEquals("exactly_once_v2", App.streamSettings("app", " ", 1).get("processing.guarantee"));
        assertEquals("at_least_once", App.streamSettings("app", "at_least_once", 1).get("processing.guarantee"));
    }

    @Test void streamFailureShutsDownAndExitsWithError() {
        assertEquals(StreamThreadExceptionResponse.SHUTDOWN_APPLICATION,
                App.onStreamFailure(new IllegalStateException("test failure")));
        assertEquals(1, App.exitCode(KafkaStreams.State.ERROR));
        assertEquals(0, App.exitCode(KafkaStreams.State.NOT_RUNNING));
    }

    @Test void topologyPinsTheWriterAndDisablesRegistration() throws Exception {
        var registry = MockSchemaRegistry.getClientForScope(SCOPE);
        registry.register("orders-value", new AvroSchema(V1));
        var serde = new GenericAvroSerde(registry) {
            boolean configured;
            @Override public void configure(Map<String, ?> settings, boolean isKey) {
                assertFalse(isKey);
                assertEquals(false, settings.get("auto.register.schemas"));
                assertEquals(false, settings.get("use.latest.version"));
                super.configure(settings, isKey);
                configured = true;
            }
        };
        var routes = new Routes("app", "dead", true, List.of(ROUTES.routes().getFirst()));
        App.topology(routes, registry, Map.of("schema.registry.url", "mock://" + SCOPE,
                "auto.register.schemas", true, "use.latest.version", true), XmlToAvro::parse, serde);
        assertTrue(serde.configured);
        serde.close();
    }

    @Test void dlqLimitMustCoverProducerRequests() {
        int limit = App.producerMaxRequestSize();
        App.checkDlqLimit("dead", limit, limit, true);
        var error = assertThrows(IllegalStateException.class,
                () -> App.checkDlqLimit("dead", limit - 1, limit, true));
        assertTrue(error.getMessage().contains("dead max.message.bytes"));
    }

    @Test void aDlqOfHeadersOnlyNeedsRoomForTheLargestHeaders() {
        int need = DeadLetter.HEADER_ONLY_MAX;
        App.checkDlqLimit("dead", need, need, false);   // a small DLQ is enough
        assertTrue(assertThrows(IllegalStateException.class, () -> App.checkDlqLimit("dead", need - 1, 1 << 20, false))
                .getMessage().contains("dead max.message.bytes " + (need - 1)));
        assertTrue(assertThrows(IllegalStateException.class, () -> App.checkDlqLimit("dead", 1 << 20, need - 1, false))
                .getMessage().contains("max.request.size " + (need - 1)));
        // The bound holds for the record Kafka actually writes: one batch, every header at its longest.
        var headers = DeadLetter.largestHeaders().toArray();
        int written = org.apache.kafka.common.record.internal.MemoryRecords.withRecords(
                org.apache.kafka.common.compress.Compression.NONE,
                new org.apache.kafka.common.record.internal.SimpleRecord(Long.MAX_VALUE, (byte[]) null, (byte[]) null, headers)).sizeInBytes();
        assertTrue(written <= need, written + " > " + need);
    }

    @Test void byDefaultADlqRecordCarriesOnlyTheDlqHeaders() throws Exception {
        start(XmlToAvro::parse, new Routes("app", "dead", null, ROUTES.routes()));
        send("direct", 0, "<broken");
        var record = outputs.get("dead").readRecord();
        outputs.forEach((name, output) -> assertTrue(output.isEmpty(), name));
        assertNull(record.key(), "the input key is cleared");
        assertNull(record.value());
        assertEquals(WALL_CLOCK.toEpochMilli(), record.timestamp());
        assertNull(record.headers().lastHeader("source"), "no input header");
        assertTrue(java.util.Arrays.stream(record.headers().toArray()).allMatch(h -> h.key().startsWith(DeadLetter.PREFIX)));
        assertEquals("direct", header(record.headers(), DeadLetter.PREFIX + "topic"));
        assertEquals("0", header(record.headers(), DeadLetter.PREFIX + "offset"));
        assertEquals("XML_MALFORMED", header(record.headers(), DeadLetter.PREFIX + "reason"));
        assertEquals(Long.toString(INPUT_TIME.toEpochMilli()), header(record.headers(), DeadLetter.PREFIX + "original.timestamp"));
    }
}
