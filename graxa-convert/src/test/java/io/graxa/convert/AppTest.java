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
    private static final Routes ROUTES = new Routes("app", "dead", List.of(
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
        start(parser, routes, DeadLetter.DEFAULT_STACKTRACE_MAX_BYTES);
    }

    private void start(Function<String, XmlToAvro.Document> parser, Routes routes, int stackTraceMaxBytes) throws Exception {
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
        DeadLetter.settings(props, "dead", stackTraceMaxBytes);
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

    private void bad(String source, int offset, String xml, String reason) {
        send(source, offset, xml);
        var record = outcome("dead", offset);
        // Kafka Streams' own DLQ record (KIP-1034): a copy of the input, stamped with the input's time
        assertEquals(xml, new String(record.value(), UTF_8));
        assertEquals(INPUT_TIME.toEpochMilli(), record.timestamp());
        var h = record.headers();
        assertEquals(source, DlqRecords.header(h, "topic"));
        assertEquals("0", DlqRecords.header(h, "partition"));
        assertEquals(String.valueOf(offset), DlqRecords.header(h, "offset"));
        assertEquals(ConversionException.class.getName(), DlqRecords.header(h, "exception"));
        assertEquals(reason, DlqRecords.reason(h));
        assertFalse(DlqRecords.detail(h).isBlank());
        assertTrue(DlqRecords.header(h, "stacktrace").startsWith(ConversionException.class.getName() + ": " + reason + ": "));
        assertTrue(h.lastHeader(DlqRecords.PREFIX + "stacktrace").value().length <= DeadLetter.DEFAULT_STACKTRACE_MAX_BYTES);
        assertEquals(java.util.Set.of("exception", "message", "offset", "partition", "stacktrace", "topic"), DlqRecords.names(h));
    }

    @Test void rejectsInvalidCaseRenameBeforeProcessing() throws Exception {
        var registry = MockSchemaRegistry.getClientForScope(SCOPE);
        registry.register("orders-value", new AvroSchema(V1));
        var routes = new Routes("app", "dead", List.of(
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
                "SELECTOR_REPEATED");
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
            assertEquals("XML_MALFORMED", DlqRecords.reason(dead.headers()));
            assertTrue(DlqRecords.detail(dead.headers()).contains("UTF-8"));
        }
        good("direct", 2, "\uFEFF<?xml version='1.0' encoding='utf-8'?>" + xml, "orders", "id", "2");
    }

    @Test void directRecoversAfterMalformedRecord() throws Exception {
        start(XmlToAvro::parse);
        good("direct", 0, "<E><id>1</id></E>", "orders", "id", "1");
        bad("direct", 1, "<E>" + "x".repeat(12000), "XML_MALFORMED");
        good("direct", 2, "<E><id>2</id></E>", "orders", "id", "2");
    }

    @Test void routesBeforeConversion() throws Exception {
        start(XmlToAvro::parse);
        good("events", 0, "<E><Header><Kind> order </Kind></Header><Body><OrderID>7</OrderID></Body></E>",
                "orders", "id", "7");
        good("events", 1, "<E><Header><Kind>cancel</Kind></Header><Body><code>C</code></Body></E>",
                "cancelled", "code", "C");
        bad("events", 2, "<E><Header><Kind>Order</Kind></Header></E>", "SELECTOR_UNKNOWN");
        bad("events", 3, "<E/>", "SELECTOR_MISSING");
        bad("events", 4, "<E><Header><Kind>order</Kind><Kind>cancel</Kind></Header></E>", "SELECTOR_REPEATED");
        bad("events", 5, "<E><Header><Kind>order</Kind></Header><Body><x>1</x></Body></E>", "FIELD_MISSING");
        bad("events", 6, "<E><Header><Kind>cancel</Kind></Header></E>", "RECORD_PATH_NOT_FOUND");
        bad("events", 7, "<E>", "XML_MALFORMED");
    }

    @Test void selectsRootByLocalName() throws Exception {
        start(XmlToAvro::parse);
        good("roots", 0, "<x:Order xmlns:x='urn:test'><x:id>3</x:id></x:Order>", "orders", "id", "3");
        bad("roots", 1, "<Other><id>3</id></Other>", "SELECTOR_UNKNOWN");
    }

    @Test void unexpectedRuntimeFailureDoesNotStopTheNextRecord() throws Exception {
        start(xml -> {
            if ("<E/>".equals(xml)) throw new IllegalStateException("bug");
            return XmlToAvro.parse(xml);
        });
        bad("direct", 0, "<E/>", "VALUE_INVALID");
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
        var routes = new Routes("app", "dead", List.of(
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
        assertEquals("UNKNOWN_FIELDS", DlqRecords.reason(record.headers()));
        assertEquals("Unknown fields: @x", DlqRecords.detail(record.headers()));
    }

    @Test void invalidCaptureNamesRoute() {
        var routes = new Routes("app", "dead", List.of(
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
        bad("events", 7, "<ShipmentEvent uid='missing'/>", "SELECTOR_MISSING");
        bad("events", 8, "<ShipmentEvent><type>a</type><type>b</type></ShipmentEvent>", "SELECTOR_REPEATED");
        bad("events", 9, "<ShipmentEvent type='TRANSPORT.DEPA.ACT'><vessel imo='7' x='1'/></ShipmentEvent>", "UNKNOWN_FIELDS");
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
        var routes = new Routes("app", "dead", List.of(ROUTES.routes().getFirst()));
        App.topology(routes, registry, Map.of("schema.registry.url", "mock://" + SCOPE,
                "auto.register.schemas", true, "use.latest.version", true), XmlToAvro::parse, serde);
        assertTrue(serde.configured);
        serde.close();
    }

    @Test void aCaughtStackOverflowIsDeadLetteredWithABoundedStackTrace() throws Exception {
        start(xml -> "<E/>".equals(xml) ? recurse(0) : XmlToAvro.parse(xml));
        bad("direct", 0, "<E/>", "VALUE_INVALID");   // bad() checks the stack trace's bound
        good("direct", 1, "<E><id>2</id></E>", "orders", "id", "2");
    }

    private static XmlToAvro.Document recurse(int depth) { return recurse(depth + 1); }

    @Test void anInputsOwnDlqHeadersAreKeptAndTheNewOnesAppended() throws Exception {
        start(XmlToAvro::parse);
        var input = driver.createInputTopic("direct", new StringSerializer(), new StringSerializer());
        var headers = new RecordHeaders().add(DlqRecords.PREFIX + "topic", "older".getBytes(UTF_8));
        input.pipeInput(new TestRecord<>("k", "<broken", headers, INPUT_TIME));
        var topics = new ArrayList<String>();
        outputs.get("dead").readRecord().headers().headers(DlqRecords.PREFIX + "topic").forEach(h -> topics.add(new String(h.value(), UTF_8)));
        assertEquals(List.of("older", "direct"), topics, "Kafka Streams appends; the DLQ Manager then blocks the re-drive");
    }

    @Test void stackTraceIsCutAtAUtf8BoundaryAndTheRestOfTheRecordIsKept() {
        String trace = "x" + "\u00e9".repeat(2000);
        var h = new RecordHeaders().add(DeadLetter.STACKTRACE, "input".getBytes(UTF_8)).add("a", "1".getBytes(UTF_8))
                .add("a", "2".getBytes(UTF_8)).add(DeadLetter.STACKTRACE, trace.getBytes(UTF_8))
                .add("__streams.errors.topic", "t".getBytes(UTF_8));
        var record = new org.apache.kafka.clients.producer.ProducerRecord<>("dead", 3, 42L, "k".getBytes(UTF_8), "v".getBytes(UTF_8), h);
        var cutRecord = DeadLetter.limitStackTrace(record, 101);
        assertEquals(List.of("dead", 3, 42L, "k", "v"), List.of(cutRecord.topic(), cutRecord.partition(), cutRecord.timestamp(),
                new String(cutRecord.key(), UTF_8), new String(cutRecord.value(), UTF_8)));
        var all = cutRecord.headers().toArray();
        assertEquals(List.of(DeadLetter.STACKTRACE + "=input", "a=1", "a=2", "__streams.errors.topic=t"),
                java.util.Arrays.stream(all).filter(x -> x != all[3]).map(x -> x.key() + "=" + new String(x.value(), UTF_8)).toList(),
                "order, duplicates and the input's same-name header kept");
        byte[] cut = all[3].value();
        assertTrue(cut.length <= 101, String.valueOf(cut.length));
        String text = new String(cut, UTF_8);
        assertArrayEquals(cut, text.getBytes(UTF_8), "no split character");
        assertTrue(text.startsWith("x\u00e9") && text.endsWith("\n... (truncated)"), text);
        for (int max : new int[]{0, trace.getBytes(UTF_8).length})   // no limit, or already short enough
            assertSame(record, DeadLetter.limitStackTrace(record, max));
        assertArrayEquals(DeadLetter.TRUNCATED, DeadLetter.truncate(trace.getBytes(UTF_8), DeadLetter.TRUNCATED.length),
                "the marker alone when it fits exactly");
        assertEquals(5, DeadLetter.truncate(trace.getBytes(UTF_8), 6).length, "too small for the marker: cut only");
    }

    @Test void theConfiguredStackTraceLimitReachesTheDlqRecord() throws Exception {
        start(XmlToAvro::parse, ROUTES, 256);
        send("direct", 0, "<broken");
        byte[] trace = outcome("dead", 0).headers().lastHeader(DeadLetter.STACKTRACE).value();
        assertTrue(trace.length <= 256 && new String(trace, UTF_8).endsWith("(truncated)"), String.valueOf(trace.length));
    }

    @Test void stackTraceLimitDefaultsTo2048AndRejectsNegativeValues() {
        assertEquals(2048, DeadLetter.stackTraceMaxBytes(null));
        assertEquals(2048, DeadLetter.stackTraceMaxBytes(" "));
        assertEquals(0, DeadLetter.stackTraceMaxBytes("0"));
        assertEquals(500, DeadLetter.stackTraceMaxBytes(" 500 "));
        for (String bad : List.of("-1", "2k"))
            assertThrows(org.apache.kafka.common.config.ConfigException.class, () -> DeadLetter.stackTraceMaxBytes(bad), bad);
    }

    @Test void bothHandlersRefuseToRunWithoutADlqTopic() {
        for (Map<String, ?> configs : List.of(Map.<String, Object>of(), Map.of(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, " "))) {
            assertThrows(org.apache.kafka.common.config.ConfigException.class, () -> new DeadLetter.Processing().configure(configs));
            assertThrows(org.apache.kafka.common.config.ConfigException.class, () -> new DeadLetter.Production().configure(configs));
        }
    }

    @Test void aDlqRecordThatCannotBeSentFailsWithoutASecondDlqRecord() {
        var guard = new DeadLetter.Production();
        guard.configure(Map.of(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, "dead"));
        var context = context();
        var tooLarge = new org.apache.kafka.common.errors.RecordTooLargeException("too large");
        var dlq = guard.handleError(context, new org.apache.kafka.clients.producer.ProducerRecord<>("dead", new byte[1], new byte[1]), tooLarge);
        assertEquals(org.apache.kafka.streams.errors.ProductionExceptionHandler.Result.FAIL, dlq.result());
        assertTrue(dlq.deadLetterQueueRecords().isEmpty());
        // Anything else is Streams' default: an output gets its DLQ record, a retriable error is retried.
        var output = guard.handleError(context, new org.apache.kafka.clients.producer.ProducerRecord<>("orders", new byte[1], new byte[1]), tooLarge);
        assertEquals(org.apache.kafka.streams.errors.ProductionExceptionHandler.Result.FAIL, output.result());
        assertEquals(List.of("dead"), output.deadLetterQueueRecords().stream().map(org.apache.kafka.clients.producer.ProducerRecord::topic).toList());
        var retry = guard.handleError(context, new org.apache.kafka.clients.producer.ProducerRecord<>("dead", new byte[1], new byte[1]),
                new org.apache.kafka.common.errors.TimeoutException("later"));
        assertEquals(org.apache.kafka.streams.errors.ProductionExceptionHandler.Result.RETRY, retry.result());
    }

    @Test void onlyAConversionErrorIsDeadLettered() {
        var handler = new DeadLetter.Processing();
        handler.configure(Map.of(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, "dead"));
        var record = new org.apache.kafka.streams.processor.api.Record<>("k", "v", 0L);
        var dead = handler.handleError(context(), record, new ConversionException(ConversionException.Reason.FIELD_MISSING, "f"));
        assertEquals(org.apache.kafka.streams.errors.ProcessingExceptionHandler.Result.RESUME, dead.result());
        assertEquals(1, dead.deadLetterQueueRecords().size());
        var fatal = handler.handleError(context(), record, new IllegalStateException("registry down"));
        assertEquals(org.apache.kafka.streams.errors.ProcessingExceptionHandler.Result.FAIL, fatal.result());
        assertTrue(fatal.deadLetterQueueRecords().isEmpty());
    }

    @Test void clientSettingsCannotReplaceTheDlqHandlers() {
        var p = App.settings("dead", Map.of("bootstrap.servers", "b:9092",
                StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG, "x.Other",
                StreamsConfig.PRODUCTION_EXCEPTION_HANDLER_CLASS_CONFIG, "x.Other",
                StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, "elsewhere"), "app", null, 1179648, -1, null);
        assertEquals(DeadLetter.Processing.class, p.get(StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG));
        assertEquals(DeadLetter.Production.class, p.get(StreamsConfig.PRODUCTION_EXCEPTION_HANDLER_CLASS_CONFIG));
        assertEquals("dead", p.get(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG));
        assertEquals(2048, p.get(DeadLetter.STACKTRACE_MAX_BYTES));
        assertEquals("b:9092", p.get("bootstrap.servers"));
    }

    private static org.apache.kafka.streams.errors.ErrorHandlerContext context() {
        return new org.apache.kafka.streams.errors.ErrorHandlerContext() {
            public String topic() { return "direct"; }
            public int partition() { return 0; }
            public long offset() { return 3; }
            public Headers headers() { return new RecordHeaders(); }
            public String processorNodeId() { return "convert"; }
            public org.apache.kafka.streams.processor.TaskId taskId() { return new org.apache.kafka.streams.processor.TaskId(0, 0); }
            public long timestamp() { return 1; }
            public byte[] sourceRawKey() { return "k".getBytes(UTF_8); }
            public byte[] sourceRawValue() { return "<x/>".getBytes(UTF_8); }
        };
    }
}
