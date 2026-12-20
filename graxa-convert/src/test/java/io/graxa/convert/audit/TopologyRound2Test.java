// Audit round 2: topology behaviour after the byte[] key / in-processor serialization change.
package io.graxa.convert;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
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

class TopologyRound2Test {
    private static final String SCOPE = "round2-topology";
    private static final String R = """
            {"type":"record","name":"R","fields":[{"name":"v","type":["null","string"],"default":null},
              {"name":"id","type":["null","string"],"default":null}]}""";
    private TopologyTestDriver driver;
    private SchemaRegistryClient registry;

    @AfterEach void close() {
        if (driver != null) driver.close();
        MockSchemaRegistry.dropScope(SCOPE);
    }

    private void start(Routes.Route route, ToIntFunction<String> limits) throws Exception {
        registry = MockSchemaRegistry.getClientForScope(SCOPE);
        registry.register("out-value", new AvroSchema(R));
        Map<String, Object> config = Map.of("schema.registry.url", "mock://" + SCOPE);
        var routes = new Routes("app", "dead", true, List.of(route));
        Properties props = new Properties();
        props.put("application.id", "app");
        props.put("bootstrap.servers", "unused:9092");
        driver = new TopologyTestDriver(App.topology(routes, registry, config, XmlToAvro::parse, new GenericAvroSerde(registry), limits), props);
    }

    private void send(byte[] key, byte[] value, RecordHeaders headers) {
        driver.createInputTopic("in", new ByteArraySerializer(), new ByteArraySerializer())
                .pipeInput(new TestRecord<>(key, value, headers, Instant.now()));
    }

    private org.apache.kafka.streams.TestOutputTopic<byte[], byte[]> topic(String name) {
        return driver.createOutputTopic(name, new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }

    private static final String XML = "<R><v>hello</v><id>K-1</id></R>";

    /** size = 128 + key + value + per header (10 + name + value): exactly at the limit passes, one over goes to the DLQ. */
    @Test void sizeLimitBoundaryCountsKeyValueAndHeaders() throws Exception {
        start(new Routes.Route("in", "out", null, null, null, null, "strict"), topic -> Integer.MAX_VALUE);
        byte[] key = "k".getBytes(UTF_8);
        send(key, XML.getBytes(UTF_8), new RecordHeaders());
        int valueSize = topic("out").readRecord().value().length;
        int exact = 128 + key.length + valueSize + 10 + "h".length() + 3;
        for (int limit : new int[]{exact, exact - 1}) {
            driver.close();
            MockSchemaRegistry.dropScope(SCOPE);
            start(new Routes.Route("in", "out", null, null, null, null, "strict"), topic -> limit);
            var headers = new RecordHeaders();
            headers.add("h", new byte[3]);
            send(key, XML.getBytes(UTF_8), headers);
            if (limit == exact) assertEquals(valueSize, topic("out").readRecord().value().length);
            else assertEquals("OUTPUT_TOO_LARGE", new String(topic("dead").readRecord().headers()
                    .lastHeader("__dlq.graxa.errors.reason").value(), UTF_8));
        }
    }

    /** A key derived from the XML is what is written, so it is what counts: the input key is irrelevant. */
    @Test void derivedKeyReplacesInputKeyOnOutputButNotOnTheDlq() throws Exception {
        start(new Routes.Route("in", "out", null, null, null, null, "strict", null, List.of("/id"), null), topic -> 1_000_000);
        byte[] binary = {(byte) 0xff, 0, (byte) 0xc3};
        send(binary, XML.getBytes(UTF_8), new RecordHeaders());
        assertArrayEquals("K-1".getBytes(UTF_8), topic("out").readRecord().key());
        send(binary, "<R><v>x</v></R>".getBytes(UTF_8), new RecordHeaders());
        var dead = topic("dead").readRecord();
        assertArrayEquals(binary, dead.key());
        assertEquals("KEY_MISSING", new String(dead.headers().lastHeader("__dlq.graxa.errors.reason").value(), UTF_8));
    }

    @Test void nullKeyAndTombstoneGoToTheDlqUnchanged() throws Exception {
        start(new Routes.Route("in", "out", null, null, null, null, "strict"), topic -> 1_000_000);
        send(null, null, new RecordHeaders());
        var dead = topic("dead").readRecord();
        assertNull(dead.key());
        assertNull(dead.value());
        send(null, XML.getBytes(UTF_8), new RecordHeaders());
        assertNull(topic("out").readRecord().key());
        send(new byte[0], XML.getBytes(UTF_8), new RecordHeaders());
        assertArrayEquals(new byte[0], topic("out").readRecord().key());
    }

    /** Schema Registry failures must stop processing, never dead-letter the message. */
    @Test void schemaRegistryErrorStopsInsteadOfDeadLettering() throws Exception {
        start(new Routes.Route("in", "out", null, null, null, null, "strict"), topic -> 1_000_000);
        registry.deleteSubject("out-value");
        var e = assertThrows(RuntimeException.class, () -> send(null, XML.getBytes(UTF_8), new RecordHeaders()));
        System.out.println("SR failure: " + e);
        assertTrue(topic("dead").isEmpty());
        assertTrue(topic("out").isEmpty());
    }

    /** OUTPUT_TOO_LARGE keeps the producer headers and the input key, value byte for byte. */
    @Test void outputTooLargeKeepsTheOriginalRecord() throws Exception {
        start(new Routes.Route("in", "out", null, null, null, null, "strict"), topic -> 150);
        var headers = new RecordHeaders();
        headers.add("trace", "abc".getBytes(UTF_8));
        byte[] key = {1, 2, (byte) 0x80};
        byte[] value = ("<R><v>" + "é".repeat(30) + "</v></R>").getBytes(UTF_8);
        send(key, value, headers);
        var dead = topic("dead").readRecord();
        assertArrayEquals(key, dead.key());
        assertArrayEquals(value, dead.value());
        assertArrayEquals("abc".getBytes(UTF_8), dead.headers().lastHeader("trace").value());
        assertEquals("out", new String(dead.headers().lastHeader("__dlq.graxa.errors.target.topic").value(), UTF_8));
    }
}
