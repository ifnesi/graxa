package io.graxa.convert;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Properties;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class XmlInputAuditTest {
    private static final String SCHEMA = """
            {"type":"record","name":"Sample","fields":[{"name":"value","type":"string"}]}
            """;
    private static final String DECLARATION = "<?xml version='1.0' encoding='ISO-8859-1'?>";

    @Test void declaredNonUtf8XmlConvertsWithoutCorruptionOrGoesToDlqUnchanged() throws Exception {
        byte[] original = (DECLARATION + "<sample><value>café</value></sample>").getBytes(ISO_8859_1);
        var registry = registry();
        try (var driver = driver(registry);
             var decoder = new KafkaAvroDeserializer(registry)) {
            decoder.configure(registryConfig(), false);
            var input = driver.createInputTopic("samples", new StringSerializer(), new ByteArraySerializer());
            var output = driver.createOutputTopic("converted", new StringDeserializer(), new ByteArrayDeserializer());
            var dlq = driver.createOutputTopic("dead", new StringDeserializer(), new ByteArrayDeserializer());
            input.pipeInput("sample", original);

            if (output.isEmpty()) {
                assertFalse(dlq.isEmpty(), "Rejected records should go to the DLQ");
                assertArrayEquals(original, dlq.readValue());
            } else {
                var value = (GenericRecord) decoder.deserialize("converted", output.readValue());
                assertEquals("café", value.get("value").toString());
            }
        }
    }

    @Test void rejectedXmlPreservesOriginalNonUtf8BytesInDlq() throws Exception {
        byte[] original = (DECLARATION + "<sample><other>café</other></sample>").getBytes(ISO_8859_1);
        try (var driver = driver(registry())) {
            var input = driver.createInputTopic("samples", new StringSerializer(), new ByteArraySerializer());
            var dlq = driver.createOutputTopic("dead", new StringDeserializer(), new ByteArrayDeserializer());
            input.pipeInput("sample", original);

            assertFalse(dlq.isEmpty());
            assertArrayEquals(original, dlq.readValue());
        }
    }

    private static MockSchemaRegistryClient registry() throws Exception {
        var registry = new MockSchemaRegistryClient();
        registry.register("converted-value", new AvroSchema(SCHEMA));
        return registry;
    }

    private static Map<String, Object> registryConfig() {
        return Map.of("schema.registry.url", "mock://xml-input-audit");
    }

    private static TopologyTestDriver driver(MockSchemaRegistryClient registry) throws Exception {
        var route = new Routes.Route("samples", "converted", null, null, null, null);
        var routes = new Routes("xml-input-audit", "dead", List.of(route));
        var properties = new Properties();
        properties.put("application.id", "xml-input-audit");
        properties.put("bootstrap.servers", "unused:9092");
        DeadLetter.settings(properties, "dead", DeadLetter.DEFAULT_STACKTRACE_MAX_BYTES);
        return new TopologyTestDriver(App.topology(routes, registry, registryConfig(), XmlToAvro::parse), properties);
    }
}
