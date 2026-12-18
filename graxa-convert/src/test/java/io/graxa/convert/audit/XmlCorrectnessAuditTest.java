package io.graxa.convert;

import org.apache.avro.Schema;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.internal.AbstractRecords;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.streams.StreamsConfig;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class XmlCorrectnessAuditTest {
    @Test void captureAcceptsNullableMapWithNullAsTheSecondBranch() {
        var schema = new Schema.Parser().parse("""
                {"type":"record","name":"Sample","fields":[
                  {"name":"value","type":"string"},
                  {"name":"extras","type":[{"type":"map","values":"string"},"null"]}
                ]}
                """);
        var converter = assertDoesNotThrow(() -> new XmlToAvro(schema, "", null, "capture:extras"));
        assertEquals(Map.of("@extra", "kept"), converter.convert("<sample value='ok' extra='kept'/>").get("extras"));
    }

    @Test void rejectedRecordThatFitsInputHasRoomForItsDlqHeaders() {
        var config = new StreamsConfig(Map.of("application.id", "audit", "bootstrap.servers", "unused:9092",
                "processing.guarantee", "exactly_once_v2"));
        String requestSize = ProducerConfig.MAX_REQUEST_SIZE_CONFIG;
        int max = (Integer) config.getProducerConfigs("audit")
                .getOrDefault(requestSize, ProducerConfig.configDef().defaultValues().get(requestSize));
        byte[] key = "sample".getBytes(UTF_8);
        String xml = "<sample>" + "x".repeat(1_048_064 - "<sample></sample>".length()) + "</sample>";
        byte[] value = xml.getBytes(UTF_8);
        var route = new Routes.Route("samples", "converted", null, null, null, null);
        var schema = new Schema.Parser().parse("""
                {"type":"record","name":"Sample","fields":[{"name":"value","type":"string"}]}
                """);
        var processor = new RouteProcessor(route, List.of(
                RouteProcessor.Target.prepare(route.destinations().getFirst(), schema)));
        var result = processor.process(xml, XmlToAvro::parse, null);
        assertNotNull(result.error());

        var incoming = new RecordHeaders();
        var outgoing = DeadLetter.headers(incoming, result, "audit", "samples", 0, 1, 1, 2);
        int inputBytes = estimatedSize(key, value, incoming.toArray());
        int dlqBytes = estimatedSize(key, result.xml().getBytes(UTF_8), outgoing.toArray());
        assertTrue(inputBytes <= max, () -> "Input estimate " + inputBytes + " exceeds " + max);
        assertTrue(dlqBytes <= App.producerMaxRequestSize(), () -> "DLQ estimate " + dlqBytes + " exceeds max.request.size " + App.producerMaxRequestSize()
                + " for input estimate " + inputBytes);
    }

    private static int estimatedSize(byte[] key, byte[] value, Header[] headers) {
        return AbstractRecords.estimateSizeInBytesUpperBound(RecordBatch.CURRENT_MAGIC_VALUE, CompressionType.NONE,
                key, value, headers);
    }
}
