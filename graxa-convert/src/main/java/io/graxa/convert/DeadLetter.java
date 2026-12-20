package io.graxa.convert;

import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;

import static java.nio.charset.StandardCharsets.UTF_8;

public final class DeadLetter implements FixedKeyProcessor<byte[], DeadLetter.Result, byte[]> {
    /**
     * key: the output key taken from the XML, or null to keep the input key.
     * value: the serialized Avro record, once checked against the target's size limit.
     */
    public record Result(GenericRecord avro, String target, byte[] original, ConversionException error, String key,
                         byte[] value) {
        public Result(GenericRecord avro, String target, byte[] original, ConversionException error, String key) {
            this(avro, target, original, error, key, null);
        }

        public Result(GenericRecord avro, String target, byte[] original, ConversionException error) {
            this(avro, target, original, error, null);
        }

        public String xml() { return XmlToAvro.decode(original); }
    }

    private static final Logger log = LoggerFactory.getLogger(DeadLetter.class);
    /** Where the record came from, named like Kafka's share group (Queues for Kafka) dead-letter queues. */
    public static final String SOURCE = "__dlq.errors.";
    /** graxa's own details: reason, destination, input timestamp. */
    public static final String PREFIX = "__dlq.graxa.errors.";
    private final String applicationId;
    private FixedKeyProcessorContext<byte[], byte[]> context;

    public DeadLetter(String applicationId) { this.applicationId = applicationId; }

    @Override
    public void init(FixedKeyProcessorContext<byte[], byte[]> context) { this.context = context; }

    @Override
    public void process(FixedKeyRecord<byte[], Result> record) {
        Result result = record.value();
        var m = context.recordMetadata().orElseThrow();
        log.warn("{}-{} offset {} -> {} selected for DLQ: {}", m.topic(), m.partition(), m.offset(),
                result.target(), result.error().reason(), result.error().getCause());
        long failureTime = context.currentSystemTimeMs();
        Headers headers = headers(record.headers(), result, applicationId, m.topic(), m.partition(), m.offset(),
                record.timestamp());
        context.forward(record.withHeaders(headers).withValue(result.original()).withTimestamp(failureTime));
    }

    static Headers headers(Headers original, Result result, String app, String topic, int partition, long offset,
                           long originalTimestamp) {
        Headers h = new RecordHeaders();
        original.forEach(header -> {
            if (!header.key().startsWith(PREFIX) && !header.key().startsWith(SOURCE)) h.add(header);
        });
        ConversionException e = result.error();
        h.add(SOURCE + "topic", topic.getBytes(UTF_8));
        h.add(SOURCE + "partition", String.valueOf(partition).getBytes(UTF_8));
        h.add(SOURCE + "offset", String.valueOf(offset).getBytes(UTF_8));
        h.add(SOURCE + "group", truncate(app, 512));                 // the Kafka Streams consumer group is the application.id
        h.add(SOURCE + "delivery.count", "1".getBytes(UTF_8));       // a conversion failure is final: no redelivery
        h.add(SOURCE + "message", truncate(e.getMessage(), MESSAGE_LIMIT));
        h.add(PREFIX + "reason", e.reason().name().getBytes(UTF_8));
        if (result.target() != null) h.add(PREFIX + "target.topic", result.target().getBytes(UTF_8));
        h.add(PREFIX + "original.timestamp", Long.toString(originalTimestamp).getBytes(UTF_8));
        return h;
    }

    private static final int MESSAGE_LIMIT = 1024;

    static String message(ConversionException error) {
        return new String(truncate(error.getMessage(), MESSAGE_LIMIT), UTF_8);
    }

    private static byte[] truncate(String value, int limit) {
        byte[] bytes = value.getBytes(UTF_8);
        if (bytes.length <= limit) return bytes;
        while (limit > 0 && (bytes[limit] & 0xc0) == 0x80) limit--;
        return Arrays.copyOf(bytes, limit);
    }
}
