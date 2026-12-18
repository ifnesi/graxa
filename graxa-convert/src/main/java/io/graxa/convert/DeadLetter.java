package io.graxa.convert;

import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Arrays;
import java.util.stream.Collectors;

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
    /** graxa's own details: reason, exception, destination, timestamps. */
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
                record.timestamp(), failureTime);
        context.forward(record.withHeaders(headers).withValue(result.original()).withTimestamp(failureTime));
    }

    static Headers headers(Headers original, Result result, String app, String topic, int partition, long offset,
                           long originalTimestamp, long failureTime) {
        Budget h = new Budget();
        original.forEach(header -> {
            if (!header.key().startsWith(PREFIX) && !header.key().startsWith(SOURCE)) h.headers.add(header);
        });
        ConversionException e = result.error();
        h.put(SOURCE, "topic", topic, 249);
        h.put(SOURCE, "partition", String.valueOf(partition), 16);
        h.put(SOURCE, "offset", String.valueOf(offset), 20);
        h.put(SOURCE, "group", app, 512);                // the Kafka Streams consumer group is the application.id
        h.put(SOURCE, "delivery.count", "1", 16);        // a conversion failure is final: no redelivery
        h.put(PREFIX, "reason", e.reason().name(), 64);
        if (result.target() != null) h.put(PREFIX, "target.topic", result.target(), 249);
        h.put(PREFIX, "exception.class.name", e.getClass().getName(), 128);
        h.put(PREFIX, "timestamp", Instant.ofEpochMilli(failureTime).toString(), 64);
        h.put(PREFIX, "original.timestamp", Long.toString(originalTimestamp), 20);
        h.put(PREFIX, "exception.message", e.getMessage(), MESSAGE_LIMIT);
        // Where it failed: an unexpected error is wrapped, so show the original's frames, not the wrapper's.
        Throwable origin = e;
        while (origin.getCause() != null && origin.getCause() != origin) origin = origin.getCause();
        h.put(PREFIX, "exception.stacktrace", Arrays.stream(origin.getStackTrace()).limit(10)
                .map(StackTraceElement::toString).collect(Collectors.joining("\n")), 4096);
        return h.headers;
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

    private static final class Budget {
        final Headers headers = new RecordHeaders();
        int remaining = 4096;

        void put(String prefix, String name, String value, int limit) {
            String key = prefix + name;
            remaining -= key.getBytes(UTF_8).length + 10; // reserve both Kafka length varints
            byte[] bytes = truncate(value, Math.min(limit, remaining));
            headers.add(key, bytes);
            remaining -= bytes.length;
        }
    }
}
