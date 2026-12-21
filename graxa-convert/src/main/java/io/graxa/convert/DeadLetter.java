package io.graxa.convert;

import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Writes a failed record to the DLQ, as a share group's broker does (KIP-1191): with
 * {@code copyRecord} false, a record of headers only (no key, no value, none of the input's
 * headers); true, the input key, value and headers as well. A regular processor, because the
 * header-only record clears the key.
 */
public final class DeadLetter implements Processor<byte[], DeadLetter.Result, byte[], byte[]> {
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
    /** graxa's DLQ headers: the source record, the reason, the destination, the input timestamp. */
    public static final String PREFIX = "__graxa.errors.";
    /** Every DLQ writer's reserved headers (graxa, a share group's broker, Kafka Connect, Kafka Streams): never copied. */
    static final List<String> RESERVED = List.of(PREFIX, "__dlq.errors.", "__connect.errors.", "__streams.errors.");
    private final String applicationId;
    private final boolean copyRecord;
    private ProcessorContext<byte[], byte[]> context;

    public DeadLetter(String applicationId, boolean copyRecord) {
        this.applicationId = applicationId;
        this.copyRecord = copyRecord;
    }

    @Override
    public void init(ProcessorContext<byte[], byte[]> context) { this.context = context; }

    @Override
    public void process(Record<byte[], Result> record) {
        Result result = record.value();
        var m = context.recordMetadata().orElseThrow();
        log.warn("{}-{} offset {} -> {} selected for DLQ: {}", m.topic(), m.partition(), m.offset(),
                result.target(), result.error().reason(), result.error().getCause());
        long failureTime = context.currentSystemTimeMs();
        Headers headers = headers(copyRecord ? record.headers() : null, result, applicationId, m.topic(), m.partition(),
                m.offset(), record.timestamp());
        context.forward(copyRecord ? new Record<>(record.key(), result.original(), failureTime, headers)
                : new Record<byte[], byte[]>(null, null, failureTime, headers));
    }

    /** {@code original}: the input's headers, copied first; null for a record of headers only. */
    static Headers headers(Headers original, Result result, String app, String topic, int partition, long offset,
                           long originalTimestamp) {
        Headers h = new RecordHeaders();
        if (original != null) original.forEach(header -> {
            if (RESERVED.stream().noneMatch(header.key()::startsWith)) h.add(header);
        });
        ConversionException e = result.error();
        h.add(PREFIX + "topic", topic.getBytes(UTF_8));
        h.add(PREFIX + "partition", String.valueOf(partition).getBytes(UTF_8));
        h.add(PREFIX + "offset", String.valueOf(offset).getBytes(UTF_8));
        h.add(PREFIX + "group", truncate(app, GROUP_LIMIT));         // the Kafka Streams consumer group is the application.id
        h.add(PREFIX + "message", truncate(e.getMessage(), MESSAGE_LIMIT));
        h.add(PREFIX + "reason", e.reason().name().getBytes(UTF_8));
        if (result.target() != null) h.add(PREFIX + "target.topic", result.target().getBytes(UTF_8));
        h.add(PREFIX + "original.timestamp", Long.toString(originalTimestamp).getBytes(UTF_8));
        return h;
    }

    private static final int MESSAGE_LIMIT = 1024;
    private static final int GROUP_LIMIT = 512;
    private static final int TOPIC_NAME_LIMIT = 249;   // Kafka's longest topic name

    /**
     * The most bytes a record of headers only can take, batch and record framing included: the
     * headers at their limits (the longest topic names, group, message, reason, partition, offset
     * and timestamps), measured with the same estimate the outputs use.
     */
    static final int HEADER_ONLY_MAX = (int) App.Convert.size(null, null, largestHeaders());

    /** The headers of a record of headers only, every one at its longest. */
    static Headers largestHeaders() {
        var reason = Arrays.stream(ConversionException.Reason.values())
                .max(java.util.Comparator.comparingInt(r -> r.name().length())).orElseThrow();
        var result = new Result(null, "t".repeat(TOPIC_NAME_LIMIT), null, new ConversionException(reason, "m".repeat(MESSAGE_LIMIT)));
        return headers(null, result, "g".repeat(GROUP_LIMIT), "t".repeat(TOPIC_NAME_LIMIT), Integer.MIN_VALUE,
                Long.MIN_VALUE, Long.MIN_VALUE);
    }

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
