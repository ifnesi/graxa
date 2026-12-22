package io.graxa.convert;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.DefaultProductionExceptionHandler;
import org.apache.kafka.streams.errors.ErrorHandlerContext;
import org.apache.kafka.streams.errors.LogAndContinueProcessingExceptionHandler;
import org.apache.kafka.streams.errors.ProcessingExceptionHandler;
import org.apache.kafka.streams.errors.ProductionExceptionHandler;
import org.apache.kafka.streams.processor.api.Record;

import java.util.Arrays;
import java.util.Map;
import java.util.Properties;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Dead letters are Kafka Streams' own (KIP-1034): Streams builds and sends each DLQ record, a copy of
 * the input with the six {@code __streams.errors.*} headers, in the same transaction as the outputs.
 * graxa adds only a policy: which failures are dead-lettered, a bounded stack trace, and a guard
 * against Streams dead-lettering a failed DLQ record.
 */
public final class DeadLetter {
    /** Kafka Streams' stack trace header (KIP-1034). */
    static final String STACKTRACE = "__streams.errors.stacktrace";
    /** Most bytes of {@link #STACKTRACE}; 0 keeps the whole trace. */
    static final String STACKTRACE_MAX_BYTES = "graxa.dlq.stacktrace.max.bytes";
    public static final int DEFAULT_STACKTRACE_MAX_BYTES = 2048;
    static final byte[] TRUNCATED = "\n... (truncated)".getBytes(UTF_8);

    private DeadLetter() { }

    /**
     * The handlers, the DLQ topic and the stack trace limit. Applied after the Kafka client settings,
     * so a client setting cannot replace them.
     */
    public static void settings(Properties p, String dlqTopic, int stackTraceMaxBytes) {
        p.put(StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG, Processing.class);
        p.put(StreamsConfig.PRODUCTION_EXCEPTION_HANDLER_CLASS_CONFIG, Production.class);
        p.put(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, dlqTopic);
        p.put(STACKTRACE_MAX_BYTES, stackTraceMaxBytes);
    }

    static String dlqTopic(Map<String, ?> configs) {
        Object topic = configs.get(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG);
        if (topic == null || topic.toString().isBlank())
            throw new ConfigException(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, topic,
                    "graxa-convert needs a DLQ topic: without one a failed record would be dropped");
        return topic.toString();
    }

    /** Unset: {@link #DEFAULT_STACKTRACE_MAX_BYTES}; 0: no limit; negative or not a number: rejected. */
    static int stackTraceMaxBytes(Object value) {
        if (value == null || value.toString().isBlank()) return DEFAULT_STACKTRACE_MAX_BYTES;
        int max;
        try { max = Integer.parseInt(value.toString().trim()); }
        catch (NumberFormatException e) { max = -1; }
        if (max < 0) throw new ConfigException(STACKTRACE_MAX_BYTES, value, "must be 0 (no limit) or a positive number of bytes");
        return max;
    }

    /**
     * A data error ({@link ConversionException}) gets Streams' standard DLQ record and processing goes on;
     * anything else (Schema Registry, serializer, a bug outside conversion) stops the app.
     */
    public static final class Processing extends LogAndContinueProcessingExceptionHandler {
        private int maxBytes;

        @Override
        public void configure(Map<String, ?> configs) {
            dlqTopic(configs);
            maxBytes = stackTraceMaxBytes(configs.get(STACKTRACE_MAX_BYTES));
            super.configure(configs);
        }

        @Override
        public ProcessingExceptionHandler.Response handleError(ErrorHandlerContext context, Record<?, ?> record,
                                                               Exception exception) {
            if (!(exception instanceof ConversionException)) return ProcessingExceptionHandler.Response.fail();
            return ProcessingExceptionHandler.Response.resume(super.handleError(context, record, exception)
                    .deadLetterQueueRecords().stream().map(dead -> limitStackTrace(dead, maxBytes)).toList());
        }
    }

    /**
     * A failed send is retried if retriable, otherwise it stops the app, without a DLQ record: unlike
     * Streams' default. Only conversion errors are dead-lettered. Streams 8.4.1 would build a DLQ record
     * for a failed DLQ send, too large again, recursively until a StackOverflowError hides the size error;
     * for a failed output send, its DLQ send can wait 60 s for metadata before the real error is logged.
     */
    public static final class Production extends DefaultProductionExceptionHandler {
        @Override
        public void configure(Map<String, ?> configs) {
            dlqTopic(configs);
            super.configure(configs);
        }

        @Override
        public ProductionExceptionHandler.Response handleError(ErrorHandlerContext context,
                                                               ProducerRecord<byte[], byte[]> record, Exception exception) {
            return exception instanceof RetriableException
                    ? ProductionExceptionHandler.Response.retry() : ProductionExceptionHandler.Response.fail();
        }
    }

    /**
     * The record with the stack trace Streams added (the last {@link #STACKTRACE} header; an input header of
     * the same name is kept) cut to {@code maxBytes}, a marker included, never inside a UTF-8 character;
     * the record itself when there is nothing to cut. 0: no limit.
     */
    static ProducerRecord<byte[], byte[]> limitStackTrace(ProducerRecord<byte[], byte[]> record, int maxBytes) {
        Header last = record.headers().lastHeader(STACKTRACE);
        if (maxBytes == 0 || last == null || last.value() == null || last.value().length <= maxBytes) return record;
        var copy = new ProducerRecord<>(record.topic(), record.partition(), record.timestamp(), record.key(), record.value());
        for (Header h : record.headers()) {
            if (h == last) copy.headers().add(STACKTRACE, truncate(h.value(), maxBytes));
            else copy.headers().add(h);
        }
        return copy;
    }

    /** {@code value} (longer than {@code maxBytes}) cut to {@code maxBytes}, ending with the marker if it fits. */
    static byte[] truncate(byte[] value, int maxBytes) {
        int marker = maxBytes >= TRUNCATED.length ? TRUNCATED.length : 0;
        int keep = maxBytes - marker;
        while (keep > 0 && (value[keep] & 0xc0) == 0x80) keep--;
        byte[] out = Arrays.copyOf(value, keep + marker);
        System.arraycopy(TRUNCATED, 0, out, keep, marker);
        return out;
    }
}
