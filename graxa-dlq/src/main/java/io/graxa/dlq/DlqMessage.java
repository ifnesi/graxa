package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.UTF_8;

record DlqMessage(DlqProperties.Dlq dlq, ConsumerRecord<byte[], byte[]> record) {
    /** graxa-convert's reserved headers, whatever error-header-prefix says. */
    static final String GRAXA = "__dlq.graxa.errors.";
    static final String ORIGINAL_TIMESTAMP = GRAXA + "original.timestamp";
    private static final Set<String> GRAXA_FIELDS = Set.of("reason", "target.topic", "original.timestamp");

    record Location(int partition, long offset) {
        Location {
            if (partition < 0 || offset < 0) throw new IllegalArgumentException("Invalid DLQ location");
        }
    }

    /** Where the record that failed is: its source topic, partition and offset. */
    record SourceRef(String topic, Location location) {
        @Override public String toString() { return topic + " · " + location.partition() + " · " + location.offset(); }
    }

    Location location() { return new Location(record.partition(), record.offset()); }
    String id() { return AuditRecord.id(record.topic(), record.partition(), record.offset()); }
    /** Source topic, from the {@code source-header-prefix} headers ({@code __dlq.errors.topic}). */
    String source() { return sourceHeader("topic"); }
    /** Why a message has no re-drive destination: the header that names it is missing. */
    String noSourceReason() {
        return "No " + dlq.sourceHeaderPrefix() + "topic header, so the topic it came from (where a re-drive goes) is unknown";
    }
    String sourceHeader(String name) { return header(dlq.sourceHeaderPrefix() + name); }

    /** "topic · partition · offset" from the source headers, "-" for each one missing. */
    String sourceLocation() {
        return String.join(" · ", Stream.of("topic", "partition", "offset")
                .map(k -> Objects.requireNonNullElse(sourceHeader(k), "-")).toList());
    }
    /** Exactly one topic, partition and offset header, with non-negative numbers; otherwise null, never a guess. */
    SourceRef sourceRef() {
        String topic = single(dlq.sourceHeaderPrefix() + "topic");
        String partition = single(dlq.sourceHeaderPrefix() + "partition");
        String offset = single(dlq.sourceHeaderPrefix() + "offset");
        if (topic == null || partition == null || offset == null) return null;
        try {
            return new SourceRef(topic, new Location(Integer.parseInt(partition), Long.parseLong(offset)));
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }
    /** The value of the one header {@code name}; null when it is missing or repeated. */
    private String single(String name) {
        var all = record.headers().headers(name).iterator();
        if (!all.hasNext()) return null;
        var value = all.next().value();
        return all.hasNext() ? null : text(value);
    }
    /**
     * Whether a re-drive needs the original from the source topic: always for a share group (the
     * broker drops the producer's headers); for a graxa record with no key and no value, a record of
     * headers only (dlqCopyRecord false). Connect and other DLQs: never. Whether the reference is
     * usable is {@link #sourceRef}'s question.
     */
    boolean requiresOriginal() {
        return dlq.shareGroup() || dlq.graxa() && record.key() == null && record.value() == null;
    }

    /** Why a graxa record of headers only can't be checked against its original (it is then blocked), or null. */
    String invalidHeaders() {
        if (!dlq.graxa() || !requiresOriginal() || originalTimestamp() != null) return null;
        return "Invalid DLQ headers: a record of headers only needs exactly one " + ORIGINAL_TIMESTAMP
                + " header, in epoch milliseconds";
    }

    /** On a graxa DLQ, the input's timestamp from exactly one valid header; otherwise null. */
    Long originalTimestamp() {
        String value = dlq.graxa() ? single(ORIGINAL_TIMESTAMP) : null;
        if (value == null) return null;
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException invalid) {
            return null;
        }
    }

    /** graxa's reason code, else the share group broker's text ({@code __dlq.errors.message}). */
    String reason() {
        String code = error("reason");
        return code != null ? code : sourceHeader("message");
    }
    /** The error text: {@code exception.message} under the error prefix (Connect), else {@code __dlq.errors.message}. */
    String errorMessage() {
        String text = error("exception.message");
        return text != null ? text : sourceHeader("message");
    }
    /** A source or error header: shown under Error, removed by a re-drive. */
    boolean errorHeader(String key) {
        String errors = dlq.errorHeaderPrefix();
        return key.startsWith(dlq.sourceHeaderPrefix()) || errors != null && key.startsWith(errors)
                || dlq.graxa() && key.startsWith(GRAXA);
    }
    /**
     * An optional detail header (reason, exception, destination...) under error-header-prefix. On a
     * graxa DLQ, graxa's own (reason, target.topic, original.timestamp) by their fixed names, whatever
     * the prefix says.
     */
    String error(String name) {
        if (dlq.graxa() && GRAXA_FIELDS.contains(name)) return header(GRAXA + name);
        return dlq.errorHeaderPrefix() == null ? null : header(dlq.errorHeaderPrefix() + name);
    }
    private String header(String name) {
        Header h = record.headers().lastHeader(name);
        return h == null ? null : text(h.value());
    }

    static String text(byte[] bytes) {
        if (bytes == null) return null;
        try {
            return UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException invalid) {
            return HexFormat.of().withPrefix("\\x").formatHex(bytes);
        }
    }
}
