package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.UTF_8;

record DlqMessage(DlqProperties.Dlq dlq, ConsumerRecord<byte[], byte[]> record) {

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
        String topic = single("topic");
        String partition = single("partition");
        String offset = single("offset");
        if (topic == null || partition == null || offset == null) return null;
        try {
            return new SourceRef(topic, new Location(Integer.parseInt(partition), Long.parseLong(offset)));
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }
    private String single(String name) {
        var all = record.headers().headers(dlq.sourceHeaderPrefix() + name).iterator();
        if (!all.hasNext()) return null;
        var value = all.next().value();
        return all.hasNext() ? null : text(value);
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
        return key.startsWith(dlq.sourceHeaderPrefix()) || errors != null && key.startsWith(errors);
    }
    /** An optional detail header (reason, exception, destination...), or null when the DLQ has none. */
    String error(String name) { return dlq.errorHeaderPrefix() == null ? null : header(dlq.errorHeaderPrefix() + name); }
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
