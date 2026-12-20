package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.util.HexFormat;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * @param redriveAttempt attempt of the audited re-drive that wrote this record's source record, or null.
 *                       It keeps the count right when a dead-lettering step dropped the re-drive headers.
 */
record DlqMessage(DlqProperties.Dlq dlq, ConsumerRecord<byte[], byte[]> record, Integer redriveAttempt) {
    DlqMessage(DlqProperties.Dlq dlq, ConsumerRecord<byte[], byte[]> record) { this(dlq, record, null); }

    record Location(int partition, long offset) {
        Location {
            if (partition < 0 || offset < 0) throw new IllegalArgumentException("Invalid DLQ location");
        }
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
    /** An optional detail header (reason, exception, destination...), or null when the DLQ has none. */
    String error(String name) { return dlq.errorHeaderPrefix() == null ? null : header(dlq.errorHeaderPrefix() + name); }
    String redrive(String name) { return header(dlq.redriveHeaderPrefix() + name); }

    /** The higher of the re-drive header count and the audit trail, plus one; null if the header is invalid. */
    Integer attempt() {
        try { return RedriveHeaders.nextCount(this); }
        catch (NumberFormatException | ArithmeticException invalid) { return null; }
    }

    String attemptText() {
        var generation = attempt();
        return generation == null ? "Invalid count" : generation.toString();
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
