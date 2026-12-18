package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.util.HexFormat;

import static java.nio.charset.StandardCharsets.UTF_8;

record DlqMessage(DlqProperties.Dlq dlq, ConsumerRecord<byte[], byte[]> record) {
    record Location(int partition, long offset) {
        Location {
            if (partition < 0 || offset < 0) throw new IllegalArgumentException("Invalid DLQ location");
        }
    }

    Location location() { return new Location(record.partition(), record.offset()); }
    String id() { return AuditRecord.id(record.topic(), record.partition(), record.offset()); }
    String source() { return error("topic"); }
    String reason() { return error("reason"); }
    String error(String name) { return header(dlq.errorHeaderPrefix() + name); }
    String redrive(String name) { return header(dlq.redriveHeaderPrefix() + name); }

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
