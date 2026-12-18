package io.graxa.dlq;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonValue;
import org.apache.kafka.clients.producer.RecordMetadata;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.time.Instant;
import java.util.Base64;

import static java.nio.charset.StandardCharsets.UTF_8;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record AuditRecord(String dlqTopic, int dlqPartition, long dlqOffset, String key, String reason,
                          String targetTopic, Integer targetPartition, Long targetOffset, Integer redrives,
                          @JsonInclude(JsonInclude.Include.ALWAYS) Integer attempt,
                          String redrivenBy, Instant redrivenAt,
                          String archivedBy, Instant archivedAt, String archiveNote,
                          Action action, String actionBy, Instant actionAt) {
    enum Action {
        REDRIVE("Re-drive"), ARCHIVE("Archive"), UNARCHIVE("Unarchive");
        private final String label;
        Action(String label) { this.label = label; }
        @JsonValue public String storedName() { return name(); }

        @JsonCreator
        static Action parse(String value) {
            for (var action : values()) {
                if (action.label.equals(value)) return action;
            }
            return valueOf(value);
        }

        @Override public String toString() { return label; }
    }

    // Before archiving existed, every audit entry was a re-drive.
    public AuditRecord {
        // Legacy redriveCount included the incoming generation, so its exact total is unknown.
        if (attempt == null) redrives = redrivenAt == null ? 0 : 1;
        else if (redrives == null) throw new IllegalArgumentException("Missing redrives");
        if (action == null && redrivenAt != null) {
            action = Action.REDRIVE;
            actionBy = redrivenBy;
            actionAt = redrivenAt;
        }
    }

    AuditRecord(String topic, int partition, long offset, String key, String reason, String target,
                int targetPartition, long targetOffset, int count, String by, Instant at) {
        this(topic, partition, offset, key, reason, target, targetPartition, targetOffset, count, 1,
                by, at, null, null, null, Action.REDRIVE, by, at);
    }

    boolean archived() { return archivedAt != null; }
    boolean redriven() { return redrivenAt != null; }

    static AuditRecord initial(DlqMessage message) {
        var input = message.record();
        return new AuditRecord(input.topic(), input.partition(), input.offset(), encodeKey(input.key()),
                message.reason(), null, null, null, 0, message.attempt(), null, null, null, null, null, null, null, null);
    }

    AuditRecord withArchive(boolean archive, String user, Instant now, String note) {
        return withArchive(archive, user, now, note, attempt);
    }

    AuditRecord withArchive(boolean archive, String user, Instant now, String note, Integer generation) {
        return new AuditRecord(dlqTopic, dlqPartition, dlqOffset, key, reason,
                targetTopic, targetPartition, targetOffset, redrives, generation, redrivenBy, redrivenAt,
                archive ? user : null, archive ? now : null, archive && note != null && !note.isBlank() ? note : null,
                archive ? Action.ARCHIVE : Action.UNARCHIVE, user, now);
    }

    AuditRecord withRedrive(RecordMetadata target, int generation, String user, Instant now) {
        return new AuditRecord(dlqTopic, dlqPartition, dlqOffset, key, reason,
                target.topic(), target.partition(), target.offset(), Math.incrementExact(redrives), generation, user, now,
                archivedBy, archivedAt, archiveNote, Action.REDRIVE, user, now);
    }

    private static final JsonMapper JSON = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).build();

    static String id(String topic, int partition, long offset) {
        return topic + ":" + partition + ":" + offset;
    }

    String id() { return id(dlqTopic, dlqPartition, dlqOffset); }

    static String encodeKey(byte[] bytes) {
        if (bytes == null) return null;
        try {
            return UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException invalid) {
            return "base64:" + Base64.getEncoder().encodeToString(bytes);
        }
    }

    byte[] json() { return JSON.writeValueAsBytes(this); }
    static AuditRecord parse(byte[] value) { return JSON.readValue(value, AuditRecord.class); }
}
