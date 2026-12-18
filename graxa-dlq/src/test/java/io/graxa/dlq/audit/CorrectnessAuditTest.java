// Lives in src/test/java/.../audit/ but uses the production package to reach package-private API.
package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.junit.jupiter.api.Test;

import java.time.*;
import java.util.ArrayList;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;

class CorrectnessAuditTest {
    private final Clock clock = Clock.fixed(Instant.parse("2026-12-15T12:00:00Z"), ZoneOffset.UTC);
    private final DlqProperties.Audit config = new DlqProperties.Audit("log", Duration.ofDays(2), Duration.ofHours(1));
    private final AuditService audit = new AuditService(config, clock, new MockConsumer<>("earliest"));

    @Test void corruptAuditRecordsAreSkippedNotThrown() {
        String ok = "\"dlqTopic\":\"dead\",\"dlqPartition\":2,\"dlqOffset\":7,\"actionBy\":\"a\",\"actionAt\":\"2026-12-15T11:00:00Z\"";
        List<String> payloads = List.of(
                "{" + ok + ",\"action\":\"BOGUS\"}",
                "{" + ok + ",\"action\":\"ARCHIVE\",\"attempt\":1}",          // attempt without redrives
                "{" + ok + ",\"action\":\"ARCHIVE\",\"redrives\":\"x\"}",
                "{" + ok + ",\"action\":\"ARCHIVE\",\"dlqPartition\":99999999999}",
                "{\"dlqTopic\":\"dead\",\"dlqPartition\":2,\"dlqOffset\":7,\"action\":\"ARCHIVE\",\"actionAt\":\"yesterday\"}",
                "[]", "null", "42", "\"s\"", "{", "\u0000ÿ",
                "{" + ok + ",\"action\":\"ARCHIVE\",\"redrives\":1,\"attempt\":2147483648}");
        var escaped = new ArrayList<String>();
        long offset = 0;
        for (String p : payloads) {
            try {
                audit.apply(new ConsumerRecord<>("log", 0, offset++, "dead:2:7".getBytes(UTF_8), p.getBytes(UTF_8)));
            } catch (RuntimeException e) {
                escaped.add(p + " -> " + e.getClass().getName());
            }
        }
        assertThat(escaped).as("a corrupt record stops the audit reader (loaded=false forever)").isEmpty();
    }
}
