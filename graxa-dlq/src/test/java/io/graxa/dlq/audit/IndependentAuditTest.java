package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.time.*;
import java.util.*;

import static io.graxa.dlq.DlqBrowserTest.DLQ;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** Audit round 1 (December 2026), findings D1-D5: each test failed before its fix. */
class IndependentAuditTest {
    private final Instant now = Instant.parse("2026-12-18T12:00:00Z");

    private static DlqMessage withCount(long offset, String count) {
        var headers = new RecordHeaders();
        headers.add("__dlq.errors.topic", "input".getBytes(UTF_8));
        headers.add("err.reason", "bad".getBytes(UTF_8));
        if (count != null) headers.add("retry.count", count.getBytes(UTF_8));
        return new DlqMessage(DLQ, new ConsumerRecord<>("dead", 0, offset, 10L, TimestampType.CREATE_TIME,
                0, 0, "k".getBytes(UTF_8), "v".getBytes(UTF_8), headers, Optional.empty()));
    }

    /**
     * The audit topic is compact,delete and keyed by DLQ id. Once a REDRIVE entry is superseded by ARCHIVE or
     * UNARCHIVE for the same id, compaction (or a restart after it) leaves only that row, which still carries
     * targetTopic/partition/offset, but index() only indexes rows whose action is REDRIVE.
     */
    @Test void reDrivenCopyLocationSurvivesCompactionOfTheRedriveRow() {
        var config = new DlqProperties.Audit("log", Duration.ofDays(14), Duration.ofHours(1));
        var consumer = new MockConsumer<byte[], byte[]>("earliest");
        var audit = new AuditService(config, Clock.fixed(now, ZoneOffset.UTC), consumer);
        var redrive = new AuditRecord("dead", 0, 2, "k", "bad", "input", 0, 3, 1, "alice", now);
        var archive = redrive.withArchive(true, "bob", now, null);
        assertThat(archive.targetOffset()).isEqualTo(3L);
        // What a restart reads after compaction: only the latest row for key dead:0:2.
        audit.apply(new ConsumerRecord<>("log", 0, 1, "dead:0:2".getBytes(UTF_8), archive.json()));
        assertThat(audit.redriveAttempt("input", "0", "3"))
                .as("README: the audited attempt lasts as long as the audit keeps the entry")
                .isEqualTo(1);
    }

    /** A tombstone "removes an entry" (README) but the copy index keeps counting it until restart. */
    @Test void tombstoneAlsoForgetsTheCopyLikeARestartWould() {
        var config = new DlqProperties.Audit("log", Duration.ofDays(14), Duration.ofHours(1));
        var audit = new AuditService(config, Clock.fixed(now, ZoneOffset.UTC), new MockConsumer<>("earliest"));
        var redrive = new AuditRecord("dead", 0, 2, "k", "bad", "input", 0, 3, 1, "alice", now);
        audit.apply(new ConsumerRecord<>("log", 0, 1, "dead:0:2".getBytes(UTF_8), redrive.json()));
        audit.apply(new ConsumerRecord<>("log", 0, 2, "dead:0:2".getBytes(UTF_8), null));
        assertThat(audit.find("dead", 0, 2)).isNull();
        assertThat(audit.redriveAttempt("input", "0", "3")).isNull();
    }

    /** Only that entry's copy is forgotten: other re-driven copies keep their attempt. */
    @Test void tombstoneKeepsTheCopiesOfOtherEntries() {
        var config = new DlqProperties.Audit("log", Duration.ofDays(14), Duration.ofHours(1));
        var audit = new AuditService(config, Clock.fixed(now, ZoneOffset.UTC), new MockConsumer<>("earliest"));
        audit.apply(new ConsumerRecord<>("log", 0, 1, "dead:0:2".getBytes(UTF_8),
                new AuditRecord("dead", 0, 2, "k", "bad", "input", 0, 3, 1, "alice", now).json()));
        audit.apply(new ConsumerRecord<>("log", 0, 2, "dead:0:5".getBytes(UTF_8),
                new AuditRecord("dead", 0, 5, "k", "bad", "input", 0, 9, 2, "bob", now).json()));
        audit.apply(new ConsumerRecord<>("log", 0, 3, "dead:0:2".getBytes(UTF_8), null));
        assertThat(audit.redriveAttempt("input", "0", "3")).isNull();
        assertThat(audit.redriveAttempt("input", "0", "9")).isEqualTo(1);   // still known
    }

    /** Negative counts are invalid. */
    @Test void negativeRedriveCountIsInvalid() {
        var message = withCount(1, "-7");
        assertThat(message.attemptText()).isEqualTo("Invalid count");
    }
}
