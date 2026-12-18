package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

import java.time.*;
import java.util.*;

import static io.graxa.dlq.DlqBrowserTest.DLQ;
import static io.graxa.dlq.DlqMessage.Location;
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
     * The sweep decides "nobody acted on it" from its own audit read, then calls RedriveService.archive,
     * which only checks "already archived". An operator re-drive (or any action) committed in between,
     * or an audit snapshot that was being rebuilt when the sweep looked, is overridden by an auto-archive.
     */
    @Test void autoArchiveMustNotArchiveARecordSomeoneActedOnAfterTheSweepLooked() {
        var config = DlqBrowserTest.config(10, 100, 10);
        var audit = mock(AuditService.class);
        var access = mock(AccessService.class);
        var browser = mock(DlqBrowser.class);
        var full = new AccessService.Permission(false, true, true, true);
        var snapshot = new AccessService.Snapshot(now, null, Set.of(), true,
                Map.of("dead", full, "audit", full, "input", full), Map.of(new TopicPartition("dead", 0), 0L));
        when(access.snapshot()).thenReturn(snapshot);
        when(access.refresh()).thenReturn(snapshot);
        when(audit.loaded()).thenReturn(true);
        var message = withCount(1, "4");                          // attempt 5 = DLQ default auto-archive-attempts
        assertThat(message.attempt()).isEqualTo(5);
        when(browser.scanFrom(eq("dead"), anyMap(), anyInt(), any())).thenAnswer(AutoArchiverTest.scanning(List.of(message), Map.of(0, 2L)));
        when(browser.read(eq("dead"), anyCollection())).thenReturn(Map.of(new Location(0, 1), message));
        // Untouched when the sweep looked; re-driven by alice by the time the archive runs.
        var redriven = new AuditRecord("dead", 0, 1, "k", "bad", "input", 0, 42, 1, "alice", now);
        when(audit.find("dead", 0, 1)).thenReturn(null, redriven);
        var producer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        var service = new RedriveService(config, audit, access, browser, Clock.fixed(now, ZoneOffset.UTC), () -> producer);
        var archiver = new AutoArchiver(config, browser, audit, access, service);

        archiver.sweep(DLQ);

        assertThat(producer.history())
                .as("README: a record with any audit entry (re-driven, archived or unarchived by someone) is never auto-archived")
                .noneMatch(r -> AuditRecord.parse(r.value()).archivedBy() != null);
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

    /** Negative counts are accepted, shown and propagated, and keep a message below any auto-archive limit. */
    @Test void negativeRedriveCountIsInvalid() {
        var message = withCount(1, "-7");
        assertThat(message.attemptText()).isEqualTo("Invalid count");
    }

    /**
     * The auto-archive sweep keeps every scanned record (key, value, headers) in memory for one batch of
     * ui.scan-limit (20,000 shipped) records, although it needs only the location and the attempt.
     * After a restart it starts at the earliest offset, so a DLQ with 20,000 records averaging 13 KB
     * holds ~260 MB: the chart's 1 GiB limit gives the default JVM a 256 MB heap.
     */
    @Test void sweepBatchDoesNotRetainRecordValues() {
        int records = 20_000, size = 4 * 1024;
        var partition = new TopicPartition("dead", 0);
        var consumer = new MockConsumer<byte[], byte[]>("earliest");
        consumer.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 0L));
        consumer.updateEndOffsets(Map.of(partition, (long) records));
        for (int batch = 0; batch < records / 1000; batch++) {
            int first = batch * 1000;
            consumer.schedulePollTask(() -> {
                for (int i = first; i < first + 1000; i++)
                    consumer.addRecord(new ConsumerRecord<>("dead", 0, i, "k".getBytes(UTF_8), new byte[size]));
            });
        }
        var browser = new DlqBrowser(DlqBrowserTest.config(100, records, 500), new ConsumerPool(1, () -> consumer),
                mock(AuditService.class), mock(AccessService.class));
        // The sweep's filter: only messages at the auto-archive limit (none here: all are attempt 1) are held.
        var batch = browser.scanFrom("dead", Map.of(), records, m -> m.attempt() != null && m.attempt() >= 5 ? m : null);
        assertThat(batch.next()).isEqualTo(Map.of(0, (long) records));
        long retained = batch.messages().stream().mapToLong(m -> m.record().value().length).sum();
        assertThat(retained).as("value bytes held by one auto-archive batch").isLessThan(1024 * 1024);
    }
}
