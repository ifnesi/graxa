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
import org.mockito.ArgumentCaptor;

import java.time.*;
import java.util.*;
import java.util.function.Predicate;

import static io.graxa.dlq.DlqBrowserTest.DLQ;
import static io.graxa.dlq.DlqMessage.Location;
import static io.graxa.dlq.RedriveService.Outcome.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** Audit round 2 (December 2026). */
class Round2AuditTest {
    private final Instant now = Instant.parse("2026-12-18T12:00:00Z");
    private final AccessService.Permission full = new AccessService.Permission(false, true, true, true);
    private final AccessService.Snapshot snapshot = new AccessService.Snapshot(now, null, Set.of(), true,
            Map.of("dead", full, "audit", full, "input", full), Map.of(new TopicPartition("dead", 0), 0L));

    private static ConsumerRecord<byte[], byte[]> record(int partition, long offset, String count, byte[] value) {
        var headers = new RecordHeaders();
        headers.add("__dlq.errors.topic", "input".getBytes(UTF_8));
        if (count != null) headers.add("retry.count", count.getBytes(UTF_8));
        return new ConsumerRecord<>("dead", partition, offset, 10L, TimestampType.CREATE_TIME,
                1, value.length, "k".getBytes(UTF_8), value, headers, Optional.empty());
    }

    private static DlqMessage withCount(long offset, String count) {
        return new DlqMessage(DLQ, record(0, offset, count, "v".getBytes(UTF_8)));
    }

    /** The predicate the sweep hands to scanFrom, captured with an audit that already has an entry for every record. */
    private java.util.function.Function<DlqMessage, DlqMessage.Location> sweepFilter(AuditService audit) {
        var config = DlqBrowserTest.config(100, 20_000, 500);
        var access = mock(AccessService.class);
        when(access.snapshot()).thenReturn(snapshot);
        when(audit.loaded()).thenReturn(true);
        var browser = mock(DlqBrowser.class);
        when(browser.scanFrom(eq("dead"), anyMap(), anyInt(), any()))
                .thenReturn(new DlqBrowser.Batch(List.of(), Map.of(), true));
        new AutoArchiver(config, browser, audit, access, mock(RedriveService.class)).sweep(DLQ);
        @SuppressWarnings("unchecked") ArgumentCaptor<java.util.function.Function<DlqMessage, DlqMessage.Location>> keep =
                ArgumentCaptor.forClass(java.util.function.Function.class);
        verify(browser).scanFrom(eq("dead"), anyMap(), anyInt(), keep.capture());
        return keep.getValue();
    }

    /**
     * D1 residual. After a restart the sweep starts at the earliest offset. Every record it auto-archived before
     * is still at attempt >= 5 and passes the keep filter, although the sweep then drops it because it has an
     * audit entry. A DLQ holding 20,000 archived 4 KB records (a re-drive loop that was stopped) puts 80 MB of
     * values on the heap on every pass until the sweep has walked past them.
     */
    @Test void sweepDoesNotHoldRecordsThatAreAlreadyArchived() {
        var audit = mock(AuditService.class);
        var archived = AuditRecord.initial(withCount(0, "4")).withArchive(true, AutoArchiver.USER, now, "auto");
        when(audit.find(eq("dead"), anyInt(), anyLong())).thenReturn(archived);
        var keep = sweepFilter(audit);

        int records = 20_000, size = 4 * 1024;
        var partition = new TopicPartition("dead", 0);
        var consumer = new MockConsumer<byte[], byte[]>("earliest");
        consumer.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 0L));
        consumer.updateEndOffsets(Map.of(partition, (long) records));
        for (int batch = 0; batch < records / 1000; batch++) {
            int first = batch * 1000;
            consumer.schedulePollTask(() -> {
                for (int i = first; i < first + 1000; i++) consumer.addRecord(record(0, i, "4", new byte[size]));
            });
        }
        var browser = new DlqBrowser(DlqBrowserTest.config(100, records, 500), new ConsumerPool(1, () -> consumer),
                audit, mock(AccessService.class));
        var batch = browser.scanFrom("dead", Map.of(), records, keep);
        assertThat(batch.messages()).as("already-archived records held by one sweep batch").isEmpty();
        assertThat(batch.next()).isEqualTo(Map.of(0, (long) records));
    }

    /** Filtered-out records count towards the limit; positions after each batch neither skip nor repeat a kept record. */
    @Test void filteredScanAcrossPartitionsAndBatchesSeesEveryDueRecordOnce() {
        var a = new TopicPartition("dead", 0);
        var b = new TopicPartition("dead", 1);
        java.util.function.Supplier<org.apache.kafka.clients.consumer.Consumer<byte[], byte[]>> factory = () -> {
            var c = new MockConsumer<byte[], byte[]>("earliest") {
                @Override public synchronized void assign(Collection<TopicPartition> partitions) {
                    super.assign(partitions);
                    // Gaps (transaction markers / compaction) at 2, 5 on partition 0.
                    for (long o : new long[]{0, 1, 3, 4, 6, 7}) addRecord(record(0, o, o % 2 == 0 ? "4" : "1", new byte[1]));
                    for (long o = 0; o < 5; o++) addRecord(record(1, o, o == 2 || o == 4 ? "9" : null, new byte[1]));
                }
            };
            c.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null),
                    new PartitionInfo("dead", 1, null, null, null)));
            c.updateBeginningOffsets(Map.of(a, 0L, b, 0L));
            c.updateEndOffsets(Map.of(a, 8L, b, 5L));
            return c;
        };
        var browser = new DlqBrowser(DlqBrowserTest.config(100, 100, 500), new ConsumerPool(1, factory),
                mock(AuditService.class), mock(AccessService.class));
        java.util.function.Function<DlqMessage, DlqMessage> due = m -> m.attempt() != null && m.attempt() >= 5 ? m : null;
        var seen = new ArrayList<String>();
        Map<Integer, Long> from = Map.of();
        for (int pass = 0; pass < 20; pass++) {
            var batch = browser.scanFrom("dead", from, 2, due);
            batch.messages().forEach(m -> seen.add(m.record().partition() + ":" + m.record().offset()));
            from = batch.next();
            if (batch.complete()) break;
        }
        assertThat(seen).containsExactlyInAnyOrder("0:0", "0:4", "0:6", "1:2", "1:4");
        assertThat(from).isEqualTo(Map.of(0, 8L, 1, 5L));
    }

    /**
     * The sweep checks audit.loaded() once, before the scan. The attempt of a record whose re-drive headers were
     * dropped comes only from the audit's copy index. If the audit is reloading (resetSnapshot cleared the index)
     * while the scan runs, the record looks like attempt 1, is filtered out, and the position moves past it:
     * it is never auto-archived until the app restarts.
     */
    @Test void aRecordWhoseAttemptComesFromTheAuditIsNotSkippedWhileTheAuditReloads() {
        var audit = mock(AuditService.class);
        when(audit.loaded()).thenReturn(true, false);          // loaded when the sweep starts, reloading after the scan
        when(audit.redriveAttempt("input", "0", "7")).thenReturn(null);   // index cleared by resetSnapshot
        var headers = new RecordHeaders();
        headers.add("__dlq.errors.topic", "input".getBytes(UTF_8));
        headers.add("__dlq.errors.partition", "0".getBytes(UTF_8));
        headers.add("__dlq.errors.offset", "7".getBytes(UTF_8));          // the copy of re-drive attempt 4
        var p = new TopicPartition("dead", 0);
        var consumer = new MockConsumer<byte[], byte[]>("earliest");
        consumer.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(p, 0L));
        consumer.updateEndOffsets(Map.of(p, 1L));
        consumer.schedulePollTask(() -> consumer.addRecord(new ConsumerRecord<>("dead", 0, 0, 10L, TimestampType.CREATE_TIME,
                1, 1, "k".getBytes(UTF_8), new byte[1], headers, Optional.empty())));
        var config = DlqBrowserTest.config(100, 100, 500);
        var access = mock(AccessService.class);
        when(access.snapshot()).thenReturn(snapshot);
        var browser = new DlqBrowser(config, new ConsumerPool(1, () -> consumer), audit, access);
        var redrive = mock(RedriveService.class);
        var archiver = new AutoArchiver(config, browser, audit, access, redrive);
        archiver.sweep(DLQ);
        verifyNoInteractions(redrive);
        var positions = (Map<?, ?>) org.springframework.test.util.ReflectionTestUtils.getField(archiver, "positions");
        assertThat(positions.get("dead")).as("a pass that ran while the audit was reloading must not move past the record")
                .isNotEqualTo(Map.of(0, 1L));
    }

    /** D2: archiveUntouched refuses any record with an audit entry, whatever the entry says. */
    @Test void archiveUntouchedRefusesEveryKindOfAuditEntry() {
        var config = DlqBrowserTest.config(10, 100, 10);
        var audit = mock(AuditService.class);
        var access = mock(AccessService.class);
        when(access.refresh()).thenReturn(snapshot);
        var browser = mock(DlqBrowser.class);
        var message = withCount(1, "4");
        var at = new Location(0, 1);
        when(browser.read(eq("dead"), anyCollection())).thenReturn(Map.of(at, message));
        var producer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        var service = new RedriveService(config, audit, access, browser, Clock.fixed(now, ZoneOffset.UTC), () -> producer);
        var initial = AuditRecord.initial(message);
        var legacy = AuditRecord.parse(("{\"dlqTopic\":\"dead\",\"dlqPartition\":0,\"dlqOffset\":1,\"targetTopic\":\"input\","
                + "\"targetPartition\":0,\"targetOffset\":3,\"redrivenBy\":\"old\",\"redrivenAt\":\"2026-01-01T00:00:00Z\"}").getBytes(UTF_8));
        for (var previous : List.of(initial.withArchive(true, "a", now, null), initial.withArchive(false, "a", now, null),
                new AuditRecord("dead", 0, 1, "k", null, "input", 0, 3, 5, "alice", now), legacy)) {
            when(audit.find("dead", 0, 1)).thenReturn(previous);
            assertThat(service.archiveUntouched("dead", List.of(at), AutoArchiver.USER, "n").get(at))
                    .isEqualTo(new RedriveService.Result(SKIPPED, RedriveService.ACTED_ON));
        }
        assertThat(producer.history()).isEmpty();
        when(audit.find("dead", 0, 1)).thenReturn(null);
        assertThat(service.archiveUntouched("dead", List.of(at), AutoArchiver.USER, "n").get(at).outcome()).isEqualTo(OK);
        var row = AuditRecord.parse(producer.history().getLast().value());
        assertThat(row.archivedBy()).isEqualTo(AutoArchiver.USER);
        assertThat(row.attempt()).isEqualTo(5);
        // Manual archive is unchanged: it archives an unarchived record.
        when(audit.find("dead", 0, 1)).thenReturn(initial.withArchive(false, "a", now, null));
        assertThat(service.archive("dead", List.of(at), true, "bob", null).get(at).outcome()).isEqualTo(OK);
    }

    /** D3: auto-archive, unarchive, re-drive, manual archive; after compaction only the archive row is left. */
    @Test void copyAttemptSurvivesUnarchiveRedriveArchiveAndCompaction() {
        var config = new DlqProperties.Audit("log", Duration.ofDays(14), Duration.ofHours(1));
        var audit = new AuditService(config, Clock.fixed(now, ZoneOffset.UTC), new MockConsumer<>("earliest"));
        var source = withCount(1, "4");                                  // attempt 5
        var auto = AuditRecord.initial(source).withArchive(true, AutoArchiver.USER, now, "auto", source.attempt());
        var unarchived = auto.withArchive(false, "bob", now, null, source.attempt());
        var redrive = unarchived.withRedrive(new org.apache.kafka.clients.producer.RecordMetadata(
                new TopicPartition("input", 0), 3, 0, 0, 0, 0), RedriveHeaders.nextCount(source), "bob", now);
        var archived = redrive.withArchive(true, "bob", now, null, source.attempt());
        audit.apply(new ConsumerRecord<>("log", 0, 9, "dead:0:1".getBytes(UTF_8), archived.json()));
        assertThat(audit.redriveAttempt("input", "0", "3")).isEqualTo(5);
        // The copy fails again without re-drive headers: the audit alone gives attempt 6.
        var failed = new DlqMessage(DLQ, record(0, 2, null, new byte[1]), audit.redriveAttempt("input", "0", "3"));
        assertThat(failed.attempt()).isEqualTo(6);
    }

    /** D4 and edge cases of the count header. */
    @Test void countHeaderEdgeCases() {
        assertThat(withCount(1, "0").attempt()).isNull();
        assertThat(withCount(1, "-1").attempt()).isNull();
        assertThat(withCount(1, " 3").attempt()).isNull();
        assertThat(withCount(1, "3 ").attempt()).isNull();
        assertThat(withCount(1, "").attempt()).isNull();
        assertThat(withCount(1, "2147483647").attempt()).isNull();
        assertThat(withCount(1, "99999999999").attempt()).isNull();
        assertThat(withCount(1, "2147483646").attempt()).isEqualTo(Integer.MAX_VALUE);
        assertThat(withCount(1, "1").attempt()).isEqualTo(2);
        // Accepted although graxa never writes them:
        assertThat(withCount(1, "+3").attempt()).isEqualTo(4);
        assertThat(withCount(1, "0003").attempt()).isEqualTo(4);
        assertThat(withCount(1, "\u0663").attempt()).as("Arabic-Indic digit three").isEqualTo(4);
    }
}
