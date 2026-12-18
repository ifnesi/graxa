package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import java.time.*;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;

class AuditServiceTest {
    private final Clock clock = Clock.fixed(Instant.parse("2026-12-15T12:00:00Z"), ZoneOffset.UTC);
    private final DlqProperties.Audit config = new DlqProperties.Audit("log", Duration.ofDays(2), Duration.ofHours(1));
    private final TopicPartition partition = new TopicPartition(config.topic(), 0);
    private final MockConsumer<byte[], byte[]> consumer = new MockConsumer<>("earliest");
    private final AuditService audit = new AuditService(config, clock, consumer);

    private AuditRecord row(int count, Instant at) {
        return new AuditRecord("dead", 2, 7, "ø", "bad", "input", 1, 8, count, "user", at);
    }

    private ConsumerRecord<byte[], byte[]> event(long offset, AuditRecord row) {
        return new ConsumerRecord<>(config.topic(), 0, offset, "dead:2:7".getBytes(UTF_8),
                row == null ? null : row.json());
    }

    @Test void rebuildingSnapshotRetainsPendingRowsUntilTheirOwnOffsetIsReplayed() {
        var local = row(2, clock.instant());
        audit.committed(local, 0, 5);
        consumer.updatePartitions("log", List.of(new PartitionInfo("log", 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 0L));
        consumer.updateEndOffsets(Map.of(partition, 0L));
        audit.catchUp();
        assertThat(audit.records()).containsExactly(local);
        audit.apply(event(4, row(1, clock.instant())));
        assertThat(audit.records()).containsExactly(local);
        audit.apply(event(5, local));
        // After the exact offset has been consumed, a rebuild must trust the log again.
        consumer.updateEndOffsets(Map.of(partition, 6L));
        consumer.setPollException(new TimeoutException());
        assertThatThrownBy(audit::catchUp).isInstanceOf(TimeoutException.class);
        consumer.updateBeginningOffsets(Map.of(partition, 6L));
        audit.catchUp();
        assertThat(audit.records()).isEmpty();
    }

    @Test void remembersWhereEachReDrivenCopyLanded() {
        var drive = row(1, clock.instant());                       // attempt 1, copy at input:1:8
        audit.apply(event(1, drive));
        assertThat(audit.redriveAttempt("input", "1", "8")).isEqualTo(1);
        assertThat(audit.redriveAttempt("input", "1", "9")).isNull();
        assertThat(audit.redriveAttempt("input", "x", "8")).isNull();
        assertThat(audit.redriveAttempt(null, "1", "8")).isNull();
        assertThat(audit.redriveAttempt("input", null, "8")).isNull();
        // A later archive of the same DLQ entry does not forget the copy.
        audit.apply(event(2, drive.withArchive(true, "alice", clock.instant(), null)));
        assertThat(audit.redriveAttempt("input", "1", "8")).isEqualTo(1);
        audit.evict();
        assertThat(audit.redriveAttempt("input", "1", "8")).isEqualTo(1);
        // Gone with the audit retention.
        var old = new AuditService(config, Clock.offset(clock, Duration.ofDays(3)), consumer);
        old.committed(drive, 0, 1);
        assertThat(old.redriveAttempt("input", "1", "8")).isEqualTo(1);
        old.evict();
        assertThat(old.redriveAttempt("input", "1", "8")).isNull();
    }

    @Test void delayedReplayCannotUndoNewerLocalCommit() {
        var drive = row(1, clock.instant());
        var archive = drive.withArchive(true, "alice", clock.instant(), "checked");
        audit.committed(drive, 0, 1);
        audit.committed(archive, 0, 2);
        audit.apply(event(1, drive));
        assertThat(audit.records()).containsExactly(archive);
        audit.apply(event(2, archive));
        audit.apply(event(3, null));
        assertThat(audit.records()).isEmpty();
    }

    @Test void actionsWriteEnumNamesAndReadNamesAndLegacyLabels() {
        var drive = row(1, clock.instant());
        var archive = drive.withArchive(true, "alice", clock.instant(), "checked");
        var undo = archive.withArchive(false, "bob", clock.instant(), null);
        assertThat(List.of(drive, archive, undo)).extracting(r -> r.action().toString())
                .containsExactly("Re-drive", "Archive", "Unarchive");
        for (var record : List.of(drive, archive, undo)) {
            var json = new String(record.json(), UTF_8);
            var name = record.action().name();
            assertThat(json).contains("\"action\":\"" + name + "\"");
            assertThat(AuditRecord.parse(record.json())).isEqualTo(record);
            var legacy = json.replace(name, record.action().toString());
            assertThat(AuditRecord.parse(legacy.getBytes(UTF_8))).isEqualTo(record);
        }
    }

    @Test void legacyArchiveWithoutRedriveShowsZeroAndUnknownAttempt() {
        var old = AuditRecord.parse("""
                {"dlqTopic":"dead","dlqPartition":2,"dlqOffset":7,"redriveCount":0,
                 "archivedBy":"alice","archivedAt":"2026-12-15T11:00:00Z","action":"ARCHIVE",
                 "actionBy":"alice","actionAt":"2026-12-15T11:00:00Z"}
                """.getBytes(UTF_8));
        assertThat(old.redrives()).isZero();
        assertThat(old.attempt()).isNull();
        assertThat(MainLayout.redrives(old).getElement().hasAttribute("title")).isFalse();
    }

    @Test void oldRecordsLoadAndLatestActionControlsRetention() {
        String legacy = """
                {"dlqTopic":"dead","dlqPartition":2,"dlqOffset":7,"key":"k","reason":"bad",
                 "targetTopic":"input","targetPartition":1,"targetOffset":8,"redriveCount":2,
                 "redrivenBy":"bob","redrivenAt":"2026-12-01T00:00:00Z"}
                """;
        audit.apply(new ConsumerRecord<>(config.topic(), 0, 0, "dead:2:7".getBytes(UTF_8), legacy.getBytes(UTF_8)));
        var old = audit.find("dead", 2, 7);
        assertThat(old.attempt()).isNull();
        assertThat(old.redrives()).isOne();
        assertThat(MainLayout.redrives(old).getElement().getAttribute("title"))
                .isEqualTo("older entry: exact count not recorded");
        assertThat(old.action()).isEqualTo(AuditRecord.Action.REDRIVE);
        assertThat(old.actionBy()).isEqualTo("bob");
        assertThat(old.actionAt()).isEqualTo(old.redrivenAt());
        assertThat(old.archived()).isFalse();
        var archived = old.withArchive(true, "alice", clock.instant(), "checked");
        audit.apply(event(1, archived));
        audit.evict();
        assertThat(audit.records()).containsExactly(archived);
        var expired = AuditRecord.initial(DlqBrowserTest.message(2, 7, 10, null))
                .withArchive(true, "alice", clock.instant().minus(config.retention()).minusSeconds(1), null);
        audit.apply(event(2, expired));
        assertThat(audit.records()).containsExactly(expired);
        audit.evict();
        assertThat(audit.records()).isEmpty();
    }

    @Test void jsonUsesUtcAndPreservesKeys() {
        var first = row(1, clock.instant());
        assertThat(first.id()).isEqualTo("dead:2:7");
        assertThat(new String(first.json(), UTF_8)).contains("\"redrivenAt\":\"" + clock.instant() + "\"");
        assertThat(AuditRecord.parse(first.json())).isEqualTo(first);
        assertThat(AuditRecord.encodeKey("ø".getBytes(UTF_8))).isEqualTo("ø");
        assertThat(AuditRecord.encodeKey(new byte[]{-1})).isEqualTo("base64:/w==");
        assertThat(AuditRecord.encodeKey(null)).isNull();
    }

    @Test @ExtendWith(OutputCaptureExtension.class)
    void malformedRecordsDoNotInterruptSnapshot(CapturedOutput output) {
        consumer.updatePartitions(config.topic(), List.of(new PartitionInfo(config.topic(), 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 0L));
        consumer.updateEndOffsets(Map.of(partition, 5L));
        var first = row(1, clock.instant());
        var last = new AuditRecord("dead", 2, 8, null, "bad", "input", 1, 9, 1, "user", clock.instant());
        var extended = new String(last.json(), UTF_8).replace("}", ",\"future\":true}").getBytes(UTF_8);
        consumer.schedulePollTask(() -> {
            consumer.addRecord(event(0, first));
            consumer.addRecord(new ConsumerRecord<>(config.topic(), 0, 1, null, first.json()));
            consumer.addRecord(new ConsumerRecord<>(config.topic(), 0, 2, first.id().getBytes(UTF_8),
                    "private-payload".getBytes(UTF_8)));
            consumer.addRecord(event(3, last));
            consumer.addRecord(new ConsumerRecord<>(config.topic(), 0, 4, last.id().getBytes(UTF_8), extended));
        });
        audit.catchUp();
        assertThat(audit.loaded()).isTrue();
        assertThat(audit.records()).containsExactlyInAnyOrder(first, last);
        for (int offset = 1; offset <= 3; offset++)
            assertThat(output.getAll()).containsOnlyOnce("Skipping invalid audit record log-0 offset " + offset);
        assertThat(output.getAll()).doesNotContain("private-payload", "redrivenBy");
    }

    @Test void snapshotThenCatchUpReplacesAndRemoves() {
        consumer.updatePartitions(config.topic(), List.of(new PartitionInfo(config.topic(), 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 4L));
        consumer.updateEndOffsets(Map.of(partition, 5L));
        var first = row(1, clock.instant());
        consumer.schedulePollTask(() -> {
            assertThat(audit.loaded()).isFalse();
            consumer.addRecord(event(4, first));
        });
        audit.catchUp();
        assertThat(audit.loaded()).isTrue();
        assertThat(audit.find("dead", 2, 7)).isEqualTo(first);
        var repeat = row(2, clock.instant());
        consumer.updateEndOffsets(Map.of(partition, 6L));
        consumer.addRecord(event(5, repeat));
        audit.catchUp();
        assertThat(audit.records()).containsExactly(repeat);
        consumer.updateEndOffsets(Map.of(partition, 7L));
        consumer.addRecord(event(6, null));
        audit.catchUp();
        assertThat(audit.records()).isEmpty();
    }

    @Test void backgroundReaderFollowsEmptySnapshotAndStops() throws InterruptedException {
        consumer.updatePartitions(config.topic(), List.of(new PartitionInfo(config.topic(), 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 0L));
        consumer.updateEndOffsets(Map.of(partition, 0L));
        var nextPoll = new CountDownLatch(1);
        var record = row(1, clock.instant());
        consumer.schedulePollTask(() -> consumer.addRecord(event(0, record)));
        consumer.schedulePollTask(nextPoll::countDown);
        audit.start();
        try {
            assertThat(nextPoll.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(audit.loaded()).isTrue();
            assertThat(audit.records()).containsExactly(record);
        } finally {
            audit.stop();
        }
        assertThat(consumer.closed()).isTrue();
    }

    @Test void evictionUsesRedriveTimeAndKeepsBoundary() {
        var cutoff = clock.instant().minus(config.retention());
        audit.apply(event(0, row(1, cutoff)));
        audit.evict();
        assertThat(audit.records()).hasSize(1);
        audit.apply(event(1, row(1, cutoff.minusMillis(1))));
        audit.evict();
        assertThat(audit.records()).isEmpty();
    }

    @Test void missingAuditTopicNeverReportsLoaded() {
        assertThatThrownBy(audit::catchUp).isInstanceOf(IllegalStateException.class);
        assertThat(audit.loaded()).isFalse();
    }

    private void snapshot(long end) {
        consumer.updatePartitions(config.topic(), List.of(new PartitionInfo(config.topic(), 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 0L));
        consumer.updateEndOffsets(Map.of(partition, end));
    }

    @Test void invalidActionOrTimestampCannotPoisonEviction() {
        var valid = row(1, clock.instant());
        audit.apply(event(0, valid));
        String base = "{\"dlqTopic\":\"dead\",\"dlqPartition\":2,\"dlqOffset\":7,";
        for (var field : List.of("\"action\":\"ARCHIVE\"", "\"actionAt\":\"" + clock.instant() + "\"")) {
            byte[] bytes = (base + field + "}").getBytes(UTF_8);
            audit.apply(new ConsumerRecord<>(config.topic(), 0, 1, valid.id().getBytes(UTF_8), bytes));
            audit.evict();
            assertThat(audit.records()).containsExactly(valid);
        }
    }

    @Test void failedPollUnloadsAndRecoveryReplaysOnlyCurrentRows() {
        snapshot(1);
        consumer.schedulePollTask(() -> consumer.addRecord(event(0, row(1, clock.instant()))));
        audit.catchUp();
        assertThat(audit.loaded()).isTrue();
        assertThat(audit.records()).hasSize(1);
        snapshot(2);
        consumer.schedulePollTask(() -> { throw new TimeoutException("read failed"); });
        assertThatThrownBy(audit::catchUp).isInstanceOf(TimeoutException.class).hasMessage("read failed");
        assertThat(audit.loaded()).isFalse();

        var replacement = new AuditRecord("dead", 2, 8, "new", "bad", "input", 1, 9, 1, "bob", clock.instant());
        consumer.schedulePollTask(() -> {
            assertThat(consumer.position(partition)).isZero();
            assertThat(audit.records()).isEmpty();
            consumer.addRecord(new ConsumerRecord<>("log", 0, 0, replacement.id().getBytes(UTF_8), replacement.json()));
            consumer.addRecord(event(1, row(2, clock.instant().minus(config.retention()).minusMillis(1))));
        });
        audit.catchUp();
        assertThat(audit.loaded()).isTrue();
        assertThat(audit.records()).containsExactly(replacement);
    }

    @Test void progressRestartsDeadlineAndAnEmptyPollAtTheDeadlineFails() {
        snapshot(2);
        long timeout = KafkaClients.consumerTimeout(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG).toNanos();
        var nanos = new java.util.concurrent.atomic.AtomicLong();
        var reader = new AuditService(config, clock, consumer, nanos::get);
        consumer.schedulePollTask(() -> {
            nanos.set(timeout - 1);
            consumer.addRecord(event(0, row(1, clock.instant())));
        });
        consumer.schedulePollTask(() -> nanos.addAndGet(timeout - 1));
        consumer.schedulePollTask(nanos::incrementAndGet);
        consumer.schedulePollTask(() -> fail("stalled reader did not time out"));
        assertThatThrownBy(reader::catchUp).isInstanceOf(TimeoutException.class).hasMessageContaining("stalled");
        assertThat(nanos.get()).isEqualTo(2 * timeout - 1);
        assertThat(reader.loaded()).isFalse();
    }
}
